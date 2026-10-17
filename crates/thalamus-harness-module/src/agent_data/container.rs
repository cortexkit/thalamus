//! Each frame in Engram's session-door stream pairs a native row segment with
//! the harness ledger snapshot for that cut. The orchestrator seals a SHA-256
//! over the complete stream prefix, authenticating both kinds of session state.
use crate::opencode_rows::{Cut, Engine, Prepared, Segment, Staged};
use serde::{Deserialize, Serialize};
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
};
use thalamus_harness::agent_data::DigestWriter;

type Result<T> = crate::opencode_rows::Result<T>;
const MAGIC: &[u8; 8] = b"OCMOVE\0\x01";
const HEADER_CAP: u64 = 16 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    cut: Cut,
    length: u64,
    sha256: String,
    ledger: Vec<u8>,
}

pub(super) fn append(
    engine: &Engine,
    previous: Option<&Segment>,
    prepared: &Prepared,
    ledger: Vec<u8>,
) -> Result<Segment> {
    let path = engine.scratch("stream");
    let mut writer = DigestWriter::new(File::create_new(&path)?);
    if let Some(previous) = previous {
        let mut input = previous.reader()?.take(previous.length);
        if std::io::copy(&mut input, &mut writer)? != previous.length {
            return Err("short stream baseline".into());
        }
    } else {
        writer.write_all(MAGIC)?;
    }
    let header = serde_json::to_vec(&Header {
        cut: prepared.cut.clone(),
        length: prepared.segment.length,
        sha256: prepared.segment.sha256.clone(),
        ledger,
    })?;
    if header.len() as u64 > HEADER_CAP {
        return Err("ledger metadata exceeds working frame".into());
    }
    writer.write_all(&(header.len() as u64).to_be_bytes())?;
    writer.write_all(&header)?;
    let copied = std::io::copy(&mut prepared.segment.reader()?, &mut writer)?;
    if copied != prepared.segment.length {
        return Err("segment changed".into());
    }
    writer.flush()?;
    let (file, sha256) = writer.finish();
    file.sync_all()?;
    let length = file.metadata()?.len();
    File::open(path.parent().ok_or("missing stream directory")?)?.sync_all()?;
    Ok(Segment {
        path,
        length,
        sha256,
    })
}

pub(super) fn fold(
    engine: &Engine,
    stream: &Segment,
    reference: &str,
) -> Result<(Staged, Vec<u8>)> {
    let mut file = stream.reader()?;
    let mut magic = [0; 8];
    file.read_exact(&mut magic)?;
    if &magic != MAGIC {
        return Err("unsupported agent-data stream format".into());
    }
    let mut frames = Vec::new();
    while file.stream_position()? < stream.length {
        let mut length = [0; 8];
        file.read_exact(&mut length)?;
        let length = u64::from_be_bytes(length);
        if length > HEADER_CAP || length > stream.length.saturating_sub(file.stream_position()?) {
            return Err("invalid stream header length".into());
        }
        let mut bytes = vec![0; length as usize];
        file.read_exact(&mut bytes)?;
        let header: Header = serde_json::from_slice(&bytes)?;
        if header.cut.reference != reference {
            return Err("session ref mismatch".into());
        }
        let start = file.stream_position()?;
        let end = start
            .checked_add(header.length)
            .filter(|end| *end <= stream.length)
            .ok_or("invalid stream segment length")?;
        file.seek(SeekFrom::Start(end))?;
        frames.push((header, start));
    }
    let last = frames.last().ok_or("empty agent-data stream")?;
    let ledger = last.0.ledger.clone();
    // Aborted exports may already occupy append-only door bytes. Follow only the
    // final cut's ancestry, not superseded preparations in that byte history.
    let mut chain = vec![frames.len() - 1];
    while let Some(base) = frames[*chain.last().unwrap()].0.cut.base_cut.as_deref() {
        let before = *chain.last().unwrap();
        let index = frames[..before]
            .iter()
            .rposition(|(h, _)| h.cut.cut_id == base)
            .ok_or("missing row cut ancestor")?;
        chain.push(index);
    }
    let mut staged: Option<Staged> = None;
    for index in chain.into_iter().rev() {
        let (header, start) = &frames[index];
        file.seek(SeekFrom::Start(*start))?;
        let path = engine.scratch("rows");
        let mut output = File::create_new(&path)?;
        let copied = std::io::copy(&mut (&mut file).take(header.length), &mut output)?;
        output.sync_all()?;
        if copied != header.length {
            return Err("truncated row segment".into());
        }
        let segment = Segment {
            path: path.clone(),
            length: header.length,
            sha256: header.sha256.clone(),
        };
        let next = engine.stage(&segment, staged.as_ref());
        let _ = std::fs::remove_file(&path);
        let next = next?;
        if next.cut != header.cut {
            return Err("row cut/header mismatch".into());
        }
        if let Some(previous) = staged.replace(next) {
            let _ = std::fs::remove_file(previous.path);
        }
    }
    Ok((staged.ok_or("empty row ancestry")?, ledger))
}

pub(super) fn remove(path: &Path) {
    let _ = std::fs::remove_file(path);
}
