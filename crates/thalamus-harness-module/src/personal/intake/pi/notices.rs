use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    fs::File,
    io::{self, BufRead, BufReader, Read, Seek, SeekFrom},
    path::Path,
};

/// A notice cannot have reached the file before it was handed over. Start at the most
/// recent complete line before that handover, even if Pi is still writing the next one.
pub(in crate::personal) fn end(path: &Path, session: &str) -> Result<u64, crate::Error> {
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error.into()),
    };
    let end = file.seek(SeekFrom::End(0))?;
    if end == 0 {
        return Ok(0);
    }
    let mut line = Vec::new();
    file.rewind()?;
    BufReader::new(&mut file).read_until(b'\n', &mut line)?;
    if line.last() != Some(&b'\n') {
        return Ok(0);
    }
    check_header(&line, session)?;
    complete_end(&mut file, end)
}

fn complete_end(file: &mut (impl Read + Seek), mut end: u64) -> Result<u64, crate::Error> {
    let mut buf = [0; 8192];
    while end != 0 {
        let start = end.saturating_sub(buf.len() as u64);
        let chunk = &mut buf[..(end - start) as usize];
        file.seek(SeekFrom::Start(start))?;
        file.read_exact(chunk)?;
        if let Some(last) = chunk.iter().rposition(|&byte| byte == b'\n') {
            return Ok(start + last as u64 + 1);
        }
        end = start;
    }
    Ok(0)
}

pub(in crate::personal) struct Observed {
    pub entries: HashMap<String, String>,
    pub end: u64,
}

/// Pi appends entries for all branches to one file. A notice in a branch the person
/// has left still counts as delivered, so read the appended lines, not the active path.
pub(in crate::personal) fn entries(
    path: &Path,
    session: &str,
    offset: u64,
    wanted: &HashSet<String>,
) -> Result<Observed, crate::Error> {
    look(File::open(path)?, session, offset, wanted)
}

fn look(
    mut file: impl Read + Seek,
    session: &str,
    mut offset: u64,
    wanted: &HashSet<String>,
) -> Result<Observed, crate::Error> {
    if offset != 0 {
        let length = file.seek(SeekFrom::End(0))?;
        let mut previous = [0];
        if offset <= length {
            file.seek(SeekFrom::Start(offset - 1))?;
            file.read_exact(&mut previous)?;
        }
        if previous[0] != b'\n' {
            // Opening an older chat can rewrite the journal and invalidate its old offset.
            offset = 0;
        }
    }
    if offset == 0 {
        file.rewind()?;
    }
    let mut file = BufReader::new(file);
    let mut line = Vec::new();
    if offset == 0 {
        offset += read_line(&mut file, &mut line)? as u64;
        check_header(&line, session)?;
    }
    let mut entries = HashMap::new();
    loop {
        let length = read_line(&mut file, &mut line)?;
        if length == 0 {
            return Ok(Observed {
                entries,
                end: offset,
            });
        }
        offset += length as u64;
        let entry: Value = serde_json::from_slice(&line)?;
        if let Some((message, id)) =
            super::notice(&entry).filter(|(message, _)| wanted.contains(*message))
        {
            entries
                .entry(message.to_owned())
                .or_insert_with(|| id.to_owned());
        }
    }
}

fn read_line(file: &mut impl BufRead, line: &mut Vec<u8>) -> Result<usize, crate::Error> {
    line.clear();
    let length = file.read_until(b'\n', line)?;
    if length != 0 && line.last() != Some(&b'\n') {
        return Err("Pi is still writing an entry".into());
    }
    Ok(length)
}

fn check_header(line: &[u8], session: &str) -> Result<(), crate::Error> {
    let header: Value = serde_json::from_slice(line)?;
    if header["type"] != "session" || header["id"] != session {
        return Err("Pi's file belongs to another chat".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests;
