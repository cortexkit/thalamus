use super::{
    destination_exists, file_digest, host_unavailable, internal, not_found, source_changed,
    unreadable, unsupported, CapturedRows, ListPart, MoveHosts, PartList, Refusal, Snapshot,
};
use crate::{
    compaction::pi as journal,
    runner::import::list::{self, pi},
};
use cortexkit_role_compaction::{part::PartBody, read::Entry};
use serde::Serialize;
use serde_json::Value;
use std::{
    fs::{self, File},
    io::{self, BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write},
    path::Path,
};

pub(super) fn route(native: &str) -> Option<String> {
    uuid::Uuid::parse_str(native)
        .ok()
        .map(|id| format!("ses_{}", id.simple()))
}

#[derive(PartialEq, Serialize)]
struct Stamp {
    device: u64,
    inode: u64,
    size: u64,
    modified: std::time::SystemTime,
}

impl Stamp {
    fn read(file: &File) -> io::Result<Self> {
        let metadata = file.metadata()?;
        #[cfg(unix)]
        let (device, inode) = {
            use std::os::unix::fs::MetadataExt;
            (metadata.dev(), metadata.ino())
        };
        #[cfg(windows)]
        let (device, inode) = thalamus_harness::files::volume_identity(file)?;
        #[cfg(not(any(unix, windows)))]
        let (device, inode) = (0, 0);
        Ok(Self {
            device,
            inode,
            size: metadata.len(),
            modified: metadata.modified()?,
        })
    }
}

pub(super) fn snapshot(
    hosts: &dyn MoveHosts,
    location: &Path,
    native: &str,
    destination: &str,
    image: &Path,
) -> Result<Snapshot, Refusal> {
    let folders = fs::read_dir(location).map_err(|error| match error.kind() {
        io::ErrorKind::NotFound => not_found(),
        _ => host_unavailable(error),
    })?;
    let path = pi::install_candidate(folders, native, |path| hosts.pi_header(path))
        .map_err(host_unavailable)?
        .ok_or_else(not_found)?
        .map_err(unsupported)?;
    let mut source = File::open(&path).map_err(|error| match error.kind() {
        io::ErrorKind::NotFound => source_changed(),
        _ => host_unavailable(error),
    })?;
    let stamp = Stamp::read(&source).map_err(host_unavailable)?;
    let mut output = File::options()
        .create_new(true)
        .read(true)
        .write(true)
        .open(image)
        .map_err(internal)?;
    copy_snapshot(&mut source, &mut output, stamp.size)?;
    output.sync_all().map_err(internal)?;
    let Some(mut header) = hosts
        .pi_header(image)
        .map_err(host_unavailable)?
        .filter(|header| header["id"] == native)
    else {
        return Err(source_changed());
    };
    let verdict = list::classify_pi(image, native, header["version"].as_u64(), stamp.size)
        .map_err(host_unavailable)?;
    if let Some(reason) = verdict.unsupported {
        return Err(unsupported(reason));
    }
    output.seek(SeekFrom::End(-1)).map_err(internal)?;
    let mut last = [0];
    output.read_exact(&mut last).map_err(internal)?;
    if last[0] != b'\n' {
        return Err(source_changed());
    }
    let folder = header["cwd"].as_str().unwrap_or_default().into();
    let rows = hosts
        .import_pi_rows(image, native)
        .map_err(|error| match error.kind() {
            io::ErrorKind::InvalidData => unreadable(Some(error.to_string())),
            _ => host_unavailable(error),
        })?;
    if destination != native {
        // A Pi journal's session ID is in its header. The rest of the journal, including
        // entry IDs and links between entries, belongs to the source history unchanged.
        header["id"] = serde_json::json!(destination);
        rewrite_header(image, output, &header).map_err(internal)?;
    }
    let check = move || -> Result<_, Refusal> {
        let current = File::open(&path)
            .and_then(|current| Stamp::read(&current))
            .map_err(|error| match error.kind() {
                io::ErrorKind::NotFound => source_changed(),
                _ => host_unavailable(error),
            })?;
        if current != stamp {
            return Err(source_changed());
        }
        serde_json::to_value(stamp).map_err(internal)
    };
    Ok(Snapshot {
        folder,
        rows: CapturedRows {
            values: rows,
            ..CapturedRows::default()
        },
        check: Box::new(check),
        opencode_marker: None,
    })
}

fn rewrite_header(image: &Path, mut old: File, header: &Value) -> io::Result<()> {
    old.rewind()?;
    let mut old = BufReader::new(old);
    old.skip_until(b'\n')?;
    let next = image.with_extension("journal");
    let mut out = BufWriter::new(File::create_new(&next)?);
    serde_json::to_writer(&mut out, header)?;
    out.write_all(b"\n")?;
    io::copy(&mut old, &mut out)?;
    out.flush()?;
    out.get_ref().sync_all()?;
    drop((old, out));
    fs::rename(next, image)
}

#[derive(Serialize)]
pub(super) struct Descriptor<'a> {
    #[serde(rename = "type")]
    kind: &'a Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    role: Option<&'a Value>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    has_tool_call_id: bool,
}

pub(super) fn descriptor(row: &Value) -> Descriptor<'_> {
    let message = &row["message"];
    let role = (row["type"] == "message").then_some(&message["role"]);
    Descriptor {
        kind: &row["type"],
        role,
        has_tool_call_id: role.is_some_and(|role| role == "toolResult")
            && message["toolCallId"]
                .as_str()
                .is_some_and(|id| !id.is_empty()),
    }
}

pub(super) fn parts(row: &Value, entry: &Entry) -> Result<PartList, Refusal> {
    let role = journal::role(row);
    if role == Some("toolResult") {
        // The mapper puts the result on its earlier tool call, not on this entry.
        let content = &row["message"]["content"];
        return Ok(PartList {
            host_count: content
                .as_array()
                .map_or_else(|| usize::from(!content.is_null()), Vec::len),
            draft_count: 0,
            kept: Vec::new(),
        });
    }
    let bad_part = || unreadable(Some(entry.mid.clone()));
    let blocks = journal::parts(row).map_err(|_| bad_part())?;
    let host_count = blocks.len();
    // Old Pi tags count text blocks only in user and assistant messages. Count
    // empty text here too, before matching only the parts that the import kept.
    let has_text_tags = row["type"] == "message" && matches!(role, Some("user" | "assistant"));
    let mut next_text = 0;
    let text_ordinals: Vec<_> = blocks
        .iter()
        .map(|(_, block)| {
            if has_text_tags && (block.is_string() || block["type"] == "text") {
                let ordinal = next_text;
                next_text += 1;
                Some(ordinal)
            } else {
                None
            }
        })
        .collect();
    let mut blocks = blocks.iter().enumerate();
    let kept = entry
        .parts
        .iter()
        .map(|part| {
            let tool = matches!(part.body, PartBody::Tool(_));
            // Pi's neutral ids identify content indices except for calls, whose ids
            // instead identify the result they own. Match those ids in content order.
            let (position, (_, block)) = blocks
                .find(|(_, (key, block))| {
                    let call = block["type"] == "toolCall";
                    let id = if call {
                        block["id"].as_str().unwrap_or(key)
                    } else {
                        key
                    };
                    tool == call && part.id == id
                })
                .ok_or_else(bad_part)?;
            let text_ordinal = text_ordinals[position];
            let position = position as u64;
            let signed = block["thinkingSignature"]
                .as_str()
                .is_some_and(|sig| !sig.is_empty())
                || block["redacted"] == true;
            let kind = block["type"].as_str().unwrap_or_default();
            let mut descriptor =
                ListPart::new(&entry.mid, position, Some(position), part, signed, kind);
            if descriptor.kind == "text" {
                descriptor.text_ordinal = text_ordinal;
            }
            Ok((Some(position), descriptor))
        })
        .collect::<Result<_, Refusal>>()?;
    Ok(PartList {
        host_count,
        draft_count: host_count,
        kept,
    })
}

fn copy_snapshot(source: &mut File, output: &mut File, mut remaining: u64) -> Result<(), Refusal> {
    let mut buffer = [0; 64 * 1024];
    while remaining != 0 {
        let len = remaining.min(buffer.len() as u64) as usize;
        source
            .read_exact(&mut buffer[..len])
            .map_err(|error| match error.kind() {
                io::ErrorKind::UnexpectedEof => source_changed(),
                _ => host_unavailable(error),
            })?;
        output.write_all(&buffer[..len]).map_err(internal)?;
        remaining -= len as u64;
    }
    Ok(())
}

pub(super) fn exists(path: &Path) -> Result<bool, Refusal> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(host_unavailable(error)),
    }
}

pub fn place(image: &Path, target: &Path, digest: &str, retry: bool) -> Result<(), Refusal> {
    if retry && exists(target)? {
        if !fs::symlink_metadata(target)
            .map_err(host_unavailable)?
            .is_file()
            || file_digest(target).map_err(host_unavailable)?.0 != digest
        {
            return Err(destination_exists());
        }
        return Ok(());
    }
    if retry && file_digest(image).map_err(internal)?.0 != digest {
        return Err(internal("prepared Pi journal checksum mismatch"));
    }
    fs::create_dir_all(
        target
            .parent()
            .ok_or_else(|| internal("missing Pi journal directory"))?,
    )
    .map_err(host_unavailable)?;
    fs::hard_link(image, target).map_err(|error| match error.kind() {
        io::ErrorKind::AlreadyExists => destination_exists(),
        _ => host_unavailable(error),
    })?;
    fs::remove_file(image).map_err(host_unavailable)
}
