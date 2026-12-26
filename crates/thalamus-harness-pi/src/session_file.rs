//! Reading a Pi session file's header without writing anything. Pi alone writes its
//! session files; everything here only opens them for reading.

use std::fs;
use std::io::{self, BufRead, Read};
use std::path::Path;

/// Pi reads at most this much of a session file looking for its header line.
pub const HEADER_SCAN_BYTES: u64 = 1024 * 1024;

/// The session header of the file at `path`, read the way Pi finds it: the first
/// parseable line within [`HEADER_SCAN_BYTES`], which must be a `session` entry with a
/// string `id`. Anything else (an unreadable file, no such line, another entry first) is
/// not a session file, as in Pi.
pub fn read_header(path: &Path) -> Option<serde_json::Value> {
    read_header_from(fs::File::open(path).ok()?)
}

/// Read the session file's header, as [`read_header`] does, from a descriptor the caller
/// has already opened and checked.
pub fn read_header_from(file: impl Read) -> Option<serde_json::Value> {
    try_read_header_from(file).ok().flatten()
}

/// Read the header without mistaking an I/O failure for a missing or invalid header.
pub fn try_read_header_from(file: impl Read) -> io::Result<Option<serde_json::Value>> {
    let mut reader = io::BufReader::new(file.take(HEADER_SCAN_BYTES));
    let mut line = Vec::new();
    loop {
        line.clear();
        if reader.read_until(b'\n', &mut line)? == 0 {
            return Ok(None);
        }
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let Ok(entry) = serde_json::from_slice::<serde_json::Value>(&line) else {
            continue;
        };
        let is_header = entry.get("type").and_then(|v| v.as_str()) == Some("session")
            && entry.get("id").is_some_and(serde_json::Value::is_string);
        return Ok(is_header.then_some(entry));
    }
}
