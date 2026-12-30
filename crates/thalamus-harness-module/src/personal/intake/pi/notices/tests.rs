use super::*;
use serde_json::json;
use std::{cell::Cell, io::Cursor};

const HEADER: &str = "{\"type\":\"session\",\"id\":\"chat\",\"version\":3}\n";

fn wanted() -> HashSet<String> {
    ["offer".to_owned()].into()
}

fn entry(parent: &str) -> String {
    format!(
        "{}\n",
        json!({"type":"custom_message","id":"pi-entry","parentId":parent,
        "customType":"cortexkit-notice","content":"Command finished.","details":{"cortexkit":{"id":"offer"}}})
    )
}

struct Counted<'a> {
    file: Cursor<&'a [u8]>,
    bytes: &'a Cell<usize>,
}

impl Read for Counted<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let length = self.file.read(buf)?;
        self.bytes.set(self.bytes.get() + length);
        Ok(length)
    }
}

impl Seek for Counted<'_> {
    fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
        self.file.seek(to)
    }
}

#[test]
fn personal_pi_notice_second_look_reads_only_the_append_and_one_boundary_byte() {
    let mut existing = HEADER.to_owned();
    for i in 0..2000 {
        existing.push_str(&format!("{{\"type\":\"message\",\"id\":\"{i}\"}}\n"));
    }
    let first = look(Cursor::new(existing.as_bytes()), "chat", 0, &wanted()).unwrap();
    assert_eq!(first.end, existing.len() as u64);
    assert!(first.entries.is_empty());

    let added = entry("1999");
    existing.push_str(&added);
    let bytes = Cell::new(0);
    let file = Counted {
        file: Cursor::new(existing.as_bytes()),
        bytes: &bytes,
    };
    let second = look(file, "chat", first.end, &wanted()).unwrap();
    assert_eq!(bytes.get(), added.len() + 1);
    assert_eq!(second.end, existing.len() as u64);
    assert_eq!(second.entries["offer"], "pi-entry");
}

#[test]
fn personal_pi_notice_rewritten_file_is_read_from_the_start_if_its_offset_is_invalid() {
    let old = format!(
        "{HEADER}{{\"type\":\"message\",\"text\":\"{}\"}}\n",
        "x".repeat(400)
    );
    let old_end = look(Cursor::new(old), "chat", 0, &wanted()).unwrap().end;
    let rewritten = format!("{HEADER}{}", entry("first"));
    let middle_of_line = HEADER.len() as u64 + 2;
    assert!(old_end > rewritten.len() as u64);
    for invalid in [old_end, middle_of_line] {
        let rechecked = look(
            Cursor::new(rewritten.as_bytes()),
            "chat",
            invalid,
            &wanted(),
        )
        .unwrap();
        assert_eq!(rechecked.entries["offer"], "pi-entry");
        assert_eq!(rechecked.end, rewritten.len() as u64);
        let settled = look(
            Cursor::new(rewritten.as_bytes()),
            "chat",
            rechecked.end,
            &wanted(),
        )
        .unwrap();
        assert!(settled.entries.is_empty());
        assert_eq!(settled.end, rechecked.end);
    }
}

#[test]
fn personal_pi_notice_finds_an_entry_on_the_branch_the_person_left() {
    let root = format!("{HEADER}{{\"type\":\"message\",\"id\":\"first\",\"parentId\":null}}\n");
    let offset = root.len() as u64;
    let fork = "{\"type\":\"message\",\"id\":\"new-leaf\",\"parentId\":\"first\"}\n";
    let journal = format!("{root}{}{fork}", entry("first"));
    let observed = look(Cursor::new(journal), "chat", offset, &wanted()).unwrap();
    assert_eq!(observed.entries["offer"], "pi-entry");
}

#[test]
fn personal_pi_notice_partial_line_is_not_a_complete_look_or_handover_point() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let path = file.path();
    let added = entry("first");
    let split = added.len() / 2;
    std::fs::write(path, format!("{HEADER}{}", &added[..split])).unwrap();
    let offset = end(path, "chat").unwrap();
    assert_eq!(offset, HEADER.len() as u64);
    let unfinished = entries(path, "chat", offset, &wanted());
    assert_eq!(
        unfinished.err().unwrap().to_string(),
        "Pi is still writing an entry"
    );
    std::fs::write(path, format!("{HEADER}{added}")).unwrap();
    let complete = entries(path, "chat", offset, &wanted()).unwrap();
    assert_eq!(complete.entries["offer"], "pi-entry");
    assert_eq!(complete.end, end(path, "chat").unwrap());
}
