use super::*;
use crate::runner::host::Launch;
use serde_json::{json, Value};
use std::path::PathBuf;

struct Rig {
    _temp: tempfile::TempDir,
    billing: Billing,
    journal: PathBuf,
}

const KEY: &str = "moving-chat";
const NATIVE: &str = "native";
const ENTRY: &[u8] = b"{\"type\":\"message\",\"id\":\"first\"}\n";

fn header(cwd: &str) -> Vec<u8> {
    let mut line =
        serde_json::to_vec(&json!({"type":"session", "version":3, "id":NATIVE, "cwd":cwd}))
            .unwrap();
    line.push(b'\n');
    line
}

impl Rig {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let data = temp
            .path()
            .canonicalize()
            .unwrap()
            .join("cortexkit/thalamus-harness");
        fs::create_dir_all(&data).unwrap();
        let session_dir = data.join("pi-sessions").join(KEY);
        let launch: Launch = serde_json::from_value(json!({
            "open_id": uuid::Uuid::new_v4(), "project_root": "/a", "session_ref": KEY,
            "owner_session": "ses_core_bound_conversation", "owner_principal": "prefrontal-core",
            "private_host_paths": {"holder_id": "unused", "session_dir": session_dir}
        }))
        .unwrap();
        let billing = Billing::new(&data);
        billing
            .declare(launch.private_host_paths.as_ref().unwrap(), &launch)
            .unwrap();
        billing.bind(&launch, NATIVE, false).unwrap();
        let journal = session_dir.join("session.jsonl");
        fs::write(&journal, [header("/a").as_slice(), ENTRY].concat()).unwrap();
        Self {
            _temp: temp,
            billing,
            journal,
        }
    }

    fn cut(&self) -> Option<u64> {
        self.billing
            .workdir_cut(&self.journal, KEY, NATIVE)
            .unwrap()
    }

    fn set_cut(&self, bytes: u64) {
        self.billing
            .advance_return_cut(&self.journal, KEY, NATIVE, bytes)
            .unwrap();
    }

    fn change(&self, cwd: &str) -> FolderPlacement {
        let placement = rewrite(&self.billing, &self.journal, KEY, NATIVE, cwd).unwrap();
        let bytes = fs::read(&self.journal).unwrap();
        let length = placement.journal_header_bytes.unwrap() as usize;
        let got: Value = serde_json::from_slice(&bytes[..length]).unwrap();
        assert_eq!(got["cwd"], cwd);
        assert_eq!(&bytes[length..], ENTRY);
        placement
    }
}

#[test]
fn follows_folder_pi_rewrites_the_header_and_only_moves_an_existing_cut() {
    let rig = Rig::new();
    let first = rig.change("/a/longer");
    assert!(first.after_commit.is_none());
    assert_eq!(rig.cut(), None);

    let old_len = first.journal_header_bytes.unwrap();
    let old_cut = old_len + ENTRY.len() as u64;
    rig.set_cut(old_cut);
    let later = rig.change("/a/much/longer");
    let len = later.journal_header_bytes.unwrap();
    assert_eq!(rig.cut(), Some(old_cut + len - old_len));
    assert!(rig.journal.with_file_name(HANDOFF).is_file());
    later.after_commit.unwrap()();

    let identity = || {
        thalamus_harness::files::volume_identity(&fs::File::open(&rig.journal).unwrap()).unwrap()
    };
    let before = identity();
    let back = rig.change("/a");
    assert_ne!(
        before,
        identity(),
        "a padded header still replaces the file"
    );
    assert_eq!(back.journal_header_bytes, Some(len));
    assert_eq!(rig.cut(), Some(old_cut + len - old_len));
    assert!(back.after_commit.is_none());
}

#[test]
fn follows_folder_pi_cut_handoff_recovers_on_either_side_of_the_journal_rename() {
    let rig = Rig::new();
    let old = header("/a");
    let first = header("/a/longer");
    let next = header("/a/much/longer/still");
    for (from, to) in [(&old, &first), (&first, &next)] {
        let handoff = Handoff {
            from_header_bytes: from.len() as u64,
            to_header_bytes: to.len() as u64,
            from_cut: (from.len() + ENTRY.len()) as u64,
            to_cut: (to.len() + ENTRY.len()) as u64,
        };
        rig.set_cut(handoff.from_cut);
        let marker = rig.journal.with_file_name(HANDOFF);
        fs::write(&marker, serde_json::to_vec(&handoff).unwrap()).unwrap();
        let original: Value = serde_json::from_slice(from).unwrap();
        reconcile_for_launch(
            &rig.billing,
            &rig.journal,
            KEY,
            NATIVE,
            original["cwd"].as_str().unwrap(),
        )
        .unwrap();
        assert_eq!(rig.cut(), Some(handoff.from_cut));
        assert!(
            !marker.exists(),
            "a restart before the rename keeps the old position"
        );

        write_handoff(&rig.billing, &rig.journal, KEY, NATIVE, &handoff).unwrap();
        assert_eq!(rig.cut(), Some(handoff.to_cut));
        for _ in 0..2 {
            reconcile(&rig.billing, &rig.journal, KEY, NATIVE).unwrap();
            assert_eq!(rig.cut(), Some(handoff.from_cut));
        }
        write_handoff(&rig.billing, &rig.journal, KEY, NATIVE, &handoff).unwrap();
        let mut temp = private_fs::temp_file_in(rig.journal.parent().unwrap()).unwrap();
        temp.write_all(to).unwrap();
        temp.write_all(ENTRY).unwrap();
        temp.persist(&rig.journal).unwrap();
        for _ in 0..2 {
            reconcile(&rig.billing, &rig.journal, KEY, NATIVE).unwrap();
            assert_eq!(rig.cut(), Some(handoff.to_cut));
        }
        let recorded: Value = serde_json::from_slice(to).unwrap();
        reconcile_for_launch(
            &rig.billing,
            &rig.journal,
            KEY,
            NATIVE,
            recorded["cwd"].as_str().unwrap(),
        )
        .unwrap();
        assert!(
            !marker.exists(),
            "the recorded new folder clears a surviving marker at startup"
        );
    }
}

#[test]
fn follows_folder_pi_rewrites_a_two_hundred_megabyte_journal() {
    let rig = Rig::new();
    let mut journal = fs::OpenOptions::new()
        .append(true)
        .open(&rig.journal)
        .unwrap();
    let bytes = 200_000_000;
    let len = journal.metadata().unwrap().len();
    let row = b"{\"type\":\"message\",\"text\":\"PI benchmark row\"}\n";
    let block = row.repeat(10_000);
    let last = b"{\"type\":\"message\"}";
    let blocks = (bytes - len - last.len() as u64 - 1) / block.len() as u64;
    for _ in 0..blocks {
        journal.write_all(&block).unwrap();
    }
    let remaining = (bytes - len - blocks * block.len() as u64) as usize;
    // A final padded entry gives an exact input size without timing its creation.
    journal.write_all(last).unwrap();
    journal
        .write_all(&vec![b' '; remaining - last.len() - 1])
        .unwrap();
    journal.write_all(b"\n").unwrap();
    journal.sync_all().unwrap();
    let before = journal.metadata().unwrap().len();
    assert_eq!(before, bytes);
    drop(journal);
    let since = std::time::Instant::now();
    let placement = rewrite(&rig.billing, &rig.journal, KEY, NATIVE, "/a/new").unwrap();
    let elapsed = since.elapsed();
    let written = fs::metadata(&rig.journal).unwrap().len();
    assert_eq!(
        written,
        before + placement.journal_header_bytes.unwrap() - header("/a").len() as u64
    );
    eprintln!("Pi journal: input={before} bytes, replacement={written} bytes, elapsed={elapsed:?}");
}
