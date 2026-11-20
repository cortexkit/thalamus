use super::*;
use compaction_tests::{assistant, merged, text, user, SessionFile, MARKER};
use std::io::Write;

#[test]
fn a_late_marker_blob_updates_hash_positions_without_renaming_the_kept_entries() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    let mut file = SessionFile::default();
    let prompt = user(json!("prompt"));
    let merged = merged(MARKER, "prompt");
    file.blob(&prompt);
    file.request("r1", None, 0, &[&prompt]);
    file.compact("b1", MARKER);
    file.request("r2", None, 0, &[&merged, &prompt, &merged]);
    std::fs::write(&path, file.text()).unwrap();
    let mut journal = Journal::new(&path);
    journal.refresh().unwrap();
    assert!(matches!(
        journal.history(false),
        Err(JournalError::Unresolved(_))
    ));

    file.lines.clear();
    file.blob(&merged);
    file.request("r3", Some("r2"), 3, &[&prompt]);
    File::options()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(file.text().as_bytes())
        .unwrap();
    journal.refresh().unwrap();
    let history = journal.history(false).unwrap();
    let p = message_hash(&prompt);
    let m = message_hash(&merged);
    assert_eq!(history.mid(1), m);
    assert_eq!(history.mid(2), format!("{p}.1"));
    assert_eq!(history.mid(3), format!("{m}.1"));
    assert_eq!(history.mid(4), format!("{p}.3"));
    assert_eq!(history.hash_mid(1), format!("{p}.1"));
    assert_eq!(history.hash_mid(2), format!("{p}.2"));
    assert_eq!(history.hash_mid(3), m);
    assert_eq!(history.align(&[p.clone(), p.clone()]), (1, 2));
    assert_eq!(history.align(&[p]), (4, 1));
    assert_eq!(history.position_of_mid(&m), Some(1));
}

#[test]
fn a_growing_assistant_reply_matches_only_its_latest_visible_fingerprint_after_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    let mut file = SessionFile::default();
    let prompt = user(json!("prompt"));
    let full = assistant(&[text("first"), text("second")]);
    let partial = assistant(&[text("first")]);
    file.blob(&prompt);
    file.request("r1", None, 0, &[&prompt]);
    file.answer("msg_answer", "r1", &[text("first"), text("second")]);
    file.compact("b1", MARKER);
    file.blob(&partial);
    file.blob(&full);
    file.request("r2", None, 0, &[&partial, &full]);
    std::fs::write(&path, file.text()).unwrap();
    let mut journal = Journal::new(&path);
    journal.refresh().unwrap();
    let history = journal.history(false).unwrap();
    assert_eq!(
        history.mid(2),
        history.hash_mid(2),
        "a partial fingerprint must not use the reply's id"
    );
    assert!(journal
        .unlinked_blobs
        .contains(&unhex(&message_hash(&partial)).unwrap()));
    assert!(!journal
        .unlinked_blobs
        .contains(&unhex(&message_hash(&full)).unwrap()));
}

#[test]
fn alignment_agrees_with_exhaustive_search_across_the_boundary_and_on_ties() {
    fn words(len: usize) -> impl Iterator<Item = Vec<Hash>> {
        (0..(1 << len)).map(move |bits| {
            (0..len)
                .map(|at| [0xaa + ((bits >> at) & 1) as u8; 32])
                .collect()
        })
    }
    for len in 0..=5 {
        for hashes in words(len) {
            let history_hashes: Vec<_> = hashes.iter().map(hex).collect();
            let text: Vec<_> = history_hashes.iter().map(String::as_str).collect();
            for split in 0..=len {
                let mut journal = Journal::new("unused.jsonl");
                for &hash in &hashes {
                    journal.messages.insert(
                        hash,
                        Indexed {
                            role: "user".into(),
                            source: Source::Blob(Span { offset: 0, len: 0 }),
                        },
                    );
                }
                journal.take_request(&json!({"id":"first", "tail":history_hashes[..split]}), 0);
                journal.settle();
                journal.take_request(&json!({"id":"last", "tail":history_hashes[split..]}), 1);
                let view = journal.history(false).unwrap();
                for size in 0..=5 {
                    for wanted in words(size) {
                        let wanted: Vec<_> = wanted.iter().map(hex).collect();
                        assert_eq!(view.align(&wanted), reference::align(&text, &wanted));
                    }
                }
                let invalid = [hex(&[0xaa; 32]), hex(&[0xbb; 32]).to_uppercase()];
                assert_eq!(view.align(&invalid), reference::align(&text, &invalid));
            }
        }
    }
}
