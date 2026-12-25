use super::*;
use std::io::{BufWriter, Write};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

#[derive(Default)]
pub(super) struct Work {
    compared: AtomicUsize,
    named: AtomicUsize,
    copied: AtomicUsize,
}

impl Work {
    pub(super) fn compared(&self) {
        self.compared.fetch_add(1, Relaxed);
    }

    pub(super) fn named(&self, entries: usize) {
        self.named.fetch_add(entries, Relaxed);
    }

    pub(super) fn copied(&self, bytes: usize) {
        self.copied.fetch_add(bytes, Relaxed);
    }

    pub(super) fn copy_hashes(&self, hashes: usize) {
        self.copied(hashes * size_of::<Hash>());
    }

    fn take(&self) -> (usize, usize, usize) {
        (
            self.compared.swap(0, Relaxed),
            self.named.swap(0, Relaxed),
            self.copied.swap(0, Relaxed),
        )
    }
}

fn record(out: &mut impl Write, value: Value) {
    writeln!(out, "{value}").unwrap();
}

fn blob(out: &mut impl Write, role: &str, text: &str) -> String {
    let message = json!({"role": role, "content": [{"type": "text", "text": text}]});
    let hash = message_hash(&message);
    record(
        out,
        json!({"type":"api-request-blob", "hash":hash, "message":message}),
    );
    hash
}

#[test]
fn journal_work_follows_new_entries_and_compares_the_repeated_window_linearly() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("chain.jsonl");
    let mut out = BufWriter::new(File::create(&path).unwrap());
    let mut journal = Journal::new(&path);
    let mut appended = Vec::new();
    let mut looked_up = Vec::new();
    for at in 0usize..10_000 {
        let hash = blob(&mut out, "user", &format!("prompt {at}"));
        if [999, 9999].contains(&at) {
            out.flush().unwrap();
            assert!(journal.refresh().unwrap());
            journal.work.take();
        }
        record(
            &mut out,
            json!({"type":"api-request", "id":at.to_string(), "base":at.checked_sub(1).map(|n| n.to_string()), "keep":at, "tail":[hash]}),
        );
        if [999, 9999].contains(&at) {
            out.flush().unwrap();
            assert!(journal.refresh().unwrap());
            let work = journal.work.take();
            eprintln!(
                "extending request at {} messages (compared, named, bytes copied): {work:?}",
                at + 1
            );
            appended.push(work);
            let history = journal.history(false).unwrap();
            assert_eq!(history.len(), at + 1);
            assert_eq!(history.position_of_mid(&history.mid(0)), Some(0));
            let work = journal.work.take();
            eprintln!(
                "lookup at {} messages (compared, named, bytes copied): {work:?}",
                at + 1
            );
            looked_up.push(work);
        }
    }

    for pairs in [1_000, 10_000] {
        let path = dir.path().join(format!("pairs-{pairs}.jsonl"));
        let mut out = BufWriter::new(File::create(&path).unwrap());
        let prompt = blob(&mut out, "user", "prompt");
        let answer = blob(&mut out, "assistant", "answer");
        let mut wanted: Vec<_> = [prompt, answer]
            .into_iter()
            .cycle()
            .take(2 * pairs)
            .collect();
        record(
            &mut out,
            json!({"type":"api-request", "id":"repeated", "keep":0, "tail":wanted}),
        );
        out.flush().unwrap();
        let mut journal = Journal::new(path);
        assert!(journal.refresh().unwrap());
        journal.work.take();
        let history = journal.history(false).unwrap();
        assert_eq!(history.align(&wanted), (0, wanted.len()));
        let (compared, names, copied) = journal.work.take();
        eprintln!("matching {pairs} pairs (compared, named, bytes copied): ({compared}, {names}, {copied})");
        assert!(
            compared <= wanted.len(),
            "the complete match compares at most one window"
        );
        assert_eq!(
            (names, copied),
            (0, 0),
            "lookup only borrows existing entries"
        );

        // One unsent message makes every candidate a partial match, so a shortcut for a
        // complete match cannot hide repeated comparisons of overlapping prefixes.
        let matched = wanted.len();
        wanted.push(hex(&[255; 32]));
        assert_eq!(history.align(&wanted), (0, matched));
        let (compared, names, copied) = journal.work.take();
        eprintln!("matching {pairs} pairs plus an unseen tail (compared, named, bytes copied): ({compared}, {names}, {copied})");
        assert!(
            compared <= 4 * wanted.len(),
            "the partial match must reuse overlap"
        );
        assert_eq!((names, copied), (0, 0));
    }
    assert_eq!(
        appended,
        [(0, 1, 32); 2],
        "appends must not copy or rename the kept prefix"
    );
    assert_eq!(
        looked_up,
        [(0, 0, 0); 2],
        "lookups must not rebuild the window"
    );
}
