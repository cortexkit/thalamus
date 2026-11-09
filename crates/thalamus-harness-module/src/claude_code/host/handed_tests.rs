//! What a pass over a session's file hands the runner ([`Handed`]) checked against what it
//! answered when it fingerprinted every entry of the history: whether the journal still
//! begins with what was handed must come out the same, though only the entries since the
//! settled history are compared now.
use super::*;
use crate::claude_code::journal::compaction_tests::compacted;
use crate::claude_code::journal::lockstep_tests::generated;
use crate::claude_code::journal::EntryRef;

/// What a pass handed when it fingerprinted every entry: the computation [`Handed`]
/// replaced.
struct WholeHanded {
    prints: Vec<u64>,
    newest: Option<String>,
}

impl WholeHanded {
    fn of(entries: &[EntryRef]) -> Self {
        Self {
            prints: entries
                .iter()
                .map(|entry| fingerprint(&format!("{}/{}", entry.mid, entry.body_hash)))
                .collect(),
            newest: entries.last().map(|entry| entry.mid.clone()),
        }
    }

    fn begins(&self, entries: &[EntryRef]) -> bool {
        entries.len() >= self.prints.len()
            && entries.iter().zip(&self.prints).all(|(entry, print)| {
                fingerprint(&format!("{}/{}", entry.mid, entry.body_hash)) == *print
            })
    }
}

/// The journal's entries as a pass named them.
fn named_entries(journal: &Journal, with_reply: bool, named: Named) -> Option<Vec<EntryRef>> {
    let entries = journal.entries(with_reply).ok()?;
    Some(
        entries
            .into_iter()
            .map(|entry| {
                if named.hash_ids {
                    EntryRef {
                        mid: entry.hash_mid.clone(),
                        ..entry
                    }
                } else {
                    entry
                }
            })
            .collect(),
    )
}

/// Follow `text` a line at a time, handing over (with and without the newest answer,
/// under either naming) after each line, and at every later line ask earlier hand-overs
/// (the newest ones, and every tenth older one) whether the journal still begins with
/// them, both ways. Answers how many of those answers were yes and how many no.
fn follow(text: &str, label: &str) -> (usize, usize) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    std::fs::write(&path, "").unwrap();
    let mut journal = Journal::new(&path);
    let mut handed: Vec<(Named, Handed, WholeHanded)> = Vec::new();
    let (mut yes, mut no) = (0, 0);
    let mut written = String::new();
    for (number, line) in text.lines().enumerate() {
        written.push_str(line);
        written.push('\n');
        std::fs::write(&path, &written).unwrap();
        journal.refresh().unwrap();
        for with_reply in [false, true] {
            let Ok(history) = journal.history(with_reply) else {
                continue;
            };
            let entries = [false, true].map(|hash_ids| {
                named_entries(&journal, with_reply, Named { hash_ids }).unwrap()
            });
            let newest = handed.len().saturating_sub(24);
            for (_, (named, earlier, whole)) in handed
                .iter()
                .enumerate()
                .filter(|(k, _)| *k >= newest || k % 10 == 0)
            {
                let begins = earlier.begins(&history, *named);
                assert_eq!(
                    begins,
                    whole.begins(&entries[usize::from(named.hash_ids)]),
                    "{label}, line {}: whether the journal begins with an earlier hand-over",
                    number + 1
                );
                if begins {
                    yes += 1;
                } else {
                    no += 1;
                }
            }
            for hash_ids in [false, true] {
                let named = Named { hash_ids };
                let entries = &entries[usize::from(hash_ids)];
                let now = Handed::of(&history, named);
                let whole = WholeHanded::of(entries);
                assert_eq!(now.len, whole.prints.len(), "{label}: entries handed");
                assert_eq!(now.newest, whole.newest, "{label}: the newest entry handed");
                assert_eq!(
                    &(0..history.len())
                        .map(|at| named.entry(&history, at))
                        .collect::<Vec<_>>(),
                    entries,
                    "{label}: the entries a pass hands over"
                );
                handed.push((named, now, whole));
            }
        }
    }
    (yes, no)
}

/// Whether a session's journal still begins with what a pass handed the runner comes out
/// as when every entry was fingerprinted, on the compacted session and generated ones
/// (repeats across boundaries, resumes, two boundaries in a row), and the entries a pass
/// hands over are the journal's.
#[test]
fn a_hand_over_is_found_again_as_when_every_entry_was_compared() {
    let (mut yes, mut no) = follow(&compacted().0.text(), "the compacted session");
    for seed in 0..6 {
        let (found, lost) = follow(&generated(seed), &format!("generated session {seed}"));
        yes += found;
        no += lost;
    }
    eprintln!("{yes} hand-overs found again, {no} not");
    assert!(yes > 0 && no > 0, "both answers are compared");
}
