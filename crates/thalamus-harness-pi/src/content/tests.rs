use super::*;
use serde_json::json;
use std::io::Write;

const SESSION: &str = "pi-session";

fn header() -> Value {
    json!({"type": "session", "version": 3, "id": SESSION, "cwd": "/project"})
}

fn message(id: &str, parent: Option<&str>, text: &str) -> Value {
    json!({"type": "message", "id": id, "parentId": parent, "timestamp": "2026-10-31T10:00:00.000Z",
        "message": {"role": "user", "content": text}})
}

fn edit(id: &str, parent: &str, target: &str, replacement: Value) -> Value {
    json!({"type": "context_edit", "id": id, "parentId": parent, "targetId": target, "replacement": replacement})
}

fn write(path: &Path, lines: &[Value]) {
    let mut file = File::create(path).unwrap();
    for line in lines {
        writeln!(file, "{line}").unwrap();
    }
}

fn append(path: &Path, lines: &[Value]) {
    let mut file = std::fs::OpenOptions::new().append(true).open(path).unwrap();
    for line in lines {
        writeln!(file, "{line}").unwrap();
    }
}

#[test]
fn restored_message_tail_reads_the_latest_edit_without_reading_the_old_body() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    let newest = message("b", Some("a"), "tail");
    let edited = edit("e", "b", "b", json!({"content":"edited"}));
    write(
        &path,
        &[
            header(),
            message("a", None, &"x".repeat(1 << 20)),
            newest.clone(),
            edited.clone(),
        ],
    );
    let found = Journal::new(&path, SESSION)
        .newest_in_tail(4096, |entry| entry["type"] == "message")
        .unwrap();
    assert_eq!(
        found,
        Some(Found {
            entry: newest,
            last_edit: Some(edited)
        })
    );
    assert!(matches!(
        Journal::new(&path, SESSION).newest_in_tail(4096, |entry| entry["id"] == "a"),
        Err(Error::Invalid(_))
    ));
}

#[test]
fn reads_active_path_entries_with_their_last_edit_and_never_an_abandoned_branch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    let a = message("a", None, "one");
    let b = message("b", Some("a"), "two");
    // An abandoned branch from `a`, with an edit of `a` that the active path never saw.
    let x = message("x", Some("a"), "abandoned");
    let x_edit = edit("xe", "x", "a", json!({"content": "abandoned edit"}));
    let first = edit("e1", "b", "a", json!({"content": "first"}));
    let last = edit("e2", "e1", "a", json!({"content": "last"}));
    let c = message("c", Some("e2"), "three");
    write(
        &path,
        &[
            header(),
            a.clone(),
            x.clone(),
            x_edit,
            b.clone(),
            first,
            last.clone(),
            c.clone(),
        ],
    );
    let mut journal = Journal::new(&path, SESSION);
    let found = journal.entries(&["a", "b", "c", "x", "missing"]).unwrap();
    assert_eq!(
        found["a"],
        Found {
            entry: a,
            last_edit: Some(last)
        }
    );
    assert_eq!(
        found["b"],
        Found {
            entry: b,
            last_edit: None
        }
    );
    assert_eq!(
        found["c"],
        Found {
            entry: c,
            last_edit: None
        }
    );
    assert!(
        !found.contains_key("x"),
        "an abandoned branch's entry was served"
    );
    assert!(!found.contains_key("missing"));
}

#[test]
fn fixed_journal_verification_checks_the_active_branch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    write(
        &path,
        &[
            header(),
            message("root", None, "one"),
            message("abandoned", Some("root"), "two"),
            message("current", Some("root"), "three"),
            edit("edit", "current", "root", json!({"content": "four"})),
        ],
    );
    for (wanted, found) in [
        (None, true),
        (Some("root"), true),
        (Some("current"), true),
        (Some("abandoned"), false),
        (Some("absent"), false),
    ] {
        assert_eq!(Journal::verify_path(&path, SESSION, wanted).unwrap(), found);
    }
    append(&path, &[message("broken", Some("missing-parent"), "five")]);
    assert!(Journal::verify_path(&path, SESSION, None).is_err());
    // The point reader can prove the root is off the path without resolving the
    // missing parent. A whole-path verification still refuses the broken path.
    assert!(!Journal::verify_path(&path, SESSION, Some("root")).unwrap());
    assert!(Journal::verify_path(&path, SESSION, Some("broken")).unwrap());
}

#[test]
fn appends_extend_the_path_and_a_branch_switch_rebuilds_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    let a = message("a", None, "one");
    let b = message("b", Some("a"), "two");
    write(&path, &[header(), a.clone(), b.clone()]);
    let mut journal = Journal::new(&path, SESSION);
    assert_eq!(journal.entries(&["b"]).unwrap()["b"].entry, b);
    let c = message("c", Some("b"), "three");
    append(&path, std::slice::from_ref(&c));
    assert_eq!(journal.entries(&["c"]).unwrap()["c"].entry, c);
    // Pi moves to a branch from `a`: `b` and `c` leave the active path.
    let d = message("d", Some("a"), "branch");
    append(&path, std::slice::from_ref(&d));
    let found = journal.entries(&["a", "b", "c", "d"]).unwrap();
    assert_eq!(
        found.keys().map(String::as_str).collect::<HashSet<_>>(),
        HashSet::from(["a", "d"])
    );
}

#[test]
fn a_rewritten_journal_is_read_from_its_new_offsets() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    let a = message("a", None, "one");
    let b = message("b", Some("a"), "two");
    write(&path, &[header(), a.clone(), b.clone()]);
    let mut journal = Journal::new(&path, SESSION);
    assert_eq!(journal.entries(&["a", "b"]).unwrap().len(), 2);
    // A migration rewrites every line with a new header and padding, so offsets move.
    let mut migrated = header();
    migrated["version"] = json!(4);
    let mut a2 = a.clone();
    a2["note"] = json!("x".repeat(100));
    write(&path, &[migrated, a2.clone(), b.clone()]);
    let found = journal.entries(&["a", "b"]).unwrap();
    assert_eq!(found["a"].entry, a2);
    assert_eq!(found["b"].entry, b);
}

#[test]
fn a_torn_last_line_is_not_read() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    let a = message("a", None, "one");
    write(&path, &[header(), a.clone()]);
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    write!(file, "{}", message("b", Some("a"), "torn")).unwrap();
    let mut journal = Journal::new(&path, SESSION);
    let found = journal.entries(&["a", "b"]).unwrap();
    assert_eq!(found["a"].entry, a);
    assert!(!found.contains_key("b"));
}

#[test]
fn another_sessions_file_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    write(&path, &[header(), message("a", None, "one")]);
    let mut journal = Journal::new(&path, "other-session");
    assert!(matches!(journal.entries(&["a"]), Err(Error::Invalid(_))));
}

/// Reading entries near the leaf reads about a block, not the journal, however long it is.
#[test]
fn reads_near_the_leaf_never_read_older_history() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    let mut lines = vec![header()];
    let mut parent: Option<String> = None;
    for index in 0..20_000 {
        let id = format!("m{index}");
        lines.push(message(&id, parent.as_deref(), &"text ".repeat(20)));
        parent = Some(id);
    }
    write(&path, &lines);
    let size = std::fs::metadata(&path).unwrap().len();
    let mut journal = Journal::new(&path, SESSION);
    let found = journal.entries(&["m19999", "m19990"]).unwrap();
    assert_eq!(found.len(), 2);
    assert!(
        journal.bytes_read < 4 * BLOCK_BYTES as u64,
        "read {} of {size} bytes for two entries near the leaf",
        journal.bytes_read
    );
    // A walk back to the oldest entry reads each byte about once, not once per step.
    let before = journal.bytes_read;
    assert!(journal.entries(&["m0"]).unwrap().contains_key("m0"));
    assert!(
        journal.bytes_read - before < 3 * size,
        "walking back read {} bytes of a {size}-byte journal",
        journal.bytes_read - before
    );
}

/// The whole active path comes back oldest first, control entries included and an
/// abandoned branch left out. A window reads only the lines after its start, and a
/// later read after Pi appended reads only the new one, never the whole journal.
#[test]
fn the_path_reads_in_order_and_a_window_reads_only_its_lines() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    let long = "x".repeat(2_000);
    let mut lines = vec![
        header(),
        message("a", None, "one"),
        message("x", Some("a"), "abandoned"),
    ];
    let mut parent = "a".to_owned();
    for n in 0..300 {
        let id = format!("m{n}");
        lines.push(message(&id, Some(&parent), &long));
        parent = id;
    }
    lines.push(json!({"type": "compaction", "id": "c", "parentId": parent,
        "summary": "s", "firstKeptEntryId": "m299", "tokensBefore": 1}));
    lines.push(message("d", Some("c"), "three"));
    write(&path, &lines);
    let total = std::fs::metadata(&path).unwrap().len();
    let ids = |found: &[Found]| -> Vec<String> {
        found
            .iter()
            .map(|f| f.entry["id"].as_str().unwrap().to_owned())
            .collect()
    };
    let first = ids(&Journal::new(&path, SESSION).path().unwrap());
    assert_eq!(first.len(), 303);
    assert_eq!(&first[..2], ["a", "m0"], "the abandoned branch is left out");
    assert_eq!(
        &first[first.len() - 2..],
        ["c", "d"],
        "control entries stay in place"
    );

    let mut journal = Journal::new(&path, SESSION);
    let window = ids(&journal.path_after(Some("m290")).unwrap().unwrap());
    assert_eq!(window.first().map(String::as_str), Some("m291"));
    assert_eq!(&window[window.len() - 2..], ["c", "d"]);
    let read = journal.bytes_read;
    assert!(
        read < total / 2,
        "the first window read read {read} of {total} bytes"
    );
    append(&path, &[message("e", Some("d"), "four")]);
    let again = ids(&journal.path_after(Some("m290")).unwrap().unwrap());
    assert_eq!(again.last().map(String::as_str), Some("e"));
    assert_eq!(again.len(), window.len() + 1);
    let more = journal.bytes_read - read;
    assert!(
        more < total / 2,
        "a read after one append read {more} of the journal's {total} bytes"
    );
    assert!(
        journal.path_after(Some("x")).unwrap().is_none(),
        "an entry off the active path starts no window"
    );
}

/// Pi writes a session's file only once its first reply ends: before then the path is
/// empty, not an error.
#[test]
fn a_session_pi_has_not_written_yet_has_an_empty_path() {
    let dir = tempfile::tempdir().unwrap();
    let mut journal = Journal::new(&dir.path().join("session.jsonl"), SESSION);
    assert!(journal.path().unwrap().is_empty());
}

/// Writes a journal of `count` messages `m0`, `m1`, ... in one chain, about 200 bytes a
/// line, with an abandoned branch entry after each entry `branches` names: `(id, n)` is
/// entry `id`, a child of `m{n}`, written right after it. Answers the file's size.
fn chain_journal(path: &Path, count: usize, branches: &[(&str, usize)]) -> u64 {
    let text = "text ".repeat(30);
    let mut lines = vec![header()];
    for n in 0..count {
        let parent = n.checked_sub(1).map(|p| format!("m{p}"));
        lines.push(message(&format!("m{n}"), parent.as_deref(), &text));
        for (id, _) in branches.iter().filter(|(_, at)| *at == n) {
            lines.push(message(id, Some(&format!("m{n}")), "abandoned"));
        }
    }
    write(path, &lines);
    std::fs::metadata(path).unwrap().len()
}

/// A walk back to the oldest entry reads each byte of the journal once, and a whole-path
/// read reads it twice (back for the path, then forward for the entries), however the
/// lines fall on the blocks read: a line that begins before the bytes read so far is
/// completed from the block before them, not by reading its end again.
#[test]
fn a_backward_walk_reads_each_byte_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    let size = chain_journal(&path, 20_000, &[]);
    let slack = 4 * BLOCK_BYTES as u64;
    let mut journal = Journal::new(&path, SESSION);
    assert!(journal.entries(&["m0"]).unwrap().contains_key("m0"));
    assert!(
        journal.bytes_read < size + slack,
        "walking back to the oldest entry read {} bytes of a {size}-byte journal",
        journal.bytes_read
    );
    let mut journal = Journal::new(&path, SESSION);
    assert_eq!(journal.path().unwrap().len(), 20_000);
    assert!(
        journal.bytes_read < 2 * size + slack,
        "the whole path read {} bytes of a {size}-byte journal",
        journal.bytes_read
    );
}

/// Lines longer than a block read back and forth whole, wherever they fall.
#[test]
fn lines_longer_than_a_block_read_whole() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    let mut lines = vec![header()];
    for n in 0..12usize {
        let parent = n.checked_sub(1).map(|p| format!("m{p}"));
        // Alternately short, a little over a block, and several blocks long.
        let text = "y".repeat([10, BLOCK_BYTES + 7, 3 * BLOCK_BYTES + 1][n % 3]);
        lines.push(message(&format!("m{n}"), parent.as_deref(), &text));
    }
    write(&path, &lines);
    let found = Journal::new(&path, SESSION).path().unwrap();
    let entries: Vec<&Value> = found.iter().map(|found| &found.entry).collect();
    assert_eq!(entries, lines[1..].iter().collect::<Vec<_>>());
    let mut journal = Journal::new(&path, SESSION);
    let found = journal.entries(&["m0", "m4", "m11"]).unwrap();
    for id in ["m0", "m4", "m11"] {
        let n: usize = id[1..].parse().unwrap();
        assert_eq!(found[id].entry, lines[n + 1], "{id}");
    }
}

/// A line of many blocks is put together once when a backward walk finds its start, not
/// again for each block it crosses, and the lines around it read as they were written.
#[test]
fn a_backward_walk_puts_a_long_line_together_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    let lines = [
        header(),
        message("m0", None, "before"),
        message("m1", Some("m0"), &"y".repeat(64 * BLOCK_BYTES + 11)),
        message("m2", Some("m1"), "after"),
    ];
    write(&path, &lines);
    let size = std::fs::metadata(&path).unwrap().len();
    let mut journal = Journal::new(&path, SESSION);
    let found = journal.entries(&["m0", "m1", "m2"]).unwrap();
    for (id, line) in ["m0", "m1", "m2"].into_iter().zip(&lines[1..]) {
        assert!(found[id].entry == *line, "{id} reads differently");
    }
    assert!(
        (size / 2..2 * size).contains(&journal.bytes_joined),
        "putting the lines of a {size}-byte journal together copied {} bytes",
        journal.bytes_joined
    );
}

/// Many neighbouring entries read by their ids cost about their own bytes, although the ids
/// are given in no order: they are read in the order of the file. An edit far from its entry
/// is still found.
#[test]
fn entries_read_by_id_are_read_in_file_order() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    let size = chain_journal(&path, 20_000, &[]);
    let last = edit("e", "m19999", "m5000", json!({"content": "edited"}));
    append(&path, std::slice::from_ref(&last));
    let mut journal = Journal::new(&path, SESSION);
    // Index the whole path first, so only the entries' own lines are read below.
    assert!(journal.entries(&["m0"]).unwrap().contains_key("m0"));
    let before = journal.bytes_read;
    let ids: Vec<String> = (4_000..6_000).map(|n| format!("m{n}")).collect();
    let wanted: Vec<&str> = ids.iter().map(String::as_str).collect();
    let found = journal.entries(&wanted).unwrap();
    assert_eq!(found.len(), ids.len());
    for id in &ids {
        assert_eq!(found[id].entry["id"], id.as_str());
        let edited = (id == "m5000").then_some(&last);
        assert_eq!(found[id].last_edit.as_ref(), edited, "{id}");
    }
    let read = journal.bytes_read - before;
    assert!(
        read < size / 10 + 4 * BLOCK_BYTES as u64,
        "a tenth of a {size}-byte journal read {read} bytes"
    );
}

/// An entry no longer on the active path is answered as off it from its own line: the
/// walk ends there, not at the root, for a point read and for a window starting after it,
/// and a reader that already passed its line answers at once.
#[test]
fn an_entry_off_the_path_is_answered_without_walking_to_the_root() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    let size = chain_journal(&path, 20_000, &[("x", 19_800), ("y", 19_200)]);
    let near = 4 * BLOCK_BYTES as u64;
    let mut journal = Journal::new(&path, SESSION);
    assert!(journal.entries(&["x"]).unwrap().is_empty());
    assert!(
        journal.bytes_read < near,
        "a point read of an entry 200 back and off the path read {} of {size} bytes",
        journal.bytes_read
    );
    let before = journal.bytes_read;
    assert!(journal.path_after(Some("x")).unwrap().is_none());
    assert!(
        journal.bytes_read - before < near,
        "a window after it walked on"
    );

    // A reader whose window read already walked past `y`'s line answers at once.
    let mut journal = Journal::new(&path, SESSION);
    assert_eq!(
        journal.path_after(Some("m19000")).unwrap().unwrap().len(),
        999
    );
    let before = journal.bytes_read;
    assert!(journal
        .entries(&["y", "m19500"])
        .unwrap()
        .keys()
        .eq(["m19500"]));
    assert!(
        journal.bytes_read - before < near,
        "a point read of an entry the window's walk passed read {} more bytes",
        journal.bytes_read - before
    );

    // The path moves to a branch from before the window's start: the window's start is
    // off the path, which its own line shows.
    append(&path, &[message("z", Some("m18000"), "branch")]);
    let before = journal.bytes_read;
    assert!(journal.path_after(Some("m19000")).unwrap().is_none());
    assert!(
        journal.bytes_read - before < size / 4,
        "a window whose start left the path read {} of {size} bytes",
        journal.bytes_read - before
    );
    // The new path is read as it is.
    let window = journal.path_after(Some("m17999")).unwrap().unwrap();
    let ids: Vec<&str> = window
        .iter()
        .map(|f| f.entry["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["m18000", "z"]);
}

/// A window read looks only at its own entries, however far back point reads have
/// indexed the path: a read of the oldest entry doesn't make every later window read
/// look through the whole path.
#[test]
fn a_window_read_costs_its_window_however_far_back_point_reads_walked() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    chain_journal(&path, 20_000, &[]);
    let mut journal = Journal::new(&path, SESSION);
    assert_eq!(
        journal.path_after(Some("m19700")).unwrap().unwrap().len(),
        299
    );
    assert!(journal.entries(&["m0"]).unwrap().contains_key("m0"));
    journal.index.examined.set(0);
    let rows = journal
        .served_after(Some("m19700"), |entry, _| Ok((entry, 0)))
        .unwrap()
        .unwrap();
    assert_eq!(rows.len(), 299);
    assert!(
        journal.index.examined.get() <= 300,
        "a 299-entry window read looked at {} indexed entries",
        journal.index.examined.get()
    );
}

/// What reading a long journal costs, at 1,000 and 150,000 entries of about 1 KB each,
/// with the window a model request reads starting 700 entries before the leaf: each
/// read's time and the bytes it read from the file. The journal also holds one abandoned
/// branch entry inside the window, as a person's `/tree` leaves behind. Prints a table and
/// asserts only what each read answers. Each file is read through once before it is
/// measured, as Pi's own journal is in the page cache, so the times are the reader's
/// work rather than the disk's. Run in release mode with `--nocapture`;
/// `THALAMUS_COST_SIZES` (comma-separated) measures only those sizes.
#[test]
#[ignore = "a measurement: run in release mode with --nocapture"]
fn journal_read_cost_at_1k_and_150k_entries() {
    use std::time::{Duration, Instant};
    const WINDOW: usize = 700;
    const WARM_READS: usize = 50;
    let sizes: Vec<usize> = std::env::var("THALAMUS_COST_SIZES")
        .map(|sizes| {
            sizes
                .split(',')
                .map(|s| s.trim().parse().unwrap())
                .collect()
        })
        .unwrap_or_else(|_| vec![1_000, 150_000]);
    let serve = |entry: Value, _: Option<&Value>| Ok((entry, 0));
    let id = |n: usize| format!("m{n:06}");
    for size in sizes {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("base.jsonl");
        let body = "x".repeat(1_000);
        let abandoned = size - WINDOW / 2;
        let mut lines = vec![header()];
        for n in 0..size {
            let parent = n.checked_sub(1).map(id);
            if n == abandoned {
                lines.push(message("x", parent.as_deref(), "abandoned"));
            }
            lines.push(message(&id(n), parent.as_deref(), &body));
        }
        write(&base, &lines);
        drop(std::fs::read(&base).unwrap());
        drop(lines);
        let file_bytes = std::fs::metadata(&base).unwrap().len();
        let after = id(size - WINDOW - 1);
        let copy = |name: &str| {
            let path = dir.path().join(name);
            std::fs::copy(&base, &path).unwrap();
            drop(std::fs::read(&path).unwrap());
            path
        };
        let mut rows: Vec<(&str, Duration, u64, String)> = Vec::new();
        let mut timed = |name: &'static str,
                         journal: &mut Journal,
                         read: &mut dyn FnMut(&mut Journal) -> String| {
            let bytes = journal.bytes_read;
            let started = Instant::now();
            let answer = read(journal);
            rows.push((name, started.elapsed(), journal.bytes_read - bytes, answer));
        };
        let window =
            |journal: &mut Journal| match journal.served_after(Some(&after), serve).unwrap() {
                Some(rows) => format!("{} rows", rows.len()),
                None => "not on the path".to_owned(),
            };
        let median = |journal: &mut Journal| {
            let mut times: Vec<Duration> = (0..WARM_READS)
                .map(|_| {
                    let started = Instant::now();
                    journal.served_after(Some(&after), serve).unwrap().unwrap();
                    started.elapsed()
                })
                .collect();
            times.sort_unstable();
            format!("median of {WARM_READS}: {:?}", times[WARM_READS / 2])
        };

        let path = copy("window.jsonl");
        let mut journal = Journal::new(&path, SESSION);
        timed("first window read, new reader", &mut journal, &mut |j| {
            window(j)
        });
        append(&path, &[message(&id(size), Some(&id(size - 1)), &body)]);
        timed("window read after one append", &mut journal, &mut |j| {
            window(j)
        });
        timed("warm window read, no append", &mut journal, &mut |j| {
            median(j)
        });
        timed("point read of the oldest entry", &mut journal, &mut |j| {
            format!("{} found", j.entries(&[&id(0)]).unwrap().len())
        });
        timed(
            "warm window read after that point read",
            &mut journal,
            &mut |j| median(j),
        );

        let mut journal = Journal::new(&base, SESSION);
        timed("whole-path read, new reader", &mut journal, &mut |j| {
            format!("{} entries", j.path().unwrap().len())
        });
        let mut journal = Journal::new(&base, SESSION);
        timed(
            "lookup of an id off the path, new reader",
            &mut journal,
            &mut |j| format!("{} found", j.entries(&["x"]).unwrap().len()),
        );
        let mut journal = Journal::new(&base, SESSION);
        timed(
            "lookup of an id not in the journal, new reader",
            &mut journal,
            &mut |j| format!("{} found", j.entries(&["missing"]).unwrap().len()),
        );

        let path = copy("inside.jsonl");
        let mut journal = Journal::new(&path, SESSION);
        window(&mut journal);
        append(&path, &[message("y", Some(&id(size - 100)), "branch")]);
        timed("branch inside the window", &mut journal, &mut |j| window(j));

        let path = copy("before.jsonl");
        let mut journal = Journal::new(&path, SESSION);
        window(&mut journal);
        append(
            &path,
            &[message("z", Some(&id(size - WINDOW - 200)), "branch")],
        );
        timed("branch before the window's start", &mut journal, &mut |j| {
            window(j)
        });

        eprintln!("journal read cost: entries={size} file_bytes={file_bytes}");
        for (name, elapsed, bytes, answer) in rows {
            eprintln!("journal read cost: entries={size} | {name} | {elapsed:?} | {bytes} bytes read | {answer}");
        }
    }
}
