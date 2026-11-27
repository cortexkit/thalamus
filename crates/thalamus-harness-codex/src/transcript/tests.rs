use super::*;
use std::fs;
use std::io::Write;

const MEASURED: &[u8] = include_bytes!("../../fixtures/transcript/measured.jsonl");
const PARTIAL_TAIL: &[u8] = include_bytes!("../../fixtures/transcript/partial-tail.jsonl");
const UNKNOWN_EVENT: &[u8] = include_bytes!("../../fixtures/transcript/unknown-event.jsonl");
const UNKNOWN_CRITICAL: &[u8] = include_bytes!("../../fixtures/transcript/unknown-critical.jsonl");
const DUPLICATE: &[u8] = include_bytes!("../../fixtures/transcript/duplicate-client-id.jsonl");

const THREAD: &str = "01a14909-e7f5-7303-8d8b-b0e137add703";
const ROLLOUT_NAME: &str = "rollout-2026-10-17T10-45-48-01a14909-e7f5-7303-8d8b-b0e137add703.jsonl";
const TURN_FIRST: &str = "01a14909-e8e6-7740-89f2-d15e1c5a24a2";
const TURN_STEERED: &str = "01a14909-ea0f-79e0-b3c9-34124587aa3c";
const TURN_INTERRUPTED: &str = "01a14909-ebe3-7423-9626-fa866fc0128d";
const TURN_RESUMED: &str = "01a14909-ef20-76d1-9a13-b45fcb6daeef";
const TURN_COMPACT: &str = "01a14909-f033-7371-a616-5cb17761e04d";
const CLIENT_FIRST: &str = "477fa9b1-b984-581c-b345-853fadc58804";
const CLIENT_STEER: &str = "5b151000-5588-5ebf-a112-020bea1bbcaf";

const FILE: FileIdentity = FileIdentity {
    device: 1,
    inode: 1,
};

fn parse(bytes: &[u8]) -> Result<Transcript> {
    Transcript::parse(FILE, bytes)
}

/// The fixture's complete lines, each with its newline.
fn lines(bytes: &[u8]) -> Vec<&[u8]> {
    bytes.split_inclusive(|b| *b == b'\n').collect()
}

fn replace(bytes: &[u8], from: &str, to: &str) -> Vec<u8> {
    let text = std::str::from_utf8(bytes).unwrap();
    assert!(text.contains(from), "fixture lacks {from:?}");
    text.replacen(from, to, 1).into_bytes()
}

/// A private stand-in for `$CODEX_HOME` with the rollout at its measured path.
fn codex_home(bytes: &[u8]) -> (tempfile::TempDir, PathBuf) {
    let home = tempfile::tempdir().unwrap();
    let day = home.path().join("sessions/2026/10/17");
    fs::create_dir_all(&day).unwrap();
    let path = day.join(ROLLOUT_NAME);
    fs::write(&path, bytes).unwrap();
    (home, path)
}

#[test]
fn rollout_fixtures_use_synthetic_git_metadata() {
    for (name, bytes) in [
        ("measured", MEASURED),
        ("partial-tail", PARTIAL_TAIL),
        ("unknown-event", UNKNOWN_EVENT),
        ("unknown-critical", UNKNOWN_CRITICAL),
        ("duplicate-client-id", DUPLICATE),
    ] {
        let first_row: serde_json::Value = serde_json::from_slice(lines(bytes)[0]).unwrap();
        let git = &first_row["payload"]["git"];
        assert!(
            git["branch"] == "example-branch"
                && git["commit_hash"] == "0123456789abcdef0123456789abcdef01234567",
            "{name} fixture did not scrub its Git branch and commit"
        );
    }
}

#[test]
fn measured_rollout_reads_every_row() {
    let transcript = parse(MEASURED).unwrap();
    assert_eq!(transcript.rows().len(), 48);
    assert!(transcript.skipped().is_empty());
    assert_eq!(transcript.held_tail_bytes(), 0);
    assert_eq!(transcript.end().offset, MEASURED.len() as u64);
    assert_eq!(transcript.end().row, 48);
    let count = |want: fn(&RowKind) -> bool| {
        transcript
            .rows()
            .iter()
            .filter(|row| want(&row.kind))
            .count()
    };
    // Row counts of the rollout codex-cli 0.144.0 wrote in the probe run.
    assert_eq!(count(|k| matches!(k, RowKind::SessionMeta)), 1);
    assert_eq!(count(|k| matches!(k, RowKind::WorldState)), 1);
    assert_eq!(count(|k| matches!(k, RowKind::ResponseItem { .. })), 14);
    assert_eq!(count(|k| matches!(k, RowKind::TurnContext)), 4);
    assert_eq!(count(|k| matches!(k, RowKind::Event(_))), 27);
    assert_eq!(count(|k| matches!(k, RowKind::Compacted(_))), 1);
    let meta = transcript.meta();
    assert_eq!(meta.cli_version, "0.144.0");
    assert_eq!(meta.history_mode, "legacy");
    assert_eq!(meta.model_provider.as_deref(), Some("probe"));
    assert_eq!(meta.cwd.as_deref(), Some("/scrubbed/private/workspace"));
    let reasoning = &transcript.rows()[8];
    assert_eq!(
        reasoning.kind,
        RowKind::ResponseItem {
            item_type: "reasoning".into(),
            role: None
        }
    );
}

#[test]
fn ids_reconstruct_thread_and_turns() {
    let transcript = parse(MEASURED).unwrap();
    assert_eq!(transcript.thread_id(), THREAD);
    assert_eq!(transcript.meta().session_id.as_deref(), Some(THREAD));
    assert_eq!(
        transcript.meta().window_id.as_deref(),
        Some("01a14909-e7f5-7303-8d8b-b0f0940500b8")
    );
    let turns: Vec<(&str, u64, TurnEnd)> = transcript
        .turns()
        .iter()
        .map(|turn| (turn.turn_id.as_str(), turn.started_row, turn.end.clone()))
        .collect();
    assert_eq!(
        turns,
        vec![
            (TURN_FIRST, 1, TurnEnd::Completed { row: 12 }),
            (TURN_STEERED, 13, TurnEnd::Completed { row: 25 }),
            (
                TURN_INTERRUPTED,
                26,
                TurnEnd::Aborted {
                    row: 31,
                    reason: Some("interrupted".into())
                }
            ),
            (TURN_RESUMED, 32, TurnEnd::Completed { row: 39 }),
            (TURN_COMPACT, 40, TurnEnd::Completed { row: 47 }),
        ]
    );
    // user_message rows carry no turn id of their own; they inherit the open turn.
    let users: Vec<(Option<&str>, Option<&str>)> = transcript
        .rows()
        .iter()
        .filter_map(|row| match &row.kind {
            RowKind::Event(Event::UserMessage { client_id, .. }) => {
                Some((client_id.as_deref(), row.turn_id.as_deref()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        users,
        vec![
            (Some(CLIENT_FIRST), Some(TURN_FIRST)),
            (
                Some("b80592d7-5f69-595b-aa65-7c6653a038a8"),
                Some(TURN_STEERED)
            ),
            (Some(CLIENT_STEER), Some(TURN_STEERED)),
            (
                Some("18e5085a-1876-503d-a1b3-c44fe6f3c73f"),
                Some(TURN_INTERRUPTED)
            ),
            (
                Some("09ff103d-a742-58ce-bce5-57e488066e12"),
                Some(TURN_RESUMED)
            ),
        ]
    );
    // The developer message (row 2) names no turn itself and inherits the open
    // turn; session_meta comes before any turn starts.
    assert_eq!(transcript.rows()[2].turn_id.as_deref(), Some(TURN_FIRST));
    assert_eq!(transcript.rows()[0].turn_id, None);
}

#[test]
fn partial_last_line_is_held_back() {
    assert!(!PARTIAL_TAIL.ends_with(b"\n"));
    let transcript = parse(PARTIAL_TAIL).unwrap();
    assert_eq!(transcript.rows().len(), 13);
    assert_eq!(transcript.held_tail_bytes(), 40);
    assert_eq!(transcript.end().offset, PARTIAL_TAIL.len() as u64 - 40);

    // A last line that already parses as JSON is still unfinished until its
    // newline arrives.
    let measured = lines(MEASURED);
    let first_turn: Vec<u8> = measured[..13].concat();
    let next = measured[13];
    let mut unfinished = first_turn.clone();
    unfinished.extend_from_slice(&next[..next.len() - 1]);
    let held = parse(&unfinished).unwrap();
    assert_eq!(held.rows().len(), 13);
    assert_eq!(held.held_tail_bytes(), next.len() as u64 - 1);
    assert_eq!(held.turns().len(), 1);

    // Once the newline lands the row is read, exactly once, after the cursor.
    let mut finished = unfinished;
    finished.push(b'\n');
    let grown = parse(&finished).unwrap();
    let page = grown.since(&held.end()).unwrap();
    assert_eq!(page.rows.len(), 1);
    assert_eq!(page.rows[0].index, 13);
    assert_eq!(page.rows[0].kind, RowKind::Event(Event::TaskStarted));
    assert_eq!(page.next, grown.end());

    // A file whose only bytes are an unfinished first row has nothing to read.
    assert_eq!(
        parse(&measured[0][..10]).unwrap_err(),
        TranscriptError::Empty
    );
}

#[test]
fn unknown_event_row_is_skipped_with_a_typed_note() {
    let transcript = parse(UNKNOWN_EVENT).unwrap();
    assert_eq!(
        transcript.skipped(),
        &[SkippedRow {
            index: 12,
            offset: lines(UNKNOWN_EVENT)[..12].concat().len() as u64,
            row_type: "event_msg".into(),
            subtype: "synthetic_future_notice".into(),
        }]
    );
    assert_eq!(transcript.rows().len(), 13);
    // The skipped line still counts toward row indexes and cursors.
    assert_eq!(transcript.rows()[12].index, 13);
    assert_eq!(transcript.end().row, 14);
    let page = transcript.since(&transcript.start()).unwrap();
    assert_eq!(page.skipped.len(), 1);
}

#[test]
fn unknown_critical_row_is_refused_by_name() {
    let error = parse(UNKNOWN_CRITICAL).unwrap_err();
    assert_eq!(
        error,
        TranscriptError::UnsupportedCriticalRow {
            line: 13,
            row_type: "synthetic_future_history".into(),
        }
    );
    assert!(error.to_string().contains("synthetic_future_history"));

    // A rollback event changes model history, so it is critical too.
    let mut rolled_back: Vec<u8> = lines(MEASURED)[..13].concat();
    rolled_back.extend_from_slice(
        b"{\"timestamp\":\"t\",\"type\":\"event_msg\",\"payload\":{\"type\":\"thread_rolled_back\",\"num_turns\":1}}\n",
    );
    assert_eq!(
        parse(&rolled_back).unwrap_err(),
        TranscriptError::UnsupportedCriticalRow {
            line: 14,
            row_type: "event_msg:thread_rolled_back".into(),
        }
    );
}

#[test]
fn unsupported_version_and_layout_are_refused() {
    let newer = replace(
        MEASURED,
        "\"cli_version\":\"0.144.0\"",
        "\"cli_version\":\"0.145.0\"",
    );
    let error = parse(&newer).unwrap_err();
    assert_eq!(
        error,
        TranscriptError::UnsupportedVersion {
            found: "0.145.0".into()
        }
    );
    assert!(error.to_string().contains("0.145.0"));

    let mode = replace(
        MEASURED,
        "\"history_mode\":\"legacy\"",
        "\"history_mode\":\"paged\"",
    );
    assert_eq!(
        parse(&mode).unwrap_err(),
        TranscriptError::UnsupportedHistoryMode {
            found: "paged".into()
        }
    );

    let measured = lines(MEASURED);
    assert_eq!(
        parse(&measured[1..].concat()).unwrap_err(),
        TranscriptError::MissingSessionMeta {
            found: "event_msg".into()
        }
    );
    let repeated = [measured[0], measured[1], measured[0]].concat();
    assert_eq!(
        parse(&repeated).unwrap_err(),
        TranscriptError::RepeatedSessionMeta { line: 3 }
    );
    let garbled = [measured[0], b"{not json}\n".as_slice()].concat();
    assert!(matches!(
        parse(&garbled).unwrap_err(),
        TranscriptError::Malformed { line: 2, .. }
    ));
}

#[test]
fn compacted_history_exposes_the_cut() {
    let transcript = parse(MEASURED).unwrap();
    let cut = transcript.history_cut().unwrap();
    assert_eq!(
        cut,
        &Compaction {
            row: 44,
            offset: lines(MEASURED)[..44].concat().len() as u64,
            replacement_items: Some(6),
            window_number: Some(1),
            window_id: Some("01a14909-f087-7a82-ac02-eeafa47c8316".into()),
            previous_window_id: Some("01a14909-e7f5-7303-8d8b-b0f0940500b8".into()),
            first_window_id: Some("01a14909-e7f5-7303-8d8b-b0f0940500b8".into()),
        }
    );
    assert_eq!(transcript.compactions().count(), 1);
    assert_eq!(transcript.rows()[44].turn_id.as_deref(), Some(TURN_COMPACT));
    assert_eq!(
        transcript.rows()[46].kind,
        RowKind::Event(Event::ContextCompacted)
    );
    // Rows before the cut stay readable: an earlier delivery is still found.
    assert!(matches!(
        transcript.delivery(CLIENT_FIRST, "FIRST_SYNTHETIC_USER"),
        Delivery::Landed { row: 7, .. }
    ));
    let before = parse(&lines(MEASURED)[..44].concat()).unwrap();
    assert_eq!(before.history_cut(), None);
}

#[test]
fn cursor_survives_appends() {
    let measured = lines(MEASURED);
    let (home, path) = codex_home(&measured[..13].concat());
    assert_eq!(locate(home.path(), THREAD).unwrap(), path);
    let first = Transcript::open(&path).unwrap();
    let cursor = first.end();
    assert_eq!(cursor.row, 13);

    let mut file = fs::OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(&measured[13..].concat()).unwrap();
    drop(file);

    let grown = Transcript::open(&path).unwrap();
    let page = grown.since(&cursor).unwrap();
    assert_eq!(page.rows.len(), 35);
    assert_eq!(page.rows[0].index, 13);
    assert_eq!(page.next, grown.end());
    assert!(grown.since(&grown.end()).unwrap().rows.is_empty());
    // Cursors are plain data, so a stored one restores the same position.
    let stored = serde_json::to_string(&cursor).unwrap();
    let restored: Cursor = serde_json::from_str(&stored).unwrap();
    assert_eq!(grown.since(&restored).unwrap().rows.len(), 35);
}

#[test]
fn rewritten_file_under_cursor_is_refused() {
    let (_home, path) = codex_home(MEASURED);
    let cursor = Transcript::open(&path).unwrap().end();

    // Rewritten in place: same inode, same length, one earlier byte changed.
    let edited = replace(MEASURED, "\"message\":\"first\"", "\"message\":\"FIRST\"");
    fs::write(&path, &edited).unwrap();
    let rewritten = Transcript::open(&path).unwrap();
    assert_eq!(rewritten.file(), cursor.file);
    assert_eq!(
        rewritten.since(&cursor).unwrap_err(),
        TranscriptError::CursorRewritten {
            offset: cursor.offset
        }
    );

    // Same bytes up to the cursor but split into different rows.
    let mut regrouped = cursor;
    regrouped.row -= 1;
    fs::write(&path, MEASURED).unwrap();
    assert_eq!(
        Transcript::open(&path)
            .unwrap()
            .since(&regrouped)
            .unwrap_err(),
        TranscriptError::CursorRewritten {
            offset: cursor.offset
        }
    );

    // Truncated below the cursor.
    fs::write(&path, lines(MEASURED)[..20].concat()).unwrap();
    assert!(matches!(
        Transcript::open(&path).unwrap().since(&cursor).unwrap_err(),
        TranscriptError::CursorTruncated { .. }
    ));

    // Replaced by a different file renamed over the path.
    let other = path.with_extension("tmp");
    fs::write(&other, MEASURED).unwrap();
    fs::rename(&other, &path).unwrap();
    assert_eq!(
        Transcript::open(&path).unwrap().since(&cursor).unwrap_err(),
        TranscriptError::CursorFileReplaced
    );
}

#[test]
fn exact_delivery_match_lands() {
    let transcript = parse(MEASURED).unwrap();
    assert_eq!(
        transcript.delivery(CLIENT_FIRST, "FIRST_SYNTHETIC_USER"),
        Delivery::Landed {
            row: 7,
            offset: lines(MEASURED)[..7].concat().len() as u64,
            turn_id: Some(TURN_FIRST.into()),
        }
    );
    assert!(matches!(
        transcript.delivery(CLIENT_STEER, "STEER_SYNTHETIC_USER"),
        Delivery::Landed { row: 21, turn_id: Some(turn), .. } if turn == TURN_STEERED
    ));
    assert_eq!(
        transcript.delivery(
            "00000000-0000-5000-8000-000000000000",
            "FIRST_SYNTHETIC_USER"
        ),
        Delivery::Absent
    );
}

#[test]
fn delivery_text_must_match_byte_for_byte() {
    let transcript = parse(MEASURED).unwrap();
    for near in [
        "FIRST_SYNTHETIC_USER\n",
        " FIRST_SYNTHETIC_USER",
        "FIRST_SYNTHETIC_USER ",
        "first_synthetic_user",
        "FIRST_SYNTHETIC",
    ] {
        assert_eq!(
            transcript.delivery(CLIENT_FIRST, near),
            Delivery::TextMismatch { row: 7 },
            "{near:?} must not count as the delivered text"
        );
    }
}

#[test]
fn duplicate_client_id_is_a_conflict() {
    let transcript = parse(DUPLICATE).unwrap();
    assert_eq!(
        transcript.delivery(CLIENT_FIRST, "FIRST_SYNTHETIC_USER"),
        Delivery::Conflict { rows: vec![7, 17] }
    );
    assert!(matches!(
        transcript.delivery(CLIENT_STEER, "STEER_SYNTHETIC_USER"),
        Delivery::Landed { row: 22, .. }
    ));
}

#[test]
fn rollout_file_names_carry_the_thread_id() {
    assert_eq!(rollout_thread_id(ROLLOUT_NAME), Some(THREAD));
    for bad in [
        "rollout-2026-10-17T10-45-48-not-a-thread.jsonl",
        "rollout-2026-10-17 10:45:48-01a14909-e7f5-7303-8d8b-b0e137add703.jsonl",
        "session-2026-10-17T10-45-48-01a14909-e7f5-7303-8d8b-b0e137add703.jsonl",
        "rollout-2026-10-17T10-45-48-01a14909-e7f5-7303-8d8b-b0e137add703.json",
    ] {
        assert_eq!(rollout_thread_id(bad), None, "{bad}");
    }

    let (home, path) = codex_home(MEASURED);
    assert_eq!(
        locate(home.path(), "01a14909-0000-7000-8000-000000000000").unwrap_err(),
        TranscriptError::NotFound {
            thread_id: "01a14909-0000-7000-8000-000000000000".into()
        }
    );
    assert!(matches!(
        locate(home.path(), "../escape").unwrap_err(),
        TranscriptError::InvalidThreadId { .. }
    ));

    // A second file claiming the same thread is ambiguous, not a pick.
    let other_day = home.path().join("sessions/2026/10/18");
    fs::create_dir_all(&other_day).unwrap();
    fs::write(
        other_day.join("rollout-2026-10-18T09-00-00-01a14909-e7f5-7303-8d8b-b0e137add703.jsonl"),
        MEASURED,
    )
    .unwrap();
    assert!(matches!(
        locate(home.path(), THREAD).unwrap_err(),
        TranscriptError::Ambiguous { paths, .. } if paths.len() == 2
    ));

    // A rollout whose name and session_meta disagree is refused.
    let wrong = path
        .parent()
        .unwrap()
        .join("rollout-2026-10-17T10-45-48-01a14909-0000-7000-8000-000000000000.jsonl");
    fs::copy(&path, &wrong).unwrap();
    assert!(matches!(
        Transcript::open(&wrong).unwrap_err(),
        TranscriptError::ThreadIdMismatch { .. }
    ));
}

#[cfg(unix)]
#[test]
fn locate_does_not_follow_symlinks() {
    let (home, path) = codex_home(MEASURED);
    let outside = tempfile::tempdir().unwrap();
    let day = outside.path().join("17");
    fs::create_dir_all(&day).unwrap();
    fs::rename(&path, day.join(ROLLOUT_NAME)).unwrap();
    fs::remove_dir(path.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(&day, path.parent().unwrap()).unwrap();
    assert!(matches!(
        locate(home.path(), THREAD).unwrap_err(),
        TranscriptError::NotFound { .. }
    ));
}
