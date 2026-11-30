use super::*;
use serde_json::json;

fn text(rows: &[Value]) -> String {
    rows.iter().map(|row| format!("{row}\n")).collect()
}

fn row(id: &str) -> Value {
    json!({"id": id, "type": "user", "time": {"created": 1}, "text": id})
}

#[test]
fn a_rows_file_is_checked_copied_owner_only_and_never_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let from = dir.path().join("rows.jsonl");
    std::fs::write(&from, text(&[row("m1"), row("m2"), row("m3")])).unwrap();
    let data = dir.path().join("data");
    let folder = folder(&data);
    let (path, checked) = install(&folder, "ses_moved", &from).unwrap();
    assert_eq!(path, folder.join("ses_moved.jsonl"));
    assert_eq!(
        checked,
        Checked {
            lines: 3,
            first: "m1".into(),
            last: "m3".into()
        }
    );
    assert_eq!(
        std::fs::read_to_string(&path).unwrap(),
        std::fs::read_to_string(&from).unwrap()
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&path), 0o600);
        assert_eq!(mode(&folder.join(".install.lock")), 0o600);
        assert_eq!(mode(&folder), 0o700);
    }
    assert_eq!(waiting(&folder, "ses_moved").unwrap(), Some(path.clone()));
    // A file already waiting is never replaced, and nothing is left staged.
    std::fs::write(&from, text(&[row("x1")])).unwrap();
    assert!(install(&folder, "ses_moved", &from)
        .unwrap_err()
        .contains("already wait"));
    assert_eq!(
        std::fs::read_to_string(&path).unwrap().lines().count(),
        3,
        "the waiting file is unchanged"
    );
    // Once taken, the file is renamed, and a second taken file gets a number.
    let taken = mark_taken(&folder, "ses_moved").unwrap();
    assert_eq!(taken, folder.join("ses_moved.jsonl.taken"));
    assert_eq!(waiting(&folder, "ses_moved").unwrap(), None);
    assert!(install(&folder, "ses_moved", &from)
        .unwrap_err()
        .contains("already taken"));
    std::fs::write(folder.join("ses_other.jsonl"), "x").unwrap();
    std::fs::write(folder.join("ses_other.jsonl.taken"), "y").unwrap();
    assert_eq!(
        mark_taken(&folder, "ses_other").unwrap(),
        folder.join("ses_other.jsonl.taken.1")
    );
    assert_eq!(
        std::fs::read_to_string(folder.join("ses_other.jsonl.taken")).unwrap(),
        "y",
        "an earlier taken file is never replaced"
    );
    let names: Vec<String> = std::fs::read_dir(&folder)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        names
            .iter()
            .all(|name| !name.starts_with('.') || name == ".install.lock"),
        "nothing left staged: {names:?}"
    );
}

#[test]
fn a_concurrent_install_is_refused_after_the_first_file_is_taken() {
    let dir = tempfile::tempdir().unwrap();
    let folder = folder(dir.path());
    let session = "ses_moved";
    let first = dir.path().join("first.jsonl");
    let second = dir.path().join("second.jsonl");
    let first_rows = text(&[row("first")]);
    std::fs::write(&first, &first_rows).unwrap();
    std::fs::write(&second, text(&[row("second")])).unwrap();

    let result = install_with(&folder, session, &second, || {
        install(&folder, session, &first).unwrap();
        mark_taken(&folder, session).unwrap();
    });
    assert_eq!(
        result.unwrap_err(),
        "moved rows of ses_moved were already taken in"
    );
    assert_eq!(waiting(&folder, session).unwrap(), None);
    assert_eq!(
        std::fs::read_to_string(taken_file(&folder, session).unwrap()).unwrap(),
        first_rows
    );
    assert_eq!(std::fs::read_dir(&folder).unwrap().count(), 2);
}

#[test]
fn a_rows_file_that_isnt_one_message_with_an_id_per_line_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let folder = folder(dir.path());
    let refused = |name: &str, body: String| {
        let from = dir.path().join(name);
        std::fs::write(&from, body).unwrap();
        let error = install(&folder, name, &from).unwrap_err();
        assert!(
            waiting(&folder, name).unwrap().is_none(),
            "{name}: nothing placed"
        );
        error
    };
    assert!(refused("empty", String::new()).contains("no message"));
    assert!(refused("twice", text(&[row("m1"), row("m2"), row("m1")])).contains("twice"));
    assert!(refused("no_id", text(&[row("m1"), json!({"type": "user"})])).contains("line 2"));
    assert!(refused("not_json", format!("{}\nnot json\n", row("m1"))).contains("line 2"));
    assert!(refused("blank", format!("{}\n\n{}\n", row("m1"), row("m2"))).contains("line 2"));
    assert!(refused("array", "[1]\n".into()).contains("line 1"));
    assert!(refused("number_id", "{\"id\": 3}\n".into()).contains("line 1"));
    let from = dir.path().join("rows.jsonl");
    std::fs::write(&from, text(&[row("m1")])).unwrap();
    assert!(install(&folder, "../escape", &from).is_err());
    assert!(install(&folder, "ses_gone", &dir.path().join("missing.jsonl")).is_err());
    let leftovers: Vec<_> = std::fs::read_dir(&folder).unwrap().collect();
    assert!(leftovers.is_empty(), "{leftovers:?}");
}

#[test]
fn moved_rows_rejects_overlong_ids_before_publication_and_at_intake() {
    let dir = tempfile::tempdir().unwrap();
    let from = dir.path().join("rows.jsonl");
    let folder = folder(dir.path());
    std::fs::write(&from, text(&[row(&"x".repeat(1025))])).unwrap();
    assert!(install(&folder, "overlong", &from).is_err());
    assert!(waiting(&folder, "overlong").unwrap().is_none());
    assert!(survey(&from, None, &HashSet::new()).is_err());
}

#[test]
fn a_survey_finds_the_stored_line_and_the_digests_asked_for() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rows.jsonl");
    let rows: Vec<Value> = (0..10).map(|n| row(&format!("m{n}"))).collect();
    std::fs::write(&path, text(&rows)).unwrap();
    let wanted: HashSet<String> = ["m7".to_owned(), "absent".to_owned()].into();
    let survey = survey(&path, Some("m4"), &wanted).unwrap();
    assert_eq!(survey.lines, 10);
    assert_eq!(survey.held_at, Some(4));
    assert_eq!(
        survey.found,
        BTreeMap::from([(
            "m7".to_owned(),
            (7, crate::runner::store::transcript::digest(&rows[7]))
        )])
    );
    let at = sample(10, 3).into_iter().collect();
    let found = lines_at(&path, &at).unwrap();
    let ids: Vec<(usize, &str)> = found.iter().map(|(i, id, _)| (*i, id.as_str())).collect();
    assert_eq!(ids, [(0, "m0"), (5, "m5"), (9, "m9")]);
    assert_eq!(
        found[1].2,
        crate::runner::store::transcript::digest(&rows[5])
    );
}

#[test]
fn a_sample_spreads_evenly_with_the_first_and_last_lines() {
    assert_eq!(sample(0, 32), Vec::<usize>::new());
    assert_eq!(sample(5, 32), [0, 1, 2, 3, 4]);
    assert_eq!(sample(1, 32), [0]);
    let spread = sample(123_000, 32);
    assert_eq!(spread.len(), 32);
    assert_eq!((spread[0], spread[31]), (0, 122_999));
    let steps: Vec<usize> = spread.windows(2).map(|pair| pair[1] - pair[0]).collect();
    assert!(
        steps.iter().all(|step| (3967..=3968).contains(step)),
        "{steps:?}"
    );
    let spread = sample(33, 32);
    assert_eq!(spread.len(), 32);
    assert!(spread.windows(2).all(|pair| pair[0] < pair[1]));
}

#[test]
fn arguments_are_checked_before_anything_is_read() {
    let parse = |args: &[&str]| parse(args.iter().map(OsString::from).collect());
    assert_eq!(
        parse(&["--data", "d", "--session", "ses_1", "--from", "r.jsonl"]).unwrap(),
        Args {
            data: "d".into(),
            session: "ses_1".into(),
            from: "r.jsonl".into(),
        }
    );
    assert!(parse(&["--data", "d", "--session", "ses_1"]).is_err());
    assert!(parse(&[
        "--data",
        "d",
        "--data",
        "e",
        "--session",
        "s",
        "--from",
        "f"
    ])
    .is_err());
    assert!(parse(&["--data", "d", "--session", "s", "--from", "f", "--bad"]).is_err());
    assert!(parse(&["--bad", "--data", "d", "--session", "s", "--from", "f"]).is_err());
    assert!(parse(&["--data", "", "--session", "s", "--from", "f"]).is_err());
}

/// The command is reached from the module's command line, and an unknown flag is refused
/// before anything is read or written.
#[test]
fn the_command_is_registered_and_refuses_unknown_flags_before_writing() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let from = dir.path().join("rows.jsonl");
    std::fs::write(&from, text(&[row("m1")])).unwrap();
    let args = |extra: &[&str]| -> Vec<OsString> {
        let mut args: Vec<OsString> = [SUBCOMMAND, "--data"].map(OsString::from).to_vec();
        args.push(data.clone().into());
        args.extend(["--session", "ses_1", "--from"].map(OsString::from));
        args.push(from.clone().into());
        args.extend(extra.iter().map(OsString::from));
        args
    };
    let crate::cli::Command::InstallMovedRows(rest) = crate::cli::parse(args(&["--bad"])).unwrap()
    else {
        panic!("not registered");
    };
    assert_eq!(run(rest), 2);
    assert!(!data.exists(), "nothing written for a refused command line");
    let crate::cli::Command::InstallMovedRows(rest) = crate::cli::parse(args(&[])).unwrap() else {
        panic!("not registered");
    };
    assert_eq!(run(rest), 0);
    assert!(folder(&data).join("ses_1.jsonl").is_file());
}
