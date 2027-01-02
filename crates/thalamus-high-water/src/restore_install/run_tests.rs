//! `restore --run`: a step of a restore that the service runs, and the caller's undo folder
//! over several tries.

use super::*;
use crate::restore_install::command::{self, Entries};
use crate::restore_install::here_store;
use cortexkit_restore::folder::{restore_json_sha256, Computer, FolderEntry, Handoff};
use serde_json::{json, Value};
use std::cell::RefCell;

const RUN: &str = "rr_1";
const ENTRIES: Entries<'static> = Entries {
    store: "demo/store",
    removals: "demo/removals",
    closed_history: "demo/closed-history",
    payer: "demo/payer",
    formats: |_| Some(1),
};

/// What `backup` holds, as the backup service hands it over.
fn hand_over(restored: &Restored, undo: &Path) -> PathBuf {
    let folder = restored.store.with_file_name("handoff");
    let place = |name: &str| folder.join(name);
    let mut entries = Vec::new();
    for (id, to, from) in [
        (ENTRIES.store, "store.db", Some(&restored.store)),
        (
            ENTRIES.payer,
            "payer/payer.db",
            restored.backup.payer.as_ref(),
        ),
    ] {
        let name = id.replace('/', "_");
        std::fs::create_dir_all(place(&name)).unwrap();
        std::fs::copy(from.unwrap(), place(&name).join("copy.sqlite")).unwrap();
        let mut entry = FolderEntry::new(id, name);
        entry.to = Some(to.into());
        entry.to_is = Some("file".into());
        entries.push(entry);
    }
    for (id, from) in [
        (ENTRIES.removals, &restored.backup.removals),
        (ENTRIES.closed_history, &restored.backup.closed_history),
    ] {
        let name = id.replace('/', "_");
        std::fs::rename(from.as_ref().unwrap(), place(&name)).unwrap();
        entries.push(FolderEntry::new(id, name));
    }
    let from = Computer {
        machine_id: Some("lost".into()),
        ..Computer::default()
    };
    Handoff::new(MODULE, entries)
        .with_restore_run(RUN)
        .with_computer(from)
        .with_undo(undo.to_str().unwrap())
        .write(&folder)
        .unwrap();
    folder
}

fn digest(plan: &Value) -> String {
    let plan: cortexkit_restore::plan::Plan = serde_json::from_value(plan.clone()).unwrap();
    plan.canonical_digest().unwrap()
}

/// The service's answer while `phase` of this module is open.
fn answer(phase: &str, data: &Path, folder: Option<&Path>, undo: Option<&Path>) -> Value {
    let plan = json!({
        "backup": {"account_id": "acct", "commit_hash": "c".repeat(64), "device": "lost",
            "made_at_ms": 1_u64, "manifest_id": "man"},
        "here": {"machine_id": "here"},
        "joined": false,
        "left_out": [],
        "lost": {"account_device": "d".repeat(64), "machine_id": "lost", "name": "Study"},
        "modules": [{"after": [], "bytes": 1, "comes_back": [], "entries": [ENTRIES.store],
            "how": "command", "lost_here": [], "module": MODULE, "replaces": "folder",
            "version": "0.1.2"}],
        "schema": "cortexkit.restore-plan/v1",
        "secrets": {},
        "space": [],
        "this_computer": false,
    });
    let mut step = json!({
        "module": MODULE,
        "phase": phase,
        "storage": descriptor(data, MODULE, MODULE),
    });
    if let Some(folder) = folder {
        step["folder"] = json!(folder);
        step["document_sha256"] = json!(restore_json_sha256(folder).unwrap());
    }
    if let Some(undo) = undo {
        step["undo"] = json!(undo);
    }
    json!({"op": "restore.run", "run": RUN, "state": "running", "confirmed_at_ms": 1,
        "plan_sha256": digest(&plan), "plan": plan, "step": step})
}

/// Run the command with `reply` as the service's answer, however often it is asked.
fn call(default_dir: &Path, reply: Result<Value, String>, args: &[&std::ffi::OsStr]) -> i32 {
    call_with(default_dir, &[reply], args).0
}

/// The service gives `replies` one after the other and then repeats the last. Answers the exit
/// code and how often it was asked.
fn call_with(
    default_dir: &Path,
    replies: &[Result<Value, String>],
    args: &[&std::ffi::OsStr],
) -> (i32, usize) {
    let asked = RefCell::new(0);
    let ask = |run: &str| {
        assert_eq!(run, RUN);
        *asked.borrow_mut() += 1;
        replies[(*asked.borrow() - 1).min(replies.len() - 1)].clone()
    };
    let module = Module {
        ask_run: Some(&ask),
        confirm: None,
        undo_files: None,
        ..whole_module(default_dir)
    };
    let mut args: Vec<OsString> = args.iter().map(OsString::from).collect();
    args.extend(["--run", RUN, "--json"].map(OsString::from));
    let code = command::run(&module, &ENTRIES, "usage", args, |_| {
        Ok(Some(b"{}".to_vec()))
    });
    let asked = *asked.borrow();
    (code, asked)
}

struct Rig {
    root: tempfile::TempDir,
    data: PathBuf,
    folder: PathBuf,
    undo: PathBuf,
}

fn rig() -> Rig {
    let root = tempfile::tempdir().unwrap();
    let old = computer(root.path(), "old", &["a"]);
    let data = computer(root.path(), "new", &["x"]);
    let undo = root.path().join("undo");
    std::fs::create_dir(&undo).unwrap();
    let folder = hand_over(&back_up(&old), &undo);
    Rig {
        root,
        data,
        folder,
        undo,
    }
}

#[test]
fn a_run_takes_the_data_over_where_the_service_says_and_puts_it_back() {
    let rig = rig();
    let usual = rig.root.path().join("usual");
    std::fs::create_dir(&usual).unwrap();
    let before = exchanged(&rig.data);
    let (folder, undo) = (rig.folder.as_path(), rig.undo.as_path());

    let here = answer("here", &rig.data, None, None);
    assert_eq!(call(&usual, Ok(here), &["--here".as_ref()]), 0);
    let check = answer("check", &rig.data, Some(folder), Some(undo));
    let args = [folder.as_os_str(), "--check".as_ref()];
    assert_eq!(call(&usual, Ok(check), &args), 0);
    assert_same(&exchanged(&rig.data), &before, "nothing changed so far");

    let place = answer("place", &rig.data, Some(folder), Some(undo));
    assert_eq!(call(&usual, Ok(place), &[folder.as_os_str()]), 0);
    assert_eq!(whose(&rig.data), owned(&["a", "x"], "old"));
    assert_eq!(whose(undo), owned(&["x"], "new"));

    let back = answer("undo", &rig.data, None, Some(undo));
    let args = ["--undo".as_ref(), undo.as_os_str()];
    assert_eq!(call(&usual, Ok(back), &args), 0);
    assert_same(&exchanged(&rig.data), &before, "the files from before");
    assert_eq!(whose(&undo.join("taken-back")), owned(&["a", "x"], "old"));
    assert!(!rig.data.join("restore-undo").exists());
    assert_eq!(std::fs::read_dir(&usual).unwrap().count(), 0);
}

#[test]
fn without_the_services_yes_nothing_is_touched() {
    let rig = rig();
    let (folder, undo) = (rig.folder.as_path(), rig.undo.as_path());
    let place = || answer("place", &rig.data, Some(folder), Some(undo));
    let with = |pointer: &str, value: Value| {
        let mut reply = place();
        *reply.pointer_mut(pointer).unwrap() = value;
        Ok(reply)
    };
    let before = snapshot(rig.root.path());
    for (what, reply) in [
        ("no connection", Err("connection refused".to_owned())),
        (
            "an older service",
            Ok(json!({"code": "unknown_control_op"})),
        ),
        ("a run that ended", with("/state", json!("stopped"))),
        ("another run", with("/run", json!("rr_2"))),
        ("another plan", with("/plan/joined", json!(true))),
        ("between two steps", with("/step", json!(null))),
        ("another module's step", with("/step/module", json!("aft"))),
        ("another phase", with("/step/phase", json!("check"))),
        ("another folder", with("/step/folder", json!(undo))),
        (
            "another document",
            with("/step/document_sha256", json!("e".repeat(64))),
        ),
        ("no undo folder", with("/step/undo", json!(null))),
        (
            "a store that isn't named",
            with("/step/storage/backend/path", json!("store.db")),
        ),
    ] {
        assert_eq!(call(&rig.data, reply, &[folder.as_os_str()]), 1, "{what}");
        assert_same(&snapshot(rig.root.path()), &before, what);
    }
    let back = answer("undo", &rig.data, None, Some(folder));
    let args = ["--undo".as_ref(), undo.as_os_str()];
    assert_eq!(call(&rig.data, Ok(back), &args), 1);
    assert_same(&snapshot(rig.root.path()), &before, "another undo folder");
}

/// The backup has to be from the computer that the person confirmed. A backup that doesn't
/// know its computer goes with a plan that names none, and this computer's own backup goes
/// with a plan that says so, whatever ids the two name.
#[test]
fn a_backup_from_another_computer_than_the_confirmed_one_is_refused() {
    let rig = rig();
    let document = rig.folder.join("restore.json");
    let edit = |change: &dyn Fn(&mut Value)| {
        let mut value = serde_json::from_slice(&std::fs::read(&document).unwrap()).unwrap();
        change(&mut value);
        std::fs::write(&document, serde_json::to_vec(&value).unwrap()).unwrap();
    };
    let (here, known, other) = (json!("here"), json!("lost"), json!("other"));
    let none = Value::Null;
    for (what, own_folder, from, own_plan, lost, allowed) in [
        ("the same computer", false, &known, false, &known, true),
        ("nobody knows it", false, &none, false, &none, true),
        ("another computer", false, &other, false, &known, false),
        ("only the backup knows", false, &known, false, &none, false),
        ("only the plan knows", false, &none, false, &known, false),
        ("its own backup", true, &here, true, &none, true),
        ("listed twice", true, &here, true, &known, true),
        ("only the backup says own", true, &here, false, &here, false),
        ("only the plan says own", false, &here, true, &here, false),
    ] {
        edit(&|value| {
            value["this_computer"] = json!(own_folder);
            value.as_object_mut().unwrap().remove("computer");
            if !from.is_null() {
                value["computer"] = json!({ "machine_id": from });
            }
        });
        let mut reply = answer("check", &rig.data, Some(&rig.folder), Some(&rig.undo));
        let plan = &mut reply["plan"];
        plan["this_computer"] = json!(own_plan);
        plan["lost"]["machine_id"] = lost.clone();
        if lost.is_null() {
            plan.as_object_mut().unwrap().remove("lost");
        }
        reply["plan_sha256"] = json!(digest(&reply["plan"]));
        let args = [rig.folder.as_os_str(), "--check".as_ref()];
        assert_eq!(call(&rig.data, Ok(reply), &args) == 0, allowed, "{what}");
    }
}

/// Copying can take minutes, in which the service may have ended the run or gone on.
#[test]
fn the_service_is_asked_once_more_before_the_first_file_moves() {
    let rig = rig();
    let (folder, undo) = (rig.folder.as_path(), rig.undo.as_path());
    let place = || answer("place", &rig.data, Some(folder), Some(undo));
    let mut stopped = place();
    stopped["state"] = json!("stopped");
    let mut elsewhere = place();
    elsewhere["step"]["undo"] = json!(rig.root.path().join("another"));
    let gone = || Err("connection refused".to_owned());
    let before = exchanged(rig.root.path());
    for second in [Ok(stopped), Ok(elsewhere), gone()] {
        let replies = [Ok(place()), second];
        let placed = call_with(&rig.data, &replies, &[folder.as_os_str()]);
        assert_eq!(placed, (1, 2));
        assert_same(&exchanged(rig.root.path()), &before, "not placed");
    }
    let check = answer("check", &rig.data, Some(folder), Some(undo));
    let args = [folder.as_os_str(), "--check".as_ref()];
    assert_eq!(call_with(&rig.data, &[Ok(check)], &args), (0, 1));

    let placed = call_with(&rig.data, &[Ok(place())], &[folder.as_os_str()]);
    assert_eq!(placed, (0, 2));
    let after = exchanged(rig.root.path());
    let back = answer("undo", &rig.data, None, Some(undo));
    let args = ["--undo".as_ref(), undo.as_os_str()];
    let replies = [Ok(back.clone()), gone()];
    assert_eq!(call_with(&rig.data, &replies, &args), (1, 2));
    assert_same(&exchanged(rig.root.path()), &after, "not undone");
    assert_eq!(call_with(&rig.data, &[Ok(back)], &args), (0, 2));
}

/// The service asks what is here before it stops the module, which goes on writing.
#[test]
fn a_store_is_read_beside_the_module_that_has_it_open() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("running");
    std::fs::create_dir(&data).unwrap();
    let (store, handle) = open_journaled(&data);
    allocate(&store, &handle, "x");
    let path = data.join("store.db");
    let log = std::fs::metadata(data.join("store.db-wal")).unwrap().len();
    assert!(log > 0, "the newest rows lie in the log alone");

    let sessions = |db: &rusqlite::Connection| -> i64 {
        db.query_row("SELECT count(*) FROM demo_counter", [], |row| row.get(0))
            .unwrap()
    };
    let here = here_store::open(&path).unwrap();
    assert_eq!(sessions(&here.db), 1);
    allocate(&store, &handle, "y");
    assert_eq!(sessions(&here.db), 2, "it isn't a copy");
    drop(here);

    // A stop without a clean close leaves the log behind, and nobody who may read it.
    let left = root.path().join("left");
    std::fs::create_dir(&left).unwrap();
    for end in ["", "-wal"] {
        let name = format!("store.db{end}");
        std::fs::copy(data.join(&name), left.join(&name)).unwrap();
    }
    let before = snapshot(&left);
    let here = here_store::open(&left.join("store.db")).unwrap();
    assert_eq!(sessions(&here.db), 2);
    drop(here);
    assert_same(&snapshot(&left), &before, "looking changes nothing");

    std::fs::remove_file(left.join("store.db-wal")).unwrap();
    std::fs::write(left.join("store.db"), b"damaged").unwrap();
    assert!(here_store::open(&left.join("store.db")).is_err());
}

/// Spending records may not be put aside unread, and the person hears it before they say yes.
#[test]
fn unreadable_billing_records_are_refused_before_anybody_confirms() {
    let rig = rig();
    std::fs::write(rig.data.join("payer/payer.db"), b"damaged").unwrap();
    let before = exchanged(rig.root.path());
    let here = answer("here", &rig.data, None, None);
    assert_eq!(call(&rig.data, Ok(here), &["--here".as_ref()]), 1);
    assert_same(&exchanged(rig.root.path()), &before, "--here only looks");
}

/// Nobody can say what an unreadable store holds, so the plan names it and the person says yes
/// to that.
#[test]
fn an_unreadable_store_is_put_aside_only_with_the_persons_yes() {
    let rig = rig();
    let (folder, undo) = (rig.folder.as_path(), rig.undo.as_path());
    let damaged = b"this store was damaged";
    std::fs::write(rig.data.join("store.db"), damaged).unwrap();
    std::fs::remove_file(rig.data.join("store.db-wal")).ok();
    let before = exchanged(rig.root.path());

    let here = answer("here", &rig.data, None, None);
    assert_eq!(call(&rig.data, Ok(here), &["--here".as_ref()]), 0);
    let place = answer("place", &rig.data, Some(folder), Some(undo));
    assert_eq!(call(&rig.data, Ok(place), &[folder.as_os_str()]), 1);
    assert_same(&exchanged(rig.root.path()), &before, "no yes");

    let mut place = answer("place", &rig.data, Some(folder), Some(undo));
    place["plan"]["modules"][0]["lost_here"] = json!([{"what": "unreadable"}]);
    place["plan_sha256"] = json!(digest(&place["plan"]));
    assert_eq!(call(&rig.data, Ok(place), &[folder.as_os_str()]), 0);
    assert_eq!(whose(&rig.data), owned(&["a"], "old"));
    assert_eq!(std::fs::read(undo.join("store.db")).unwrap(), damaged);
}

/// A power cut in the middle of the placement: the service has it undone and then placed once
/// more with the same two folders.
#[test]
fn a_placement_that_was_cut_off_and_undone_can_be_tried_again() {
    let mut cuts = 0;
    loop {
        cuts += 1;
        let root = tempfile::tempdir().unwrap();
        let old = computer(root.path(), "old", &["a"]);
        let mut restored = back_up(&old);
        let new = computer(root.path(), "new", &["x"]);
        let before = exchanged(&new);
        let undo = root.path().join("undo");
        std::fs::create_dir(&undo).unwrap();
        restored.backup.undo_dir = Some(undo.clone());

        let cut = take_over(&new, &restored, Fault::CrashAfterRename(cuts)).0;
        if cut.is_ok() {
            let db = rusqlite::Connection::open(new.join("payer/payer.db")).unwrap();
            db.execute(
                "INSERT INTO payer_record(row) VALUES ('billed after restore')",
                [],
            )
            .unwrap();
        }
        let back = restore_install::undo(
            &whole_module(&new),
            &new,
            &undo,
            &mut Seen::default(),
            Fault::None,
            &restore_install::progress::silent(),
        );
        back.unwrap();
        assert_same(&exchanged(&new), &before, &format!("undone, cut {cuts}"));

        take_over(&new, &restored, Fault::None).0.unwrap().unwrap();
        assert_eq!(whose(&new), owned(&["a", "x"], "old"), "{cuts}");
        if cut.is_ok() {
            assert!(
                carried(&new).contains(&(1, "old,billed after restore".into())),
                "the retry must keep the bills that were still pending after the first undo"
            );
        }
        go_back(&new, &undo, Fault::None).unwrap();
        assert_same(&exchanged(&new), &before, &format!("undone again {cuts}"));
        assert_eq!(whose(&undo.join("taken-back")), owned(&["a", "x"], "old"));
        if cut.is_ok() {
            // The first try was whole, so its undo took files back as well. They are kept.
            let mut first = owned(&["a", "x"], "old");
            first.2 = "old,billed after restore".into();
            assert_eq!(whose(&undo.join("taken-back-1")), first);
            break;
        }
    }
    assert!(cuts > 8, "only {cuts} cuts");
}

/// The files of a cut-off undo lie in the caller's folder and in the data folder. A start
/// must see that, and the same call finishes it.
#[test]
fn an_undo_that_was_cut_off_holds_the_start_and_is_finished_by_the_same_call() {
    let mut cuts = 0;
    loop {
        cuts += 1;
        let root = tempfile::tempdir().unwrap();
        let old = computer(root.path(), "old", &["a"]);
        let mut restored = back_up(&old);
        let new = computer(root.path(), "new", &["x"]);
        let before = exchanged(&new);
        let undo = root.path().join("undo");
        std::fs::create_dir(&undo).unwrap();
        restored.backup.undo_dir = Some(undo.clone());
        take_over(&new, &restored, Fault::None).0.unwrap().unwrap();

        if go_back(&new, &undo, Fault::CrashAfterRename(cuts)).is_ok() {
            break;
        }
        assert!(restore_install::is_interrupted(&new), "cut {cuts}");
        go_back(&new, &undo, Fault::None).unwrap();
        assert!(!restore_install::is_interrupted(&new), "cut {cuts}");
        assert_same(&exchanged(&new), &before, &format!("cut {cuts}"));
        assert_eq!(whose(&undo.join("taken-back")), owned(&["a", "x"], "old"));
        assert!(!new.join("restore-undo").exists());
    }
    assert!(cuts > 8, "only {cuts} cuts");
}

/// The caller's folder may hold only what an earlier try left there.
#[test]
fn an_undo_folder_with_other_files_is_refused() {
    let root = tempfile::tempdir().unwrap();
    let old = computer(root.path(), "old", &["a"]);
    let mut restored = back_up(&old);
    let new = computer(root.path(), "new", &["x"]);
    let undo = root.path().join("undo");
    std::fs::create_dir(&undo).unwrap();
    std::fs::write(undo.join("store.db"), b"x").unwrap();
    restored.backup.undo_dir = Some(undo);
    let (refusal, _) = assert_refused(&new, &restored);
    assert_eq!(refusal.code(), "backup-description-unreadable");
}
