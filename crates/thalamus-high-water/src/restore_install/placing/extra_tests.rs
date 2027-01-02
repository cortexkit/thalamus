use super::*;

const ITEM: &str = "native/chat/journal";

fn write(path: &Path, bytes: &[u8]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, bytes).unwrap();
}

fn undo_plan(dir: &Path, source: &Path, path: &str) -> Result<Plan, Refusal> {
    let earlier = Plan::new(dir, &[STORE_FILE], source, None);
    let mut undo = Plan::new(dir, &[STORE_FILE], source, Some("old".into()));
    undo.add_undo_files(
        dir,
        source,
        &earlier,
        UndoSelection {
            paths: vec![path.into()],
            stayed: Vec::new(),
        },
    )?;
    Ok(undo)
}

fn invalid(path: &str) {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    assert!(undo_plan(dir, dir, path).is_err(), "{path:?}");
}

#[test]
fn extra_path_refuses_absolute_name() {
    let root = tempfile::tempdir().unwrap();
    let entry = root.path().join("absolute");
    write(&entry, b"would move");
    invalid(entry.to_str().unwrap());
}

#[test]
fn extra_path_refuses_parent_component() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    write(&dir.join("native/chat"), b"would move");
    assert!(undo_plan(dir, dir, "native/../native/chat").is_err());
}

#[test]
fn extra_path_refuses_own_name() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    write(&dir.join(STORE_FILE), b"would move");
    assert!(undo_plan(dir, dir, STORE_FILE).is_err());
}

#[test]
fn extra_path_refuses_child_of_own_name() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    write(&dir.join(CLOSED_HISTORY).join("chat"), b"would move");
    assert!(undo_plan(dir, dir, "closed-history/chat").is_err());
}

#[cfg(unix)]
#[test]
fn extra_path_refuses_link_at_leaf_or_in_parent() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    write(&dir.join("native/chat"), b"would move");
    std::os::unix::fs::symlink(dir.join("native"), dir.join("link")).unwrap();
    for path in ["link", "link/chat"] {
        assert!(undo_plan(dir, dir, path).is_err(), "{path:?}");
    }
}

#[test]
fn placement_refuses_unknown_names_in_each_list_without_recovering() {
    for key in ["names", "moved", "placed"] {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path();
        let undo = dir.join(UNDO_DIR).join("first");
        let mut raw = serde_json::json!({"format": "restore-undo/v1",
            "names": [STORE_FILE], "moved": [STORE_FILE], "placed": [STORE_FILE]});
        raw[key]
            .as_array_mut()
            .unwrap()
            .push("not-a-placed-name".into());
        write(&undo.join(PLACING_FILE), &serde_json::to_vec(&raw).unwrap());
        write(&undo.join(STORE_FILE), b"previous");
        write(&undo.join(INCOMING_DIR).join(STORE_FILE), b"staged");
        assert!(
            matches!(
                recover("mock", dir, None),
                Err(Refusal::InterruptedInstall(_))
            ),
            "{key}"
        );
        assert!(!dir.join(STORE_FILE).exists(), "{key}");
        assert!(undo.join(PLACING_FILE).exists(), "{key}");
        assert_eq!(fs::read(undo.join(STORE_FILE)).unwrap(), b"previous");
    }
}

#[test]
fn legacy_placement_without_extra_paths_still_recovers() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let undo = dir.join(UNDO_DIR).join("first");
    write(&undo.join(PLACING_FILE), br#"{"format":"restore-undo/v1","names":["store.db"],"moved":["store.db"],"placed":["store.db"]}"#);
    write(&undo.join(STORE_FILE), b"previous");
    write(&undo.join(INCOMING_DIR).join(STORE_FILE), b"staged");
    assert!(recover("mock", dir, None).unwrap().is_empty());
    assert_eq!(fs::read(dir.join(STORE_FILE)).unwrap(), b"previous");
    assert!(!undo.exists());
}

#[test]
fn nested_paths_recover_after_each_rename_in_both_directions() {
    for restoring in [false, true] {
        for at in 1..=3 {
            let root = tempfile::tempdir().unwrap();
            let dir = root.path();
            let old = dir.join(UNDO_DIR).join("old");
            let new = old.with_file_name("new");
            write(&old.join(STORE_FILE), b"before");
            write(&dir.join(STORE_FILE), b"restored");
            write(&dir.join(ITEM), b"fetched");
            fs::create_dir(&new).unwrap();
            let undo = undo_plan(dir, &old, ITEM).unwrap();
            let (place_in, moving, prior_bytes, later_bytes) = if restoring {
                place(dir, &new, &undo, Fault::None).unwrap();
                let back = new.with_file_name("back");
                fs::create_dir(&back).unwrap();
                fs::remove_dir_all(dir.join("native")).unwrap();
                let mut redo = Plan::new(dir, &[STORE_FILE], &new, Some("new".into()));
                redo.add_undo_files(dir, &new, &undo, UndoSelection::default())
                    .unwrap();
                (back, redo, b"before".as_slice(), b"restored".as_slice())
            } else {
                (
                    new.clone(),
                    undo,
                    b"restored".as_slice(),
                    b"before".as_slice(),
                )
            };
            assert!(matches!(
                place(dir, &place_in, &moving, Fault::CrashAfterRename(at)),
                Err(Refusal::PlaceFailed {
                    rolled_back: false,
                    ..
                })
            ));
            let complete = at == 3;
            assert_eq!(
                recover("mock", dir, None).unwrap().len(),
                usize::from(complete)
            );
            assert_eq!(
                fs::read(dir.join(STORE_FILE)).unwrap(),
                if complete { later_bytes } else { prior_bytes }
            );
            let path = if complete == restoring {
                dir.join(ITEM)
            } else {
                new.join(ITEM)
            };
            assert_eq!(
                fs::read(&path).unwrap(),
                b"fetched",
                "restoring={restoring}, rename {at}, {}",
                path.display()
            );
        }
    }
}

/// The chat was fetched again meanwhile: the copy in the undo folder must not go over it, and the
/// refusal comes before anything moves.
#[test]
fn a_path_that_is_there_again_is_refused_before_anything_moves() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let old = dir.join(UNDO_DIR).join("old");
    let new = old.with_file_name("new");
    write(&old.join(STORE_FILE), b"before");
    write(&dir.join(STORE_FILE), b"restored");
    write(&dir.join(ITEM), b"fetched");
    fs::create_dir(&new).unwrap();
    let undo = undo_plan(dir, &old, ITEM).unwrap();
    place(dir, &new, &undo, Fault::None).unwrap();

    write(&dir.join(ITEM), b"fetched again");
    let mut redo = Plan::new(dir, &[STORE_FILE], &new, Some("new".into()));
    let refused = redo.add_undo_files(dir, &new, &undo, UndoSelection::default());
    let Err(Refusal::InterruptedInstall(why)) = refused else {
        panic!("{refused:?}");
    };
    assert!(why.contains("already exists"), "{why}");
    assert_eq!(fs::read(dir.join(ITEM)).unwrap(), b"fetched again");
    assert_eq!(fs::read(new.join(ITEM)).unwrap(), b"fetched");
}

#[test]
fn a_prepare_error_moves_nothing_and_a_repair_error_keeps_the_first_reason() {
    fn fail(dir: &Path, phase: UndoPhase<'_>) -> Result<(), Refusal> {
        match phase {
            UndoPhase::Prepare(names) => {
                assert_eq!(names, [ITEM]);
                assert_eq!(fs::read(dir.join(ITEM)).unwrap(), b"fetched");
                assert!(
                    !interrupted(dir).is_empty(),
                    "the plan was not written first"
                );
                Err(Refusal::Io("could not prepare metadata".into()))
            }
            UndoPhase::RolledBack => Err(Refusal::Io("could not repair metadata".into())),
            UndoPhase::Select(..) => unreachable!(),
        }
    }
    let data = tempfile::tempdir().unwrap();
    let dir = data.path();
    let old = dir.join(UNDO_DIR).join("old");
    let undo = old.with_file_name("new");
    write(&old.join(STORE_FILE), b"before");
    write(&dir.join(STORE_FILE), b"restored");
    write(&dir.join(ITEM), b"fetched");
    fs::create_dir(&undo).unwrap();
    let plan = undo_plan(dir, &old, ITEM).unwrap();
    match place_undo(dir, &undo, &plan, Fault::None, Some(fail)).unwrap_err() {
        Refusal::PlaceFailed {
            detail,
            rolled_back: true,
        } => {
            assert!(
                detail.contains("could not prepare metadata")
                    && detail.contains("could not repair metadata"),
                "{detail}"
            );
        }
        why => panic!("the prepare failure was not reported: {why}"),
    }
    assert_eq!(fs::read(dir.join(STORE_FILE)).unwrap(), b"restored");
    assert_eq!(fs::read(dir.join(ITEM)).unwrap(), b"fetched");
    assert!(!undo.join(PLACING_FILE).exists());
}
