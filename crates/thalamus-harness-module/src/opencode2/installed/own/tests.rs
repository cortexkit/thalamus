use super::*;

fn script(path: &Path, version: &str, text: &str) {
    let script = format!("#!/bin/sh\n# {text}\necho 'opencode v{version}'\n");
    let _ = fs::remove_file(path);
    thalamus_harness::test_support::write_executable(path, script.as_bytes()).unwrap();
}

#[tokio::test]
async fn a_copy_is_made_once_and_again_when_it_was_damaged() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let program = root.join("opencode");
    script(&program, "2.6.7", "one");
    let own = Own::new(root.clone());
    let (first, pin) = own.take(&program, "2.6.7").await.unwrap();
    let copy = first.program(&root);
    assert_eq!(fs::read(&copy).unwrap(), fs::read(&program).unwrap());
    let made = fs::metadata(&copy).unwrap().modified().unwrap();
    let (again, _) = own.take(&program, "2.6.7").await.unwrap();
    assert_eq!((&again, own.is_taken(&program)), (&first, true));
    assert_eq!(fs::metadata(&copy).unwrap().modified().unwrap(), made);
    drop(pin);

    // Same size, other content.
    let damaged = fs::read_to_string(&copy).unwrap().replace("one", "two");
    fs::write(&copy, damaged).unwrap();
    assert!(own.hold(&first).await.is_err());
    own.take(&program, "2.6.7").await.unwrap();
    assert_eq!(fs::read(&copy).unwrap(), fs::read(&program).unwrap());
}

#[tokio::test]
async fn a_program_that_is_not_what_the_search_found_is_not_taken() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let program = root.join("opencode");
    script(&program, "2.6.6", "replaced since");
    let own = Own::new(root.clone());
    let why = own.take(&program, "2.6.7").await.err().unwrap();
    assert!(why.contains("changed while it was copied"), "{why}");
    assert!(taken(&root).is_none());
    let left = fs::read_dir(home(&root)).unwrap().count();
    assert_eq!(left, 0, "a refused copy stayed");
}

/// A record that can't be read could name the copy that is in use.
#[tokio::test]
async fn an_unreadable_record_deletes_no_copy() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let program = root.join("opencode");
    script(&program, "2.6.7", "one");
    let own = Own::new(root.clone());
    let (copied, pin) = own.take(&program, "2.6.7").await.unwrap();
    drop(pin);
    let record = home(&root).join(STATE_FILE);
    let whole = fs::read(&record).unwrap();
    for damaged in [&whole[..whole.len() / 2], b"not a record".as_slice()] {
        fs::write(&record, damaged).unwrap();
        own.all_held();
        assert!(copied.program(&root).exists());
        assert_eq!(
            fs::read(&record).unwrap(),
            damaged,
            "the sweep wrote nothing"
        );
    }
    fs::remove_file(&record).unwrap();
    own.sweep();
    assert!(!copied.program(&root).exists(), "nothing names it any more");
}
