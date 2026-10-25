//! Recovering a head whose local backup state was lost or restored from an
//! older copy, against the in-memory Engram door: Engram's copy is verified
//! with `session.digest` and `session.read` before it is adopted, and a head
//! whose copy cannot be verified stops by name with nothing appended.
use super::*;
use crate::opencode_rows::scan_file;

/// A backup over a new store in `directory`, with the fixture's OpenCode
/// database, Pi folder and head.
fn store_in(f: &Fixture, directory: &Path) -> Backup {
    fs::create_dir_all(directory).unwrap();
    let store = Arc::new(
        crate::removals::open(&StorageDescriptor {
            module_id: "thalamus-harness".into(),
            storage_namespace: "thalamus-harness".into(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: directory.join("module.db").to_str().unwrap().into(),
            },
        })
        .unwrap(),
    );
    Ledger::open(store.clone(), HoldLimit(60_000)).unwrap();
    let participant = Participant::open(store.clone(), Some(f.rows.clone()))
        .unwrap()
        .map(Arc::new);
    let mut backup = Backup::open(store, f.backup.config.clone(), participant).unwrap();
    backup.set_space(f.backup.space.clone());
    backup.set_source(Arc::new(Heads(vec![f.head.clone()])));
    backup
}

fn new_directory(f: &Fixture, name: &str) -> PathBuf {
    f.dir
        .path()
        .join(format!("{name}-{}", uuid::Uuid::new_v4()))
}

/// Replace the fixture's store with an empty one, as after its data folder
/// was lost while Engram kept the head's stream.
fn lose_store(f: &mut Fixture) {
    let directory = new_directory(f, "lost");
    let backup = store_in(f, &directory);
    f.backup = backup;
}

/// Copy the fixture's store and its scan cache as they are now, for a later
/// restore from this older copy.
fn copy_store(f: &Fixture) -> PathBuf {
    let directory = new_directory(f, "copy");
    fs::create_dir(&directory).unwrap();
    let main = directory.join("module.db");
    let scan = directory.join(scan_file::FILE_NAME);
    f.backup
        .store
        .with_conn(|c| {
            c.execute("VACUUM main INTO ?1", [main.to_str().unwrap()])?;
            c.execute("VACUUM scan INTO ?1", [scan.to_str().unwrap()])?;
            Ok(())
        })
        .unwrap();
    directory
}

/// Reopen the backup over the same store, as after a crash and restart.
fn restart_backup(f: &mut Fixture, head_limit: u64) {
    let store = f.backup.store.clone();
    let participant = Participant::open(store.clone(), Some(f.rows.clone()))
        .unwrap()
        .map(Arc::new);
    let mut backup = Backup::open(store, f.backup.config.clone(), participant).unwrap();
    backup.set_space(f.backup.space.clone());
    backup.set_source(Arc::new(Heads(vec![f.head.clone()])));
    backup.limits.head = head_limit;
    f.backup = backup;
}

fn set_head_text(f: &Fixture, text: &str) {
    f.database()
        .execute(
            "UPDATE message SET data=?1,time_updated=time_updated+1 WHERE id='msg-head'",
            [format!(
                r#"{{"role":"assistant","time":{{"completed":1}},"text":"{text}"}}"#
            )],
        )
        .unwrap();
}

fn append_pi(f: &Fixture, bytes: &[u8]) {
    fs::OpenOptions::new()
        .append(true)
        .open(f.pi_file())
        .unwrap()
        .write_all(bytes)
        .unwrap();
}

fn remote(f: &Fixture) -> Vec<u8> {
    f.fake.stream(&f.head.reference(), STREAM)
}

/// Every unbound `session.read` so far, as (fromOffset, limit).
fn reads(f: &Fixture) -> Vec<(u64, u64)> {
    f.fake
        .calls()
        .into_iter()
        .filter(|(op, params)| op == "session.read" && params.get("cutId").is_none())
        .map(|(_, params)| {
            (
                params["fromOffset"].as_u64().unwrap(),
                params["limit"].as_u64().unwrap(),
            )
        })
        .collect()
}

fn digest_ends(f: &Fixture) -> Vec<Option<u64>> {
    f.fake
        .calls()
        .into_iter()
        .filter(|(op, _)| op == "session.digest")
        .map(|(_, params)| params.get("end").and_then(Value::as_u64))
        .collect()
}

fn pause(f: &Fixture) -> Option<(String, String)> {
    f.backup
        .pause_status()
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["ref"] == f.head.reference())
        .map(|p| {
            (
                p["code"].as_str().unwrap().to_owned(),
                p["cause"].as_str().unwrap_or_default().to_owned(),
            )
        })
}

fn recovering(f: &Fixture) -> Option<Value> {
    f.backup
        .recovery_status()
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["ref"] == f.head.reference())
        .cloned()
}

/// The base cut of the OpenCode frame that starts at `offset` in Engram's
/// stream, and the head's message as rebuilt from Engram's bytes from that
/// offset onward alone, as an importer starting there would rebuild it.
fn rebuilt_from(f: &Fixture, offset: u64) -> (Value, String) {
    let bytes = remote(f);
    let start = offset as usize;
    let length = u64::from_be_bytes(bytes[start..start + 8].try_into().unwrap()) as usize;
    let header: Value = serde_json::from_slice(&bytes[start + 8..start + 8 + length]).unwrap();
    let path = new_directory(f, "suffix");
    fs::write(&path, &bytes[start..]).unwrap();
    let segment = Segment {
        path,
        length: (bytes.len() - start) as u64,
        sha256: String::new(),
    };
    let p = f.backup.opencode.as_ref().unwrap();
    let (fold, _) =
        crate::agent_data::container::fold_from(&p.engine, &segment, offset, &f.head.reference())
            .unwrap();
    let mut text = String::new();
    fold.visit(|record| {
        if let Record::Row { key, row, .. } = record {
            if key == "msg-head" {
                text = row["data"].text().unwrap().to_owned();
            }
        }
        Ok(())
    })
    .unwrap();
    (header["cut"]["base_cut"].clone(), text)
}

/// An OpenCode head whose Engram stream was admitted in two batches, so the
/// stream has a record boundary inside it. Returns the first batch's end.
fn opencode_in_two_batches(f: &mut Fixture) -> u64 {
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    let first = remote(f).len() as u64;
    set_head_text(f, "second batch");
    f.tick(2 * BACKSTOP_SECONDS);
    f.tick(3 * BACKSTOP_SECONDS + CHECK_SECONDS);
    assert!(
        remote(f).len() as u64 > first,
        "the second batch was not admitted"
    );
    first
}

#[test]
fn lost_opencode_state_adopts_the_verified_stream_then_writes_a_full_snapshot() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    let held = remote(&f);
    assert!(!held.is_empty());
    lose_store(&mut f);
    set_head_text(&f, "after the loss");
    f.backup.tick(&f.door(), 0).unwrap();
    assert_eq!(pause(&f), None);
    assert!(recovering(&f).is_none());
    let state = f.state();
    assert_eq!(state.stream.length, held.len() as u64);
    assert_eq!(state.uploaded, held.len() as u64);
    assert_eq!(
        state.stream.sha256,
        thalamus_harness::agent_data::digest(&held)
    );
    assert_eq!(remote(&f), held, "the recovery pass appended bytes");
    assert_eq!(digest_ends(&f), vec![Some(held.len() as u64)]);
    // The next pass writes a checkpoint at the adopted end: a frame with no
    // base cut from which the head alone can be rebuilt.
    f.tick(CHECK_SECONDS);
    assert!(remote(&f).len() > held.len());
    assert_eq!(&remote(&f)[..held.len()], &held[..]);
    let (base, text) = rebuilt_from(&f, held.len() as u64);
    assert!(base.is_null(), "{base}");
    assert!(text.contains("after the loss"), "{text}");
}

#[test]
fn lost_state_whose_bytes_miss_engrams_digest_stops_and_appends_nothing() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    let held = remote(&f);
    lose_store(&mut f);
    f.fake.misreport_stream_digest();
    let error = f.backup.tick(&f.door(), 0).unwrap_err().to_string();
    assert!(error.contains("head_backup_recovery_mismatch"), "{error}");
    let (code, cause) = pause(&f).expect("paused");
    assert_eq!(code, "head_backup_recovery_mismatch");
    // Both digests are named: the one Engram reported and the bytes' own.
    assert!(cause.contains(&"0".repeat(64)), "{cause}");
    assert!(
        cause.contains(&thalamus_harness::agent_data::digest(&held)),
        "{cause}"
    );
    assert!(f.backup.state(&f.head.reference()).unwrap().is_none());
    assert!(recovering(&f).is_none());
    f.backup.tick(&f.door(), CHECK_SECONDS).unwrap();
    assert_eq!(remote(&f), held);
}

#[test]
fn unknown_session_starts_a_fresh_stream() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    let bytes = remote(&f);
    assert!(bytes.starts_with(b"OCMOVE"));
    assert_eq!(pause(&f), None);
    assert!(reads(&f).is_empty(), "a fresh stream read Engram back");
    assert_eq!(f.state().uploaded, bytes.len() as u64);
}

#[test]
fn restored_older_store_with_a_matching_prefix_adopts_and_snapshots() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    let copy = copy_store(&f);
    let ours = f.state().stream.length;
    set_head_text(&f, "written after the copy");
    f.tick(2 * BACKSTOP_SECONDS);
    f.tick(3 * BACKSTOP_SECONDS + CHECK_SECONDS);
    let held = remote(&f);
    assert!(held.len() as u64 > ours);
    let backup = store_in(&f, &copy);
    f.backup = backup;
    set_head_text(&f, "written after the restore");
    f.backup.tick(&f.door(), 0).unwrap();
    assert_eq!(pause(&f), None);
    assert_eq!(f.state().stream.length, held.len() as u64);
    assert_eq!(remote(&f), held);
    // Engram's digest at this store's own end is asked first, and only the
    // bytes past it are read.
    assert_eq!(digest_ends(&f), vec![Some(ours), Some(held.len() as u64)]);
    let reads = reads(&f);
    assert_eq!(reads.first().map(|r| r.0), Some(ours));
    assert!(reads.iter().all(|(from, _)| *from >= ours), "{reads:?}");
    f.tick(CHECK_SECONDS);
    let (base, text) = rebuilt_from(&f, held.len() as u64);
    assert!(base.is_null(), "{base}");
    assert!(text.contains("written after the restore"), "{text}");
}

#[test]
fn restored_older_store_with_a_different_prefix_stops_as_diverged() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    let copy = copy_store(&f);
    set_head_text(&f, "written after the copy");
    f.tick(2 * BACKSTOP_SECONDS);
    f.tick(3 * BACKSTOP_SECONDS + CHECK_SECONDS);
    f.fake.damage_stream_at(&f.head.reference(), 20);
    let held = remote(&f);
    let backup = store_in(&f, &copy);
    f.backup = backup;
    let error = f.backup.tick(&f.door(), 0).unwrap_err().to_string();
    assert!(error.contains("head_backup_stream_diverged"), "{error}");
    let (code, cause) = pause(&f).expect("paused");
    assert_eq!(code, "head_backup_stream_diverged");
    assert!(cause.contains("this store's end"), "{cause}");
    assert!(reads(&f).is_empty(), "a diverged prefix was read past");
    assert!(recovering(&f).is_none());
    assert_eq!(remote(&f), held);
}

/// An OpenCode store restored from a copy taken before a second batch,
/// whose recorded hash states for its stream are then lost, so recovery has
/// no state to resume from at its own end. Returns this store's end and
/// Engram's stream before the restore.
fn restored_without_hash_state(f: &mut Fixture, damage_prefix: bool) -> (u64, Vec<u8>) {
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    let copy = copy_store(f);
    let ours = f.state().stream.length;
    set_head_text(f, "written after the copy");
    f.tick(2 * BACKSTOP_SECONDS);
    f.tick(3 * BACKSTOP_SECONDS + CHECK_SECONDS);
    if damage_prefix {
        f.fake.damage_stream_at(&f.head.reference(), 20);
    }
    let held = remote(f);
    assert!(held.len() as u64 > ours);
    let backup = store_in(f, &copy);
    f.backup = backup;
    let path = f.state().stream.path;
    f.backup
        .store
        .with_conn(|c| {
            c.execute(
                "DELETE FROM hs_checkpoint WHERE path=?1",
                [path.to_str().unwrap()],
            )
        })
        .unwrap();
    assert!(f.backup.digests.state_at(&path, ours).is_err());
    (ours, held)
}

#[test]
fn restored_store_without_its_hash_state_still_refuses_a_different_prefix() {
    let mut f = Fixture::new("opencode");
    let (ours, held) = restored_without_hash_state(&mut f, true);
    let error = f.backup.tick(&f.door(), 0).unwrap_err().to_string();
    assert!(error.contains("head_backup_stream_diverged"), "{error}");
    let (code, cause) = pause(&f).expect("paused");
    assert_eq!(code, "head_backup_stream_diverged");
    assert!(cause.contains("this store's end"), "{cause}");
    assert_eq!(digest_ends(&f), vec![Some(ours)]);
    assert!(reads(&f).is_empty(), "a diverged prefix was read past");
    assert!(recovering(&f).is_none());
    assert_eq!(remote(&f), held);
}

#[test]
fn restored_store_without_its_hash_state_verifies_the_whole_stream_after_a_matching_prefix() {
    let mut f = Fixture::new("opencode");
    let (ours, held) = restored_without_hash_state(&mut f, false);
    f.backup.tick(&f.door(), 0).unwrap();
    assert_eq!(pause(&f), None);
    assert!(recovering(&f).is_none());
    // The prefix is compared at this store's end first; with no hash state to
    // resume from there, every byte is then read from the floor.
    assert_eq!(digest_ends(&f), vec![Some(ours), Some(held.len() as u64)]);
    let total: u64 = reads(&f).iter().map(|(_, limit)| limit).sum();
    assert_eq!(reads(&f).first().map(|r| r.0), Some(0));
    assert_eq!(total, held.len() as u64);
    let state = f.state();
    assert_eq!(state.stream.length, held.len() as u64);
    assert_eq!(
        state.stream.sha256,
        thalamus_harness::agent_data::digest(&held)
    );
    assert_eq!(remote(&f), held);
}

#[test]
fn unindexed_digest_stops_by_name() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    let held = remote(&f);
    lose_store(&mut f);
    f.fake.refuse(Some(("session.digest", "digest_unindexed")));
    let error = f.backup.tick(&f.door(), 0).unwrap_err().to_string();
    assert!(error.contains("head_backup_recovery_refused"), "{error}");
    let (code, cause) = pause(&f).expect("paused");
    assert_eq!(code, "head_backup_recovery_refused");
    assert!(cause.contains("digest_unindexed"), "{cause}");
    assert!(f.backup.state(&f.head.reference()).unwrap().is_none());
    assert_eq!(remote(&f), held);
}

#[test]
fn unavailable_read_retries_and_keeps_its_progress() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    let held = remote(&f);
    lose_store(&mut f);
    f.fake.refuse(Some(("session.read", "unavailable")));
    let error = f.backup.tick(&f.door(), 0).unwrap_err().to_string();
    assert!(error.contains("unavailable"), "{error}");
    assert_eq!(pause(&f), None);
    assert!(recovering(&f).is_some(), "the recovery was forgotten");
    let retrying = f.backup.retry_status().unwrap();
    assert_eq!(retrying[0]["code"], "unavailable", "{retrying}");
    f.fake.refuse(None);
    f.backup.tick(&f.door(), CHECK_SECONDS).unwrap();
    assert!(recovering(&f).is_none());
    assert_eq!(f.state().stream.length, held.len() as u64);
}

#[test]
fn nonzero_floor_is_verified_from_the_digest_midstate() {
    let mut f = Fixture::new("opencode");
    let floor = opencode_in_two_batches(&mut f);
    let held = remote(&f);
    f.fake.commit_floor(&f.head.reference(), floor);
    lose_store(&mut f);
    f.backup.tick(&f.door(), 0).unwrap();
    assert_eq!(pause(&f), None);
    let reads = reads(&f);
    assert_eq!(reads.first().map(|r| r.0), Some(floor), "{reads:?}");
    assert!(reads.iter().all(|(from, _)| *from >= floor), "{reads:?}");
    let state = f.state();
    assert_eq!(state.stream.length, held.len() as u64);
    // The adopted hash state covers the whole stream from byte zero.
    assert_eq!(
        state.stream.sha256,
        thalamus_harness::agent_data::digest(&held)
    );
}

#[test]
fn lost_pi_state_resumes_at_the_verified_native_offset_without_a_new_frame() {
    let mut f = Fixture::new("pi");
    append_pi(&f, &vec![b'p'; 5000]);
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    let held = remote(&f);
    let native = fs::metadata(f.pi_file()).unwrap().len();
    lose_store(&mut f);
    f.backup.tick(&f.door(), 0).unwrap();
    assert_eq!(pause(&f), None);
    let state = f.state();
    assert_eq!(state.native_offset, native);
    assert_eq!(state.stream.length, held.len() as u64);
    assert_eq!(remote(&f), held, "recovery wrote a frame");
    append_pi(&f, b"after the loss\n");
    f.tick(CHECK_SECONDS);
    f.tick(BACKSTOP_SECONDS + 2 * CHECK_SECONDS);
    assert!(remote(&f).len() > held.len());
    let path = new_directory(&f, "pi-stream");
    fs::write(&path, remote(&f)).unwrap();
    let mut restored = Vec::new();
    pi::unwrap(
        &Segment {
            path,
            length: remote(&f).len() as u64,
            sha256: String::new(),
        },
        &mut restored,
    )
    .unwrap();
    assert_eq!(restored, fs::read(f.pi_file()).unwrap());
}

#[test]
fn pi_file_shorter_than_the_stream_stops() {
    let mut f = Fixture::new("pi");
    append_pi(&f, &vec![b'p'; 5000]);
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    let held = remote(&f);
    let path = f.pi_file();
    let bytes = fs::read(&path).unwrap();
    fs::write(&path, &bytes[..bytes.len() - 100]).unwrap();
    lose_store(&mut f);
    let error = f.backup.tick(&f.door(), 0).unwrap_err().to_string();
    assert!(error.contains("pi_session_rewritten"), "{error}");
    assert_eq!(pause(&f).unwrap().0, "pi_session_rewritten");
    assert!(f.backup.state(&f.head.reference()).unwrap().is_none());
    assert_eq!(remote(&f), held);
}

#[test]
fn pi_file_with_a_changed_prefix_stops() {
    let mut f = Fixture::new("pi");
    append_pi(&f, &vec![b'p'; 5000]);
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    let held = remote(&f);
    let path = f.pi_file();
    let mut bytes = fs::read(&path).unwrap();
    let last = bytes.len() - 10;
    bytes[last] = b'q';
    fs::write(&path, &bytes).unwrap();
    lose_store(&mut f);
    let error = f.backup.tick(&f.door(), 0).unwrap_err().to_string();
    assert!(error.contains("pi_session_rewritten"), "{error}");
    assert_eq!(pause(&f).unwrap().0, "pi_session_rewritten");
    assert!(f.backup.state(&f.head.reference()).unwrap().is_none());
    assert_eq!(remote(&f), held);
}

#[test]
fn malformed_pi_envelope_stops_by_name() {
    let f = Fixture::new("pi");
    f.pi_file();
    let mut stream = b"PIMOVE\0\x01".to_vec();
    stream.extend_from_slice(&5u64.to_be_bytes());
    stream.extend_from_slice(b"{bad}");
    let hex: String = stream.iter().map(|b| format!("{b:02x}")).collect();
    crate::engram_door::Client::call(
        &f.fake.client(),
        "session.admit",
        json!({"sessionRef":f.head.reference(),"fromOffset":0,"bytes":hex}),
    )
    .unwrap();
    let error = f.backup.tick(&f.door(), 0).unwrap_err().to_string();
    assert!(error.contains("pi_envelope_malformed"), "{error}");
    assert_eq!(pause(&f).unwrap().0, "pi_envelope_malformed");
    assert!(f.backup.state(&f.head.reference()).unwrap().is_none());
    assert_eq!(remote(&f), stream);
}

const SMALL: u64 = 1 << 20;

/// A Pi head with about 3.5 MB (3,500,000 bytes) backed up, then its store lost, and the
/// recovery limited to 1 MiB per pass.
fn large_lost_pi() -> (Fixture, Vec<u8>) {
    let mut f = Fixture::new("pi");
    append_pi(&f, &vec![b'p'; 3_500_000]);
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    let held = remote(&f);
    assert!(held.len() > 3_500_000);
    lose_store(&mut f);
    f.backup.limits.head = SMALL;
    (f, held)
}

#[test]
fn a_restart_mid_recovery_resumes_from_the_saved_progress() {
    let (mut f, held) = large_lost_pi();
    let mut now = 0;
    f.backup.tick(&f.door(), now).unwrap();
    let saved = recovering(&f).expect("recovering")["offset"]
        .as_u64()
        .unwrap();
    assert!(saved > 0 && saved < held.len() as u64, "{saved}");
    // Status shows the recovery's progress, and a move's prepare is refused
    // as busy until the recovery finishes.
    let door = f.door();
    let status = request("agent_data.status", &f.head);
    let reply = f
        .backup
        .dispatch(&mut f.ledger, &status, &door, |l, d| {
            l.agent_data(&status, &Idle, d)
        })
        .unwrap();
    let row = &reply["head_backup"]["recovering"][0];
    assert_eq!(row["ref"], f.head.reference());
    assert_eq!(row["offset"], saved);
    assert_eq!(row["end"], held.len() as u64);
    let prepare = request("agent_data.prepare", &f.head);
    let refused = f
        .backup
        .dispatch(&mut f.ledger, &prepare, &door, |l, d| {
            l.agent_data(&prepare, &Idle, d)
        })
        .unwrap_err();
    assert_eq!(refused.code, RefusalCode::Busy, "{refused:?}");
    assert!(
        refused.message.contains("head_backup_recovering"),
        "{refused:?}"
    );
    restart_backup(&mut f, SMALL);
    let before = reads(&f).len();
    now += CHECK_SECONDS;
    f.backup.tick(&f.door(), now).unwrap();
    assert_eq!(
        reads(&f)[before].0,
        saved,
        "the restart read from the start"
    );
    // Finish reading Engram, then restart part-way through the local file.
    let mut local = None;
    for _ in 0..20 {
        now += CHECK_SECONDS;
        f.backup.tick(&f.door(), now).unwrap();
        local = recovering(&f).and_then(|r| r["local_offset"].as_u64());
        if local.is_some_and(|offset| offset > 0) {
            break;
        }
    }
    let local = local.expect("the local file was never hashed");
    restart_backup(&mut f, SMALL);
    now += CHECK_SECONDS;
    f.backup.tick(&f.door(), now).unwrap();
    let after = recovering(&f).and_then(|r| r["local_offset"].as_u64());
    assert!(
        after.is_none_or(|offset| offset > local),
        "local hashing started over: {local} then {after:?}"
    );
    for _ in 0..20 {
        if recovering(&f).is_none() {
            break;
        }
        now += CHECK_SECONDS;
        f.backup.tick(&f.door(), now).unwrap();
    }
    assert!(recovering(&f).is_none());
    assert_eq!(pause(&f), None);
    assert_eq!(f.state().stream.length, held.len() as u64);
    // Nothing was read twice: Engram's bytes were read once in all.
    let total: u64 = reads(&f).iter().map(|(_, limit)| limit).sum();
    assert_eq!(total, held.len() as u64);
}

#[test]
fn each_pass_reads_at_most_one_batch_from_engram_and_the_local_file() {
    let (f, held) = large_lost_pi();
    let native = fs::metadata(f.pi_file()).unwrap().len();
    let mut now = 0;
    let mut local = 0;
    let mut passes = 0;
    loop {
        let before = reads(&f).len();
        f.backup.tick(&f.door(), now).unwrap();
        let pass: Vec<_> = reads(&f)[before..].to_vec();
        assert!(
            pass.iter().all(|(_, limit)| *limit <= 1_048_576),
            "{pass:?}"
        );
        let engram: u64 = pass.iter().map(|(_, limit)| limit).sum();
        let status = recovering(&f);
        // The pass that adopts the stream has hashed the whole local prefix.
        let hashed = match &status {
            Some(row) => row["local_offset"].as_u64().unwrap_or(0),
            None => native,
        };
        assert!(
            engram + hashed.saturating_sub(local) <= SMALL,
            "a pass read {engram} bytes from Engram and {} from the file",
            hashed - local
        );
        local = hashed;
        passes += 1;
        if status.is_none() {
            break;
        }
        assert!(passes < 30, "the recovery never finished");
        now += CHECK_SECONDS;
    }
    assert!(passes > 3, "the recovery finished in {passes} passes");
    assert_eq!(f.state().stream.length, held.len() as u64);
}

/// Recovery reads and verifies a head's stream by the frozen head-backup
/// stream name, never by the current llm-runner session reference (folder-free
/// since 0.7.0): every
/// `session.digest`, `session.read` and `session.offsets` call names the stream
/// by the contract's original folder-based reference (`session_ref_v1`, checked
/// against its published vectors in `stream_ref_tests`), the name every live
/// Engram stream is stored under.
#[test]
#[allow(deprecated)] // `session_ref_v1` is kept by llm-runner only for stored references.
fn recovery_names_the_stream_by_the_frozen_stream_name() {
    for harness in ["opencode", "pi"] {
        let mut f = Fixture::new(harness);
        if harness == "pi" {
            append_pi(&f, &vec![b'p'; 5000]);
        }
        f.tick(0);
        f.tick(BACKSTOP_SECONDS);
        lose_store(&mut f);
        f.backup.tick(&f.door(), 0).unwrap();
        assert_eq!(pause(&f), None, "{harness}");
        let head = &f.head;
        let frozen = cortexkit_role_llm_runner::session_ref_v1(
            &head.harness,
            &head.project_root,
            &head.native_id,
        );
        let runner_ref =
            cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
                runner: crate::MODULE_ID,
                harness: &head.harness,
                session: &head.native_id,
            });
        assert_ne!(frozen, runner_ref);
        let calls: Vec<_> = f
            .fake
            .calls()
            .into_iter()
            .filter(|(op, _)| {
                matches!(
                    op.as_str(),
                    "session.digest" | "session.read" | "session.offsets"
                )
            })
            .collect();
        for op in ["session.digest", "session.read"] {
            assert!(
                calls.iter().any(|(called, _)| called == op),
                "{harness}: recovery made no {op} call"
            );
        }
        for (op, params) in &calls {
            assert_eq!(params["sessionRef"], frozen.as_str(), "{harness} {op}");
        }
    }
}
