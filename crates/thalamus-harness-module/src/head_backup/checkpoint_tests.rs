//! Checkpoints and trimming of OpenCode head streams.
use super::*;
use crate::engram_door::tests::Trimming as Plane;

fn record(f: &Fixture) -> checkpoints::Record {
    f.backup.checkpoint_record(&f.head.reference()).unwrap()
}

/// Complete checkpoints of the head: start, end, declared.
fn spans(f: &Fixture) -> Vec<(u64, u64, bool)> {
    f.backup
        .store
        .with_conn(|c| {
            let mut q = c.prepare(
                "SELECT start,end,declared FROM hb_checkpoint_span WHERE ref=?1 ORDER BY start",
            )?;
            let rows = q.query_map([f.head.reference()], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap()
}

/// Add one part of `size` bytes to the head session.
fn grow(f: &Fixture, size: usize, t: u64) {
    let time = t as i64 * 1000;
    f.database()
        .execute(
            "INSERT INTO part VALUES (?1,'msg-head','head',?2,?2,?3)",
            params![
                format!("part-{}", uuid::Uuid::new_v4()),
                time,
                format!("{{\"type\":\"text\",\"text\":\"{}\"}}", "g".repeat(size))
            ],
        )
        .unwrap();
}

/// Every frame of the head's stream in Engram: where it starts, where it
/// ends, and the base cut of its row segment.
fn frames(f: &Fixture) -> Vec<(u64, u64, Option<String>)> {
    let bytes = f.fake.stream(&f.head.reference(), STREAM);
    let mut frames = Vec::new();
    let mut offset = 8;
    while offset < bytes.len() {
        let length = u64::from_be_bytes(bytes[offset..offset + 8].try_into().unwrap()) as usize;
        let header: Value =
            serde_json::from_slice(&bytes[offset + 8..offset + 8 + length]).unwrap();
        let end = offset + 8 + length + header["length"].as_u64().unwrap() as usize;
        frames.push((
            offset as u64,
            end as u64,
            header["cut"]["base_cut"].as_str().map(str::to_owned),
        ));
        offset = end;
    }
    frames
}

fn checkpoint_calls(f: &Fixture) -> Vec<(u64, u64)> {
    f.fake
        .calls()
        .into_iter()
        .filter(|(op, _)| op == "session.checkpoint")
        .map(|(_, p)| (p["start"].as_u64().unwrap(), p["end"].as_u64().unwrap()))
        .filter(|span| *span != (0, 0))
        .collect()
}
fn probes(f: &Fixture) -> usize {
    f.fake
        .calls()
        .into_iter()
        .filter(|(op, p)| op == "session.checkpoint" && p["end"] == 0)
        .count()
}
fn trims(f: &Fixture) -> Vec<u64> {
    f.fake
        .calls()
        .into_iter()
        .filter(|(op, _)| op == "session.trim")
        .map(|(_, p)| p["floor"].as_u64().unwrap())
        .collect()
}

/// The rows a fold holds, by table and key, with their hashes.
fn rows(fold: &opencode_rows::Staged) -> std::collections::BTreeMap<(String, String), String> {
    let mut rows = std::collections::BTreeMap::new();
    fold.visit(|record| {
        if let Record::Row {
            table, key, hash, ..
        } = record
        {
            rows.insert((table, key), hash);
        }
        Ok(())
    })
    .unwrap();
    rows
}

/// Grow the head session by one part per pass, a pass every 1000 s so each
/// pass first hands over the frame the previous pass wrote, until a pass
/// starts a checkpoint. Before that pass no checkpoint may begin; in it the
/// whole session fits one frame, so the checkpoint completes. With `hold`,
/// Engram's cloud stops at the checkpoint's start. Returns the checkpoint's
/// start and the next pass time.
fn run_to_checkpoint(f: &mut Fixture, mut t: u64, hold: bool) -> (u64, u64) {
    while record(f).basis.is_none() {
        f.tick(t);
        t += 1000;
    }
    let (basis_start, basis_end) = record(f).basis.unwrap();
    let size = basis_end - basis_start;
    for _ in 0..200 {
        let length = f.state().stream.length;
        let due = length - basis_end >= size;
        grow(f, 1500, t);
        if due && hold {
            f.fake.hold_cloud(Some(length));
        }
        f.tick(t);
        t += 1000;
        if due {
            assert_eq!(record(f).building_start, None);
            let spans = spans(f);
            assert_eq!(spans.len(), 1, "{spans:?}");
            assert_eq!(spans[0].0, length);
            return (length, t);
        }
        assert!(
            spans(f).is_empty() && record(f).building_start.is_none(),
            "a checkpoint began before the stream grew by its last copy's size"
        );
    }
    panic!("the size trigger never fired");
}

fn trimming_on() -> Fixture {
    let f = Fixture::new("opencode");
    f.fake.set_trimming(Plane::On);
    f
}

#[test]
fn checkpoint_starts_only_once_appended_bytes_reach_the_last_copy_size() {
    let mut f = trimming_on();
    f.tick(0);
    assert_eq!(f.backup.trimming(), Some(checkpoints::Trimming::On));
    let (basis_start, first_copy) = record(&f).basis.unwrap();
    assert_eq!(basis_start, 0);
    let (start, mut t) = run_to_checkpoint(&mut f, 1000, false);
    assert!(start - first_copy >= first_copy);
    let end = spans(&f)[0].1;
    // The checkpoint is a frame with no base cut, like the stream's first.
    let starts: Vec<_> = frames(&f)
        .into_iter()
        .filter(|(_, _, base)| base.is_none())
        .map(|(offset, _, _)| offset)
        .collect();
    assert_eq!(starts, [8, start]);
    assert_eq!(record(&f).basis, Some((start, end)));
    // Growth short of the new checkpoint's size starts no second one.
    for _ in 0..3 {
        grow(&f, 50, t);
        f.tick(t);
        t += 1000;
        assert!(f.state().stream.length - end < end - start);
    }
    assert_eq!(spans(&f).len(), 1);
    assert_eq!(checkpoint_calls(&f), [(start, end)]);
    assert_eq!(
        frames(&f)
            .iter()
            .filter(|(_, _, base)| base.is_none())
            .count(),
        2
    );
}

#[test]
fn checkpoint_spanning_many_batches_keeps_every_cap() {
    let mut f = trimming_on();
    f.backup.limits = resources::Limits {
        head: 16 * 1024,
        total: 24 * 1024,
    };
    for _ in 0..30 {
        grow(&f, 2048, 0);
    }
    let mut t = 0;
    // The first copy itself takes several bounded batches.
    while record(&f).basis.is_none() {
        f.tick(t);
        t += 60;
    }
    let first_copy = record(&f).basis.unwrap().1;
    for _ in 0..40 {
        grow(&f, 2048, t);
    }
    let mut held = false;
    let mut disk_checked = false;
    for _ in 0..400 {
        if !spans(&f).is_empty() {
            break;
        }
        let before = f.state();
        if record(&f).building_cut.is_some() && !held {
            // Engram's cloud lags: no further batch may be produced, even in
            // the middle of a checkpoint.
            f.fake.hold_cloud(Some(before.uploaded));
            f.tick(t);
            t += 60;
            let after = f.state();
            assert!(after.uploaded > before.uploaded);
            f.tick(t);
            t += 60;
            assert_eq!(
                f.state().stream,
                after.stream,
                "a batch was produced before the cloud held the last one"
            );
            f.fake.hold_cloud(None);
            held = true;
            continue;
        }
        if record(&f).building_cut.is_some() && held && !disk_checked {
            // The disk floor stops checkpoint batches like any other.
            f.backup.set_space(Arc::new(resource_tests::Space::new(0)));
            let door = f.door();
            assert!(f.backup.tick(&door, t).is_err());
            assert_eq!(f.state().stream, before.stream);
            f.backup
                .set_space(Arc::new(resource_tests::Space::new(u64::MAX)));
            t += 3600;
            disk_checked = true;
            continue;
        }
        f.tick(t);
        t += 60;
    }
    assert!(held && disk_checked);
    let (start, end, _) = spans(&f)[0];
    assert!(start >= first_copy);
    let inside: Vec<_> = frames(&f)
        .into_iter()
        .filter(|(offset, _, _)| (start..end).contains(offset))
        .collect();
    assert!(inside.len() > 2, "{inside:?}");
    assert_eq!(inside[0].2, None);
    assert_eq!(inside.last().unwrap().1, end);
    for (offset, frame_end, _) in frames(&f) {
        assert!(
            frame_end - offset <= f.backup.limits.head,
            "a batch exceeded the per-head cap"
        );
    }
    // Declared only once its last byte was durable: Engram checks the end
    // against its durable end and would have refused.
    f.tick(t);
    assert_eq!(checkpoint_calls(&f), [(start, end)]);
    assert!(f
        .backup
        .pause_status()
        .unwrap()
        .as_array()
        .unwrap()
        .is_empty());
}

#[test]
fn trim_waits_until_the_cloud_holds_the_checkpoint_end() {
    let mut f = trimming_on();
    let (start, mut t) = run_to_checkpoint(&mut f, 0, true);
    let end = spans(&f)[0].1;
    f.tick(t);
    t += 1000;
    // Declared as soon as Engram durably holds it, but not trimmed while its
    // cloud copy stops short of the end.
    assert_eq!(checkpoint_calls(&f), [(start, end)]);
    assert!(f.fake.cloud(&f.head.reference(), STREAM) < end);
    assert!(trims(&f).is_empty());
    assert_eq!(record(&f).requested_floor, None);
    f.fake.hold_cloud(None);
    f.tick(t);
    t += 1000;
    assert_eq!(trims(&f), [start]);
    assert_eq!(record(&f).requested_floor, Some(start));
    // The floor takes effect at a later fold; a later pass learns it.
    f.tick(t);
    t += 1000;
    assert_eq!(record(&f).committed_floor, Some(start));
    let calls = trims(&f).len();
    f.tick(t);
    assert_eq!(
        trims(&f).len(),
        calls,
        "a committed floor is not trimmed again"
    );
    assert_eq!(f.fake.floors(&f.head.reference()), (start, start));
}

#[test]
fn trim_never_runs_while_an_agent_move_on_the_session_is_open() {
    let mut f = trimming_on();
    let (start, mut t) = run_to_checkpoint(&mut f, 0, true);
    f.tick(t);
    t += 1000;
    // A move naming this session was imported here and is not yet activated.
    let refs = serde_json::to_string(&Refs::new(vec![f.head.role_ref()]).unwrap()).unwrap();
    f.backup
        .store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO harness_agent_move VALUES ('0123456789abcdef0123456789abcdef','imported',?1)",
                [&refs],
            )
        })
        .unwrap();
    assert!(f.backup.move_open(&f.head.reference()).unwrap());
    f.fake.hold_cloud(None);
    f.tick(t);
    t += 1000;
    f.tick(t);
    t += 1000;
    assert!(trims(&f).is_empty());
    f.backup
        .store
        .with_conn(|c| c.execute("UPDATE harness_agent_move SET step='activated'", []))
        .unwrap();
    assert!(!f.backup.move_open(&f.head.reference()).unwrap());
    f.tick(t);
    assert_eq!(trims(&f), [start]);
}

#[test]
fn import_from_the_checkpoint_rebuilds_the_identical_session() {
    let mut f = trimming_on();
    let (start, mut t) = run_to_checkpoint(&mut f, 0, false);
    // Changes after the checkpoint: an update, a deletion and a new row,
    // each chained onto the checkpoint's frames.
    let database = f.database();
    database
        .execute(
            "UPDATE message SET data='after the checkpoint',time_updated=?1 WHERE id='msg-head'",
            [t as i64 * 1000],
        )
        .unwrap();
    database
        .execute("DELETE FROM message WHERE id='msg-child'", [])
        .unwrap();
    grow(&f, 300, t);
    for _ in 0..3 {
        f.tick(t);
        t += 1000;
    }
    assert_eq!(
        f.backup
            .checkpoint_record(&f.head.reference())
            .unwrap()
            .committed_floor,
        Some(start)
    );
    let p = f.backup.opencode.as_ref().unwrap();
    let whole = f.fake.stream(&f.head.reference(), STREAM);
    let (full, _) = crate::agent_data::container::fold(
        &p.engine,
        &f.full_stream(&f.state().stream),
        &f.head.reference(),
    )
    .unwrap();
    let expected = rows(&full);
    assert!(!expected.contains_key(&("message".into(), "msg-child".into())));
    // The bytes from the checkpoint onward alone fold to the same session.
    let path = f.dir.path().join("from-checkpoint.stream");
    fs::write(&path, &whole[start as usize..]).unwrap();
    let suffix = Segment {
        path: path.clone(),
        length: whole.len() as u64 - start,
        sha256: String::new(),
    };
    let (folded, _) =
        crate::agent_data::container::fold_from(&p.engine, &suffix, start, &f.head.reference())
            .unwrap();
    assert_eq!(rows(&folded), expected);
    // Through the door: Engram refuses a read below its committed floor, the
    // read starts at the floor, and the whole-stream digest still checks.
    f.fake.publish("0123456789abcdef0123456789abcdef");
    let cut = CutId::new("0123456789abcdef0123456789abcdef").unwrap();
    let received = f.dir.path().join("received.stream");
    let mut sink = fs::File::create(&received).unwrap();
    let range = f
        .door()
        .read_cut_from_floor(&f.head.reference(), &cut, &mut sink)
        .unwrap();
    drop(sink);
    assert_eq!(range.floor, start);
    assert_eq!(range.digest, thalamus_harness::agent_data::digest(&whole));
    let reads: Vec<_> = f
        .fake
        .calls()
        .into_iter()
        .filter(|(op, p)| op == "session.read" && p.get("cutId").is_some())
        .map(|(_, p)| p["fromOffset"].as_u64().unwrap())
        .collect();
    assert_eq!(reads[..2], [0, start]);
    let (folded, _) = crate::agent_data::container::fold_from(
        &p.engine,
        &Segment {
            path: received,
            length: range.end_offset - range.floor,
            sha256: range.digest.clone(),
        },
        range.floor,
        &f.head.reference(),
    )
    .unwrap();
    assert_eq!(rows(&folded), expected);
    // The receiver keeps the whole-stream hash state, so it can carry on
    // appending to the stream as its producer.
    let state = crate::stream_digest::State::load(range.hash_state.as_deref().unwrap()).unwrap();
    let carried = p
        .engine
        .digests
        .imported(&p.engine.scratch("suffix"), range.end_offset, state)
        .unwrap();
    assert_eq!(carried.sha256, range.digest);
}

#[test]
fn pi_streams_are_never_checkpointed() {
    let mut f = Fixture::new("pi");
    f.fake.set_trimming(Plane::On);
    let path = f.pi_file();
    // Pi heads alone never probe; say trimming is live as an OpenCode
    // head's probe would have.
    f.backup.runtime.lock().unwrap().trimming = Some((0, checkpoints::Trimming::On));
    let mut t = 0;
    for _ in 0..12 {
        fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(
                format!("{}\n", json!({"type":"message","text":"p".repeat(2000)})).as_bytes(),
            )
            .unwrap();
        f.tick(t);
        t += 1000;
    }
    assert!(f.state().stream.length > 8 * 2000);
    assert!(!f.backup.may_write_checkpoints(&f.head));
    assert_eq!(record(&f).building_start, None);
    assert!(spans(&f).is_empty());
    assert!(checkpoint_calls(&f).is_empty());
    assert!(trims(&f).is_empty());
}

#[test]
fn trimming_probe_decides_whether_checkpoints_are_written() {
    for (plane, answer) in [
        (Plane::On, checkpoints::Trimming::On),
        (Plane::Off, checkpoints::Trimming::Off),
        (Plane::Unavailable, checkpoints::Trimming::Unknown),
        (Plane::Unwired, checkpoints::Trimming::Unknown),
    ] {
        let mut f = Fixture::new("opencode");
        f.fake.set_trimming(plane);
        f.tick(0);
        assert_eq!(f.backup.trimming(), Some(answer));
        assert_eq!(probes(&f), 1);
        let first_copy = record(&f).basis.unwrap().1;
        // One large change, handed over at the next pass, after which the
        // stream has grown by more than its first copy.
        grow(&f, 2 * first_copy as usize, 901);
        f.tick(901);
        f.tick(1802);
        assert!(f.state().stream.length >= 3 * first_copy);
        assert_eq!(probes(&f), 1, "probed more than once within the hour");
        assert_eq!(
            !spans(&f).is_empty(),
            answer == checkpoints::Trimming::On,
            "{answer:?}"
        );
        // An hour after the last probe Engram is asked again.
        f.tick(3600);
        assert_eq!(probes(&f), 2);
    }
}

/// A head with one complete checkpoint the next pass declares.
fn ready_to_declare() -> (Fixture, u64, u64, u64) {
    let mut f = trimming_on();
    let (start, t) = run_to_checkpoint(&mut f, 0, false);
    let end = spans(&f)[0].1;
    // Restart the hourly probe clock so a probe never lands in the passes
    // these tests drive.
    f.backup.runtime.lock().unwrap().trimming = Some((t, checkpoints::Trimming::On));
    (f, start, end, t)
}

#[test]
fn retention_refusals_stop_retry_or_mark_trimming_unavailable() {
    let reference = |f: &Fixture| f.head.reference();
    for code in [
        "checkpoint_unindexed",
        "container_handed_off",
        "invalid_request",
    ] {
        let (f, _, _, t) = ready_to_declare();
        f.fake.refuse(Some(("session.checkpoint", code)));
        assert!(f.backup.tick(&f.door(), t).is_err());
        let paused = f.backup.pause_status().unwrap();
        assert_eq!(paused[0]["ref"], reference(&f));
        assert_eq!(paused[0]["code"], checkpoints::RETENTION_STOP);
        assert!(
            paused[0]["cause"].as_str().unwrap().contains(code),
            "{paused}"
        );
        assert!(f
            .backup
            .retry_status()
            .unwrap()
            .as_array()
            .unwrap()
            .is_empty());
    }
    for (method, code) in [
        ("session.checkpoint", "cut_pending_handoff"),
        ("session.checkpoint", "lease_not_active"),
        ("session.trim", "trim_cut_reserved"),
        ("session.trim", "trim_unavailable_legacy"),
        ("session.trim", "something_engram_added"),
    ] {
        let (f, _, _, t) = ready_to_declare();
        f.fake.refuse(Some((method, code)));
        assert!(f.backup.tick(&f.door(), t).is_err());
        assert!(f
            .backup
            .pause_status()
            .unwrap()
            .as_array()
            .unwrap()
            .is_empty());
        let retrying = f.backup.retry_status().unwrap();
        assert_eq!(retrying[0]["code"], code, "{retrying}");
    }
    for method in ["session.checkpoint", "session.trim"] {
        let (f, _, _, t) = ready_to_declare();
        f.fake.refuse(Some((method, "plane_version_unsupported")));
        f.backup.tick(&f.door(), t).unwrap();
        assert_eq!(f.backup.trimming(), Some(checkpoints::Trimming::Off));
        assert!(f
            .backup
            .pause_status()
            .unwrap()
            .as_array()
            .unwrap()
            .is_empty());
        assert!(f
            .backup
            .retry_status()
            .unwrap()
            .as_array()
            .unwrap()
            .is_empty());
        let calls = f.fake.calls().len();
        f.fake.refuse(None);
        f.backup.tick(&f.door(), t + 1000).unwrap();
        assert!(
            !f.fake.calls()[calls..]
                .iter()
                .any(|(op, _)| op == "session.checkpoint" || op == "session.trim"),
            "trimming work continued after Engram said it is unavailable"
        );
    }
}

#[test]
fn restart_between_declare_and_trim_trims_without_declaring_again() {
    let mut f = trimming_on();
    let (start, mut t) = run_to_checkpoint(&mut f, 0, true);
    let end = spans(&f)[0].1;
    f.tick(t);
    t += 1000;
    assert_eq!(checkpoint_calls(&f), [(start, end)]);
    assert!(trims(&f).is_empty());
    f.backup = f.reopen();
    f.backup.set_source(Arc::new(Heads(vec![f.head.clone()])));
    f.fake.hold_cloud(None);
    // A restarted module knows nothing about trimming until its first
    // probe, at the end of its first pass; the pass after it trims.
    f.tick(t);
    assert!(trims(&f).is_empty());
    assert_eq!(f.backup.trimming(), Some(checkpoints::Trimming::On));
    f.tick(t + 1000);
    assert_eq!(checkpoint_calls(&f), [(start, end)]);
    assert_eq!(trims(&f), [start]);
}

#[test]
fn restart_after_a_lost_declare_reply_declares_the_same_checkpoint_once_more() {
    let mut f = trimming_on();
    let (start, mut t) = run_to_checkpoint(&mut f, 0, true);
    let end = spans(&f)[0].1;
    f.tick(t);
    t += 1000;
    // Engram recorded the declaration, but the reply was lost before this
    // module saved it.
    f.backup
        .store
        .with_conn(|c| c.execute("UPDATE hb_checkpoint_span SET declared=0", []))
        .unwrap();
    f.backup = f.reopen();
    f.backup.set_source(Arc::new(Heads(vec![f.head.clone()])));
    f.fake.hold_cloud(None);
    f.tick(t);
    f.tick(t + 1000);
    assert_eq!(checkpoint_calls(&f), [(start, end), (start, end)]);
    assert_eq!(f.fake.checkpoints(&f.head.reference()), [(start, end)]);
    assert_eq!(trims(&f), [start]);
}

#[test]
fn erasing_a_stream_erases_its_checkpoints_and_floors() {
    let (f, start, _, t) = ready_to_declare();
    f.backup.tick(&f.door(), t).unwrap();
    assert_eq!(record(&f).requested_floor, Some(start));
    f.backup
        .store
        .with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            erase_stream(&tx, &f.head.reference())?;
            tx.commit()
        })
        .unwrap();
    assert_eq!(record(&f), checkpoints::Record::default());
    assert!(spans(&f).is_empty());
}

/// A head whose stream Engram has trimmed to a committed floor above zero,
/// followed by a change large enough to need two admit calls, whose first
/// reply is lost. Returns the fixture, the acknowledged end before the batch
/// and the next pass time.
fn lost_reply_above_a_floor() -> (Fixture, u64, u64) {
    let (f, start, _, mut t) = ready_to_declare();
    f.backup.tick(&f.door(), t).unwrap();
    t += 1000;
    f.backup.tick(&f.door(), t).unwrap();
    t += 1000;
    assert_eq!(record(&f).committed_floor, Some(start));
    assert_eq!(f.fake.floors(&f.head.reference()), (start, start));
    let acknowledged = f.state().uploaded;
    assert_eq!(acknowledged, f.state().stream.length);
    grow(&f, 3 * crate::engram_door::PAYLOAD_CAP / 2, t);
    f.fake.lose_next_admit_reply();
    assert!(f.backup.tick(&f.door(), t).is_err());
    t += 1000;
    assert_eq!(
        f.fake.stream(&f.head.reference(), STREAM).len() as u64,
        acknowledged + crate::engram_door::PAYLOAD_CAP as u64
    );
    (f, acknowledged, t)
}

#[test]
fn after_a_trim_a_lost_admit_reply_resumes_on_the_next_pass() {
    let (f, acknowledged, t) = lost_reply_above_a_floor();
    let floor = record(&f).committed_floor.unwrap();
    f.backup.tick(&f.door(), t).unwrap();
    assert!(f
        .backup
        .pause_status()
        .unwrap()
        .as_array()
        .unwrap()
        .is_empty());
    let state = f.state();
    assert_eq!(state.uploaded, state.stream.length);
    assert_eq!(
        f.fake.stream(&f.head.reference(), STREAM),
        f.stream_bytes(&state.stream)
    );
    // Only Engram's bytes beyond the acknowledged end were read back, from
    // above the floor; nothing asked for the trimmed bytes below it.
    let reads: Vec<u64> = f
        .fake
        .calls()
        .into_iter()
        .filter(|(op, _)| op == "session.read")
        .map(|(_, p)| p["fromOffset"].as_u64().unwrap())
        .collect();
    assert!(reads.contains(&acknowledged), "{reads:?}");
    assert!(reads.iter().all(|from| *from >= floor), "{reads:?}");
}

#[test]
fn after_a_trim_a_mismatching_inflight_suffix_stops_the_head_by_name() {
    let (f, acknowledged, t) = lost_reply_above_a_floor();
    let before = f.state();
    f.fake
        .damage_stream_at(&f.head.reference(), acknowledged + 10);
    let error = f.backup.tick(&f.door(), t).unwrap_err();
    assert!(
        error.to_string().contains("head_backup_stream_diverged"),
        "{error}"
    );
    let paused = f.backup.pause_status().unwrap();
    assert_eq!(paused[0]["code"], "head_backup_stream_diverged", "{paused}");
    assert_eq!(f.state().stream, before.stream);
    assert_eq!(
        f.backup.digests.base(&before.stream.path).unwrap(),
        acknowledged
    );
}
