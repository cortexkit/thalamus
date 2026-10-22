//! Background backup reads Engram's position with `session.offsets` and never
//! waits on an upload. These tests hold Engram's cloud writer back to show
//! that a batch not yet in the cloud keeps its spool bytes and holds the
//! head's next batch, and that only the confirmed prefix is ever freed.
use super::*;

/// Append `count` bytes of `byte` to the head's native Pi session file.
fn grow(f: &Fixture, byte: u8, count: usize) {
    fs::OpenOptions::new()
        .append(true)
        .open(f.pi_file())
        .unwrap()
        .write_all(&vec![byte; count])
        .unwrap();
}

/// Bytes the head's spool still keeps on disk.
fn kept(f: &Fixture) -> u64 {
    f.backup.digests.disk_bytes(&f.state().stream.path).unwrap()
}

fn cloud(f: &Fixture) -> u64 {
    f.fake.cloud(&f.head.reference(), STREAM)
}

/// More than one payload, so the batch is due for admission at once.
const BATCH: usize = 1_200_000;

#[test]
fn background_passes_never_call_session_cover() {
    for harness in ["opencode", "pi"] {
        let mut f = Fixture::new(harness);
        if harness == "pi" {
            grow(&f, b'p', BATCH);
        }
        f.tick(0);
        f.tick(BACKSTOP_SECONDS);
        if harness == "pi" {
            grow(&f, b'q', BATCH);
        } else {
            f.database()
                .execute(
                    "UPDATE message SET data='changed',time_updated=2 WHERE id='msg-head'",
                    [],
                )
                .unwrap();
        }
        f.tick(BACKSTOP_SECONDS + 60);
        f.tick(2 * BACKSTOP_SECONDS + 60);
        assert_eq!(
            f.fake.method_count("session.cover"),
            0,
            "{harness}: a background pass waited on Engram's upload"
        );
        assert!(f.fake.method_count("session.offsets") > 0, "{harness}");
        assert!(f.fake.method_count("session.admit") > 0, "{harness}");
        assert_eq!(
            f.fake.stream(&f.head.reference(), STREAM),
            f.stream_bytes(&f.state().stream),
            "{harness}: Engram does not hold every backed-up byte"
        );
    }
}

#[test]
fn batch_not_yet_in_the_cloud_keeps_its_bytes_and_holds_the_next_batch() {
    let mut f = Fixture::new("pi");
    f.fake.hold_cloud(Some(0));
    grow(&f, b'p', BATCH);
    f.tick(0);
    let first = f.state();
    assert_eq!(first.uploaded, first.stream.length);
    assert_eq!(
        f.fake.stream(&f.head.reference(), STREAM).len() as u64,
        first.stream.length,
        "the first batch was not admitted"
    );
    assert_eq!(cloud(&f), 0);
    assert_eq!(
        kept(&f),
        first.stream.length,
        "spool bytes were freed before the cloud held them"
    );

    // Engram holds the batch but has not uploaded it: the next pass frees
    // nothing and produces no new batch, and that is not a failure.
    grow(&f, b'q', BATCH);
    f.tick(60);
    assert_eq!(f.state().stream, first.stream, "next batch started early");
    assert_eq!(kept(&f), first.stream.length);
    assert_eq!(
        f.fake.stream(&f.head.reference(), STREAM).len() as u64,
        first.stream.length
    );
    assert_eq!(f.backup.paused(&f.head.reference()).unwrap(), None);
    assert_eq!(f.backup.runtime.lock().unwrap().notices.len(), 0);

    // Once the cloud holds the whole batch, the pass frees exactly that
    // much and goes on to the next batch, which then waits for the cloud.
    f.fake.hold_cloud(Some(first.stream.length));
    f.tick(120);
    let second = f.state();
    assert_eq!(cloud(&f), first.stream.length);
    assert!(second.stream.length > first.stream.length);
    assert_eq!(
        kept(&f),
        second.stream.length - cloud(&f),
        "freed spool bytes differ from Engram's cloud offset"
    );
    assert_eq!(
        f.fake.stream(&f.head.reference(), STREAM),
        f.stream_bytes(&second.stream)
    );
    assert_eq!(f.fake.method_count("session.cover"), 0);
}

#[test]
fn partial_cloud_copy_frees_only_the_confirmed_prefix() {
    let mut f = Fixture::new("pi");
    f.fake.hold_cloud(Some(0));
    grow(&f, b'p', BATCH);
    f.tick(0);
    let first = f.state();
    // Part way into a spool chunk, so the kept chunk is split exactly there.
    let partial = 300_001;
    assert!(partial < first.stream.length);
    f.fake.hold_cloud(Some(partial));
    grow(&f, b'q', BATCH);
    f.tick(60);
    assert_eq!(cloud(&f), partial);
    assert_eq!(
        kept(&f),
        first.stream.length - partial,
        "spool kept a different amount than the unconfirmed suffix"
    );
    assert_eq!(f.state().stream, first.stream, "next batch started early");
    // The kept suffix is still the stream Engram holds.
    assert_eq!(
        f.fake.stream(&f.head.reference(), STREAM),
        f.stream_bytes(&first.stream)
    );

    f.fake.hold_cloud(Some(first.stream.length));
    f.tick(120);
    assert_eq!(cloud(&f), first.stream.length);
    assert!(f.state().stream.length > first.stream.length);
    assert_eq!(kept(&f), f.state().stream.length - first.stream.length);
}

#[test]
fn a_move_still_waits_for_session_cover() {
    let mut f = Fixture::new("pi");
    f.pi_file();
    // A small batch waits for the backstop, so the move finds it unsent.
    f.tick(0);
    assert!(f.state().stream.length > f.state().uploaded);
    f.fake.hold_cloud(Some(0));
    let door = f.door();
    let prepare = request("agent_data.prepare", &f.head);
    f.backup
        .dispatch(&mut f.ledger, &prepare, &door, |l, d| {
            l.agent_data(&prepare, &Idle, d)
        })
        .unwrap();
    assert!(
        f.fake.method_count("session.cover") > 0,
        "a move completed without confirming cloud coverage"
    );
    let remote = f.fake.stream(&f.head.reference(), STREAM).len() as u64;
    assert!(remote > 0);
    assert_eq!(cloud(&f), remote);
}
