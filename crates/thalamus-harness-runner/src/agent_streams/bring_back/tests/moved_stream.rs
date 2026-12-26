//! The backup stream of a chat that was moved between computers once, and whose computer was
//! lost after that.
use super::*;
use crate::agent_streams::frame::{encode, Kind};
use crate::agent_streams::producer::{Head, Heads};

const LINE: &[u8] = b"{\"next\":1}\n";
const LATER: &[u8] = b"{\"next\":2}\n";

impl Rig {
    fn append(&self, name: &str, line: &[u8]) {
        let mut whole = std::fs::read(self.file(name)).unwrap();
        whole.extend_from_slice(line);
        std::fs::write(self.file(name), whole).unwrap();
    }

    async fn head(&self, name: &str) -> Head {
        let heads = RunnerHeads::new(self.f.store.clone(), &self.f.runner);
        let heads = heads.heads().await.unwrap();
        let mut heads = heads.into_iter();
        heads.find(|h| h.session_ref == reference(name)).unwrap()
    }
}

/// Until Engram on the new computer covers the stream, the chat's first fill counts as
/// unfinished. A move waits for it, and a stop in the middle doesn't end the chat's backup.
#[tokio::test]
async fn a_moved_chats_stream_goes_on_after_a_stop_in_its_first_fill() {
    let mut rig = Rig::streaming(&["a"]).await;
    rig.arrived_once("a");
    rig.lose(&["a"]);
    assert_eq!(rig.work(&rig.worker()).await, None);
    let (floor, mut whole) = rig.door.stream(&reference("a"));

    let mut producer = rig.producer(true);
    let unfinished = |producer: &Driver| {
        let cursor = producer.cursors().load(&reference("a")).unwrap().unwrap();
        cursor.first_fill_end.is_none()
    };
    for _ in 0..10 {
        if unfinished(&producer) {
            break;
        }
        producer.round().await;
    }
    assert!(unfinished(&producer), "the new computer holds nothing yet");
    let asked = producer.request_cover(rig.head("a").await);
    assert_eq!(asked.await.unwrap().unwrap_err().code, "stream_not_ready");
    drop(producer);

    rig.append("a", LINE);
    let mut producer = rig.producer(false);
    producer.settle().await;
    whole.extend(encode(Kind::FileAppend, LINE));
    assert_eq!(rig.streams(&["a"]), [(floor, whole)]);
    assert!(!unfinished(&producer));
    assert_eq!(producer.stopped(&reference("a")), None);
}

/// A cursor from before the move may end below what Engram holds. Nothing is sent from there,
/// not even in vain.
#[tokio::test]
async fn a_moved_chats_old_cursor_is_compared_before_anything_is_sent() {
    let rig = Rig::streaming(&["a"]).await;
    rig.arrived_once("a");
    let session = reference("a");
    let mut producer = rig.producer(false);
    producer.settle().await;
    let mut old = producer.cursors().load(&session).unwrap().unwrap();
    old.first_fill_end = None;
    rig.append("a", LINE);
    producer.settle().await;
    let (floor, mut whole) = rig.door.stream(&session);
    assert!(floor + whole.len() as u64 > old.end);
    producer.cursors().reset(&old, &[]).unwrap();
    rig.f
        .store
        .with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE harness_runner_move_stream SET first_fill_end=NULL WHERE session_ref=?1",
                [&session],
            )
        })
        .unwrap();
    let stored = producer.cursors().load(&session).unwrap().unwrap();
    assert_eq!((stored.end, stored.first_fill_end), (old.end, None));
    drop(producer);

    rig.append("a", LATER);
    let admits = rig.door.calls("session.admit");
    let mut producer = rig.producer(false);
    producer.settle().await;
    whole.extend(encode(Kind::FileAppend, LATER));
    assert_eq!(rig.streams(&["a"]), [(floor, whole)]);
    assert_eq!(rig.door.calls("session.admit"), admits + 1);
    assert_eq!(producer.stopped(&session), None);
}
