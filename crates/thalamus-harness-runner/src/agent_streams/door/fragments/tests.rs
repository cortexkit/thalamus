use super::super::{Door, DoorError, FragmentCapability, SpawnIdentity, Transport};
use super::{FragmentReadability, FragmentReason};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

const SESSION: &str = "11111111111111111111111111111111";
const PART: &str = "33333333333333333333333333333333";

type Exchange = (&'static str, Value, Result<Value, DoorError>);

struct Script(Mutex<VecDeque<Exchange>>);

fn engram() -> SpawnIdentity {
    SpawnIdentity {
        incarnation: "test".into(),
        spawn: 1,
    }
}

#[async_trait::async_trait]
impl Transport for Script {
    fn fragment_capability(&self) -> FragmentCapability {
        FragmentCapability::Provided(engram())
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, DoorError> {
        let (want_method, want_params, reply) = self.0.lock().unwrap().pop_front().unwrap();
        assert_eq!((method, params), (want_method, want_params));
        reply
    }
}

#[tokio::test]
async fn fragment_calls_are_never_dispatched_for_a_replaced_spawn() {
    let door = Door::new(Arc::new(Script(Mutex::default())));
    let mut previous = engram();
    previous.spawn -= 1;
    for refusal in [
        door.fragments(&previous, Value::Null).await.unwrap_err(),
        door.fragment_read(&previous, SESSION, PART, 0, 3)
            .await
            .unwrap_err(),
        door.fragment_drop(&previous, SESSION, PART)
            .await
            .unwrap_err(),
        door.fragment_bind(&previous, SESSION, "inc_one", json!({}), 0)
            .await
            .unwrap_err(),
        door.fragment_delete(&previous, SESSION, "inc_one")
            .await
            .unwrap_err(),
    ] {
        assert_eq!(refusal.code, "unavailable");
    }
}

#[tokio::test]
async fn fragments_keep_the_opaque_cursor_and_recorded_row_shapes() {
    let bound = json!({
        "digest": "bef57ec7f53a6d40beb640a780a639c83bc29ac8a9816f1fc6c5c6dcd93c4721",
        "end": 6, "header": {"version": 1}, "held_since_ms": 110,
        "lifetime": "inc_one", "missing": {"from": 6, "to": 9},
        "part": PART, "readable": true, "reason": "unproven_gap",
        "sessionRef": SESSION, "start": 0
    });
    let unbound = json!({
        "digest": "3608bca1e44ea6c4d268eb6db02260269892c0b42b86bbf1e77a6fa16c3c9282",
        "end": 3, "header": null, "held_since_ms": 99, "lifetime": null,
        "missing": {"from": 3, "to": 7}, "part": "55555555555555555555555555555555",
        "readable": {"code": "not_bound"}, "reason": "unexplained_start_in_cloud",
        "sessionRef": "22222222222222222222222222222222", "start": 0
    });
    let mut unknown = bound.clone();
    unknown["readable"] = json!({"code": "deletion_unknown"});
    unknown["missing"]["to"] = Value::Null;
    unknown["held_since_ms"] = Value::Null;
    // A newer Backup and Restore can say more than this version knows.
    let mut newer = unbound.clone();
    newer["readable"] = json!({"code": "a_new_code"});
    newer["reason"] = json!("a_new_reason");
    let cursor = json!({"opaque": [7, "resume here"]});
    let script = Arc::new(Script(Mutex::new(VecDeque::from([
        (
            "session.fragments",
            json!({"after": null}),
            Ok(json!({"rows": [], "nextAfter": cursor})),
        ),
        (
            "session.fragments",
            json!({"after": cursor}),
            Ok(json!({"rows": [bound, unbound, unknown, newer], "nextAfter": null})),
        ),
    ]))));
    let door = Door::new(script.clone());
    let empty = door.fragments(&engram(), Value::Null).await.unwrap();
    assert!(empty.rows.is_empty());
    let last = door.fragments(&engram(), empty.next_after).await.unwrap();
    assert_eq!(last.next_after, Value::Null);
    let [bound, unbound, unknown, newer] = last.rows.as_slice() else {
        panic!("expected four rows")
    };
    assert_eq!(newer.readable.refusal(), Some("a_new_code"));
    assert_eq!(newer.reason, FragmentReason::Other);
    assert_eq!(bound.session_ref, SESSION);
    assert_eq!(bound.part, PART);
    assert_eq!((bound.start, bound.end), (0, 6));
    assert_eq!(bound.header.as_ref().unwrap()["version"], 1);
    assert_eq!(bound.lifetime.as_deref(), Some("inc_one"));
    assert_eq!(bound.readable, FragmentReadability::Readable);
    assert_eq!(bound.reason, FragmentReason::UnprovenGap);
    assert_eq!(bound.held_since_ms, Some(110));
    assert_eq!((bound.missing.from, bound.missing.to), (6, Some(9)));
    assert_eq!(unbound.readable, FragmentReadability::NotBound);
    assert_eq!(unbound.reason, FragmentReason::UnexplainedStartInCloud);
    assert!(unbound.lifetime.is_none() && unbound.header.is_none());
    assert_eq!(unknown.readable, FragmentReadability::DeletionUnknown);
    assert!(unknown.held_since_ms.is_none() && unknown.missing.to.is_none());
    assert!(script.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn fragment_reads_and_drop_keep_the_recorded_calls_and_refusals() {
    let read =
        |from, limit| json!({"sessionRef": SESSION, "part": PART, "start": from, "limit": limit});
    let script = Arc::new(Script(Mutex::new(VecDeque::from([
        (
            "session.fragment_read",
            read(0, 3),
            Ok(json!({"bytes":"616263", "fromOffset":0, "endOffset":3, "streamEnd":6})),
        ),
        (
            "session.fragment_read",
            read(3, 50),
            Ok(json!({"bytes":"646566", "fromOffset":3, "endOffset":6, "streamEnd":6})),
        ),
        (
            "session.fragment_read",
            read(0, 3),
            Err(DoorError::new("not_bound", "not_bound")),
        ),
        (
            "session.fragment_read",
            read(0, 3),
            Err(DoorError::new("deletion_unknown", "deletion_unknown")),
        ),
        (
            "session.fragment_read",
            read(3, 3),
            Err(DoorError::new("fragment_gone", "fragment_gone")),
        ),
        (
            "session.fragment_read",
            read(7, 3),
            Err(DoorError {
                code: "offset_out_of_range".into(),
                message: "offset_out_of_range".into(),
                detail: Some(json!({"streamEnd":6})),
            }),
        ),
        (
            "session.fragment_drop",
            json!({"sessionRef": SESSION, "part": PART}),
            Ok(json!({"dropped": true})),
        ),
        (
            "session.fragment_drop",
            json!({"sessionRef": SESSION, "part": PART}),
            Ok(json!({"dropped": false})),
        ),
    ]))));
    let door = Door::new(script.clone());
    let first = door
        .fragment_read(&engram(), SESSION, PART, 0, 3)
        .await
        .unwrap();
    assert_eq!(
        (first.from_offset, first.end_offset, first.stream_end),
        (0, 3, 6)
    );
    assert_eq!(first.bytes, b"abc");
    let last = door
        .fragment_read(&engram(), SESSION, PART, 3, 50)
        .await
        .unwrap();
    assert_eq!(
        (last.from_offset, last.end_offset, last.stream_end),
        (3, 6, 6)
    );
    assert_eq!(last.bytes, b"def");
    for (from, code) in [
        (0, "not_bound"),
        (0, "deletion_unknown"),
        (3, "fragment_gone"),
        (7, "offset_out_of_range"),
    ] {
        let error = door
            .fragment_read(&engram(), SESSION, PART, from, 3)
            .await
            .unwrap_err();
        assert_eq!(error.code, code);
        assert_eq!(error.message, code);
        if code == "offset_out_of_range" {
            assert_eq!(error.detail_u64("streamEnd"), Some(6));
        }
    }
    assert!(door.fragment_drop(&engram(), SESSION, PART).await.unwrap());
    assert!(!door.fragment_drop(&engram(), SESSION, PART).await.unwrap());
    assert!(script.0.lock().unwrap().is_empty());
}
