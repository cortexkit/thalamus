use super::*;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use thalamus_harness::agent_data::DigestWriter;

use thalamus_harness::agent_data::allocation_probe::{AllocationProbe, MeasuredAllocator};
#[global_allocator]
static ALLOCATOR: MeasuredAllocator = MeasuredAllocator;

#[derive(Default)]
pub(crate) struct FakeDoor {
    state: Mutex<State>,
}
#[derive(Default)]
struct State {
    streams: BTreeMap<(String, String), Vec<u8>>,
    cloud: BTreeMap<(String, String), u64>,
    cuts: BTreeMap<(String, String, String), (u64, String)>,
    calls: Vec<(String, Value)>,
    lag: bool,
    /// Stands in for Engram's background cloud writer falling behind: while
    /// set, `session.offsets` reports at most this many bytes in the cloud.
    cloud_hold: Option<u64>,
    corrupt_digest: bool,
    /// `session.digest` reports a digest its bytes do not have.
    misreport_stream_digest: bool,
    lost_admit_reply: bool,
    mismatched_admit_reply: bool,
    /// How `session.checkpoint` and `session.trim` behave.
    trimming: Trimming,
    /// Every offset where an admitted record starts or ends.
    records: BTreeMap<(String, String), std::collections::BTreeSet<u64>>,
    checkpoints: BTreeMap<(String, String), BTreeMap<u64, u64>>,
    requested_floor: BTreeMap<(String, String), u64>,
    committed_floor: BTreeMap<(String, String), u64>,
    /// A refusal every call of this method returns while set.
    refuse: Option<(String, String)>,
}
/// The fake plane's trimming support, as Engram's free probe reports it.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Trimming {
    /// A door that predates the retention calls.
    #[default]
    Unwired,
    /// The plane answers `unavailable`.
    Unavailable,
    /// The plane answers `plane_version_unsupported`.
    Off,
    /// The plane checks checkpoints and trims.
    On,
}
#[derive(Clone)]
pub(crate) struct FakeClient {
    pub(crate) door: Arc<FakeDoor>,
    pub(crate) principal: String,
}
impl FakeDoor {
    pub(crate) fn reset_stream(&self, reference: &str) {
        let mut state = self.state.lock().unwrap();
        state.streams.remove(&(reference.into(), STREAM.into()));
        state.cloud.remove(&(reference.into(), STREAM.into()));
    }
    pub(crate) fn damage_stream_prefix(&self, reference: &str) {
        self.state
            .lock()
            .unwrap()
            .streams
            .get_mut(&(reference.into(), STREAM.into()))
            .unwrap()[0] ^= 1;
    }
    /// Flip one byte Engram holds, as another writer's bytes would differ.
    pub(crate) fn damage_stream_at(&self, reference: &str, offset: u64) {
        self.state
            .lock()
            .unwrap()
            .streams
            .get_mut(&(reference.into(), STREAM.into()))
            .unwrap()[offset as usize] ^= 1;
    }
    pub(crate) fn handoff_complete(&self) {
        self.state.lock().unwrap().cuts.clear();
    }
    pub(crate) fn client(self: &Arc<Self>) -> FakeClient {
        FakeClient {
            door: self.clone(),
            principal: STREAM.into(),
        }
    }
    // The fake orchestrator publishes a verified manifest only after cloud coverage.
    // Participants have no cut operation on their client.
    pub(crate) fn publish(&self, cut: &str) {
        let mut state = self.state.lock().unwrap();
        for ((session, principal), bytes) in state.streams.clone() {
            assert_eq!(
                state.cloud.get(&(session.clone(), principal.clone())),
                Some(&(bytes.len() as u64))
            );
            state.cuts.insert(
                (cut.into(), session, principal),
                (bytes.len() as u64, digest(&bytes)),
            );
        }
    }
    pub(crate) fn lag(&self, lag: bool) {
        self.state.lock().unwrap().lag = lag;
    }
    /// Let Engram's cloud writer reach at most `hold` bytes of any stream, or
    /// with `None` let it catch up with everything Engram holds.
    pub(crate) fn hold_cloud(&self, hold: Option<u64>) {
        self.state.lock().unwrap().cloud_hold = hold;
    }
    pub(crate) fn cloud(&self, session: &str, principal: &str) -> u64 {
        self.state
            .lock()
            .unwrap()
            .cloud
            .get(&(session.into(), principal.into()))
            .copied()
            .unwrap_or(0)
    }
    /// How many times each session-door method has been called so far.
    pub(crate) fn method_count(&self, method: &str) -> usize {
        self.state
            .lock()
            .unwrap()
            .calls
            .iter()
            .filter(|(called, _)| called == method)
            .count()
    }
    pub(crate) fn lose_next_admit_reply(&self) {
        self.state.lock().unwrap().lost_admit_reply = true;
    }
    pub(crate) fn corrupt_digest(&self) {
        self.state.lock().unwrap().corrupt_digest = true;
    }
    /// Make `session.digest` report a digest Engram's bytes do not have.
    pub(crate) fn misreport_stream_digest(&self) {
        self.state.lock().unwrap().misreport_stream_digest = true;
    }
    pub(crate) fn stream(&self, session: &str, principal: &str) -> Vec<u8> {
        self.state
            .lock()
            .unwrap()
            .streams
            .get(&(session.into(), principal.into()))
            .cloned()
            .unwrap_or_default()
    }
    pub(crate) fn calls(&self) -> Vec<(String, Value)> {
        self.state.lock().unwrap().calls.clone()
    }
    pub(crate) fn set_trimming(&self, trimming: Trimming) {
        self.state.lock().unwrap().trimming = trimming;
    }
    /// Make every call of `method` refuse with `code` (or stop with `None`).
    pub(crate) fn refuse(&self, refusal: Option<(&str, &str)>) {
        self.state.lock().unwrap().refuse = refusal.map(|(m, c)| (m.into(), c.into()));
    }
    pub(crate) fn checkpoints(&self, session: &str) -> Vec<(u64, u64)> {
        self.state
            .lock()
            .unwrap()
            .checkpoints
            .get(&(session.into(), STREAM.into()))
            .map(|c| c.iter().map(|(s, e)| (*s, *e)).collect())
            .unwrap_or_default()
    }
    /// The requested and the committed floor of a stream.
    pub(crate) fn floors(&self, session: &str) -> (u64, u64) {
        let state = self.state.lock().unwrap();
        let key = (session.to_owned(), STREAM.to_owned());
        (
            state.requested_floor.get(&key).copied().unwrap_or(0),
            state.committed_floor.get(&key).copied().unwrap_or(0),
        )
    }
    /// Commit a floor directly, as if a trim had been folded earlier.
    pub(crate) fn commit_floor(&self, session: &str, floor: u64) {
        let mut state = self.state.lock().unwrap();
        let key = (session.to_owned(), STREAM.to_owned());
        state.requested_floor.insert(key.clone(), floor);
        state.committed_floor.insert(key, floor);
    }
}
/// A refusal carrying Engram's `detail`, as a module error frame does.
fn refused_with(code: &str, detail: Value) -> DoorError {
    DoorError {
        code: code.into(),
        expected_offset: None,
        cause: Some(Box::new(DoorCause {
            kind: CauseKind::ModuleError,
            code: code.into(),
            route_open_code: None,
            outcome: None,
            message: None,
            detail: Some(detail),
            text: code.into(),
            elapsed_ms: 0,
        })),
    }
}
fn refused(code: &str) -> DoorError {
    DoorError {
        code: code.into(),
        expected_offset: None,
        cause: None,
    }
}
impl Client for FakeClient {
    fn call(&self, method: &str, params: Value) -> Result<Value, DoorError> {
        if !self.principal.starts_with("reserved:") || method.starts_with("cut.") {
            return Err(refused("caller_forbidden"));
        }
        if self.principal.len() > 64 {
            return Err(refused("stream_label_too_long"));
        }
        let session = params["sessionRef"]
            .as_str()
            .ok_or_else(|| refused("invalid_request"))?;
        let key = (session.to_owned(), self.principal.clone());
        let mut state = self.door.state.lock().unwrap();
        state.calls.push((method.into(), params.clone()));
        if let Some((refused_method, code)) = &state.refuse {
            if refused_method == method {
                return Err(refused(code));
            }
        }
        match method {
            "session.admit" => {
                let bytes = unhex(
                    params["bytes"]
                        .as_str()
                        .ok_or_else(|| refused("invalid_request"))?,
                )
                .map_err(|_| refused("invalid_request"))?;
                // Hard-code Engram's 1 MiB limit here rather than using PAYLOAD_CAP, so a wrong
                // adapter cap is refused by this fake instead of silently agreeing with it.
                if bytes.len() > 1_048_576 {
                    return Err(refused("record_too_large"));
                }
                if state
                    .cuts
                    .keys()
                    .any(|(_, container, _)| container == session)
                {
                    return Err(refused("cut_pending_handoff"));
                }
                let stream = state.streams.entry(key.clone()).or_default();
                if params["fromOffset"].as_u64() != Some(stream.len() as u64) {
                    return Err(DoorError {
                        code: "offset_mismatch".into(),
                        expected_offset: Some(stream.len() as u64),
                        cause: None,
                    });
                }
                let start = stream.len() as u64;
                stream.extend(bytes);
                let end = stream.len() as u64;
                let records = state.records.entry(key.clone()).or_default();
                records.insert(start);
                records.insert(end);
                if std::mem::take(&mut state.lost_admit_reply) {
                    return Err(refused("unavailable"));
                }
                if std::mem::take(&mut state.mismatched_admit_reply) {
                    return Err(DoorError {
                        code: "offset_mismatch".into(),
                        expected_offset: Some(end),
                        cause: None,
                    });
                }
                Ok(
                    json!({"durableOffset":end,"cloudOffset":state.cloud.get(&key).copied().unwrap_or(0)}),
                )
            }
            "session.checkpoint" | "session.trim" => {
                match state.trimming {
                    Trimming::Unwired => return Err(refused("invalid_request")),
                    Trimming::Unavailable => return Err(refused("unavailable")),
                    Trimming::Off => return Err(refused("plane_version_unsupported")),
                    Trimming::On => {}
                }
                let durable = state.streams.get(&key).map_or(0, |b| b.len() as u64);
                let committed = state.committed_floor.get(&key).copied().unwrap_or(0);
                if method == "session.checkpoint" {
                    let start = params["start"]
                        .as_u64()
                        .ok_or_else(|| refused("invalid_request"))?;
                    let end = params["end"]
                        .as_u64()
                        .ok_or_else(|| refused("invalid_request"))?;
                    let records = state.records.get(&key).cloned().unwrap_or_default();
                    if start >= end
                        || end > durable
                        || start < committed
                        || !records.contains(&start)
                        || !records.contains(&end)
                    {
                        return Err(refused("checkpoint_invalid_offsets"));
                    }
                    let spans = state.checkpoints.entry(key.clone()).or_default();
                    let kept = spans.entry(start).or_insert(end);
                    *kept = (*kept).max(end);
                    return Ok(json!({"start":start,"end":*kept}));
                }
                let floor = params["floor"]
                    .as_u64()
                    .ok_or_else(|| refused("invalid_request"))?;
                let Some(end) = state
                    .checkpoints
                    .get(&key)
                    .and_then(|spans| spans.get(&floor))
                    .copied()
                else {
                    return Err(refused("trim_checkpoint_unknown"));
                };
                if state
                    .cuts
                    .keys()
                    .any(|(_, container, _)| container == session)
                {
                    return Err(refused("trim_cut_reserved"));
                }
                if state.cloud.get(&key).copied().unwrap_or(0) < end {
                    return Err(refused("trim_checkpoint_uncovered"));
                }
                let requested = state.requested_floor.entry(key.clone()).or_insert(0);
                *requested = (*requested).max(floor);
                let requested = *requested;
                Ok(json!({"requestedFloor":requested,"committedFloor":committed}))
            }
            "session.offsets" => {
                // A requested floor takes effect at a later fold; the fake
                // folds whenever positions are read.
                if let Some(requested) = state.requested_floor.get(&key).copied() {
                    state.committed_floor.insert(key.clone(), requested);
                }
                // Like Engram, an unknown session answers zeros, not a refusal.
                let end = state
                    .streams
                    .get(&key)
                    .map_or(0, |bytes| bytes.len() as u64);
                // Engram's writer uploads on its own schedule. Unless a test
                // holds it back, it has caught up by the time anyone reads.
                if !state.lag && state.streams.contains_key(&key) {
                    let reach = state.cloud_hold.map_or(end, |hold| hold.min(end));
                    let cloud = state.cloud.entry(key.clone()).or_insert(0);
                    *cloud = (*cloud).max(reach);
                }
                Ok(
                    json!({"durableOffset":end,"cloudOffset":state.cloud.get(&key).copied().unwrap_or(0)}),
                )
            }
            "session.cover" => {
                let end = state
                    .streams
                    .get(&key)
                    .ok_or_else(|| refused("not_found"))?
                    .len() as u64;
                if !state.lag {
                    state.cloud.insert(key.clone(), end);
                }
                Ok(
                    json!({"durableOffset":end,"cloudOffset":state.cloud.get(&key).copied().unwrap_or(0)}),
                )
            }
            "session.read" => {
                let bytes = state
                    .streams
                    .get(&key)
                    .ok_or_else(|| refused("not_found"))?;
                let cut = params.get("cutId").and_then(Value::as_str);
                let (end, hash) = if let Some(cut) = cut {
                    let (end, hash) = state
                        .cuts
                        .get(&(cut.into(), session.into(), self.principal.clone()))
                        .ok_or_else(|| refused("not_found"))?;
                    if state.cloud.get(&key).copied().unwrap_or(0) < *end {
                        return Err(refused("unavailable"));
                    }
                    (
                        *end,
                        Some(if state.corrupt_digest {
                            "0".repeat(64)
                        } else {
                            hash.clone()
                        }),
                    )
                } else {
                    (bytes.len() as u64, None)
                };
                let from = params["fromOffset"]
                    .as_u64()
                    .ok_or_else(|| refused("invalid_request"))?;
                let limit = params["limit"]
                    .as_u64()
                    .ok_or_else(|| refused("invalid_request"))?;
                if limit > 1_048_576 {
                    return Err(refused("record_too_large"));
                }
                if limit == 0 {
                    return Err(refused("invalid_request"));
                }
                if from > end {
                    return Err(refused_with(
                        "offset_out_of_range",
                        json!({"streamEnd":end}),
                    ));
                }
                let floor = state.committed_floor.get(&key).copied().unwrap_or(0);
                if from < floor {
                    return Err(refused_with("below_floor", json!({"floor":floor})));
                }
                // Short pages deliberately ignore record boundaries.
                let to = from.saturating_add(limit.min(1024 * 1024 + 3)).min(end);
                let mut reply = json!({"bytes":hex(&bytes[from as usize..to as usize]),"fromOffset":from,"endOffset":to,"streamEnd":end});
                if let Some(hash) = hash {
                    reply["digest"] = json!(hash);
                    // Cut-bound replies carry the committed floor and the hash
                    // state of the bytes below it.
                    let mut prefix = crate::stream_digest::State::default();
                    prefix.update(&bytes[..floor as usize]);
                    let (chaining, tail) = prefix.midstate();
                    reply["floor"] = json!(floor);
                    reply["midstate"] = json!({"chaining":chaining,"tail":tail});
                }
                Ok(reply)
            }
            "session.digest" => {
                // As Engram: the digest comes from the running-hash index, so
                // it exists only where an admitted record ends, at zero, and
                // at the committed floor.
                let bytes = state.streams.get(&key).cloned().unwrap_or_default();
                let durable = bytes.len() as u64;
                let floor = state.committed_floor.get(&key).copied().unwrap_or(0);
                let end = match params.get("end") {
                    None => durable,
                    Some(end) => end.as_u64().ok_or_else(|| refused("invalid_request"))?,
                };
                if end > durable {
                    return Err(refused_with(
                        "offset_out_of_range",
                        json!({"streamEnd":durable}),
                    ));
                }
                if end < floor {
                    return Err(refused_with("below_floor", json!({"floor":floor})));
                }
                let indexed = end == 0
                    || end == floor
                    || state
                        .records
                        .get(&key)
                        .is_some_and(|records| records.contains(&end));
                if !indexed {
                    return Err(refused("digest_unindexed"));
                }
                let mut prefix = crate::stream_digest::State::default();
                prefix.update(&bytes[..floor as usize]);
                let (chaining, tail) = prefix.midstate();
                Ok(json!({
                    "end": end,
                    "digest": if state.misreport_stream_digest {
                        "0".repeat(64)
                    } else {
                        digest(&bytes[..end as usize])
                    },
                    "floor": floor,
                    "midstate": {"chaining": chaining, "tail": tail},
                }))
            }
            _ => Err(refused("invalid_request")),
        }
    }
}
const CUT: &str = "0123456789abcdef0123456789abcdef";
const SESSION: &str = "abcdefabcdefabcdefabcdefabcdefab";
fn item(bytes: Vec<u8>) -> CutItem {
    CutItem {
        reference: Ref::new("pi-session", SESSION),
        session_ref: SESSION.into(),
        stream: STREAM.into(),
        format: FORMAT.into(),
        end_offset: bytes.len() as u64,
        digest: digest(&bytes),
        bytes,
    }
}
fn read(door: &dyn Door) -> Result<Vec<CutItem>, ErrorBody> {
    door.read(
        &CutId::new(CUT).unwrap(),
        &Refs::new(vec![Ref::new("pi-session", SESSION)]).unwrap(),
    )
}

#[test]
fn door_chunks_at_exact_cap_and_imports_the_sealed_range() {
    let fake = Arc::new(FakeDoor::default());
    let client = fake.client();
    let cap = PAYLOAD_CAP;
    assert_eq!(
        client
            .call(
                "session.admit",
                json!({"sessionRef":SESSION,"fromOffset":0,"bytes":hex(&vec![42; cap + 1])})
            )
            .unwrap_err()
            .code,
        "record_too_large"
    );
    assert!(fake.stream(SESSION, STREAM).is_empty());
    fake.state.lock().unwrap().calls.clear();
    let door = EngramDoor::new(client);
    let item = item(vec![42; 3 * cap]);
    door.admit(&item).unwrap();
    let chunks = fake
        .calls()
        .into_iter()
        .filter(|(op, _)| op == "session.admit")
        .map(|(_, p)| p)
        .collect::<Vec<_>>();
    assert_eq!(chunks.len(), 3);
    assert_eq!(
        chunks
            .iter()
            .map(|params| params["fromOffset"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [0, cap as u64, (2 * cap) as u64]
    );
    assert!(chunks
        .iter()
        .all(|params| params["bytes"].as_str().unwrap().len() == cap * 2));
    assert_eq!(fake.stream(SESSION, STREAM), item.bytes);
    fake.publish(CUT);
    // A later local tail must not leak into a read at the sealed move point.
    fake.state
        .lock()
        .unwrap()
        .streams
        .get_mut(&(SESSION.into(), STREAM.into()))
        .unwrap()
        .extend(b"later");
    let incoming = read(&door).unwrap().remove(0);
    assert_eq!(incoming.bytes, item.bytes);
    assert_eq!(incoming.digest, item.digest);
    let read_calls = fake
        .calls()
        .into_iter()
        .filter(|(op, params)| op == "session.read" && params["cutId"] == CUT)
        .map(|(_, params)| params)
        .collect::<Vec<_>>();
    assert_eq!(
        read_calls
            .iter()
            .map(|params| params["fromOffset"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [0, cap as u64, (2 * cap) as u64]
    );
    assert!(read_calls
        .iter()
        .all(|params| params["limit"].as_u64().unwrap() <= cap as u64));
    assert_eq!(
        fake.client()
            .call(
                "session.read",
                json!({"sessionRef":SESSION,"cutId":CUT,"fromOffset":0,"limit":cap + 1})
            )
            .unwrap_err()
            .code,
        "record_too_large"
    );
}

#[test]
fn door_refuses_digest_mismatch() {
    let fake = Arc::new(FakeDoor::default());
    let door = EngramDoor::new(fake.client());
    door.admit(&item(b"abc".to_vec())).unwrap();
    fake.publish(CUT);
    assert_eq!(
        read(&door).unwrap()[0].digest,
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    fake.corrupt_digest();
    assert_eq!(read(&door).unwrap_err().code, RefusalCode::DigestMismatch);
}

#[test]
fn door_enforces_attested_principal_and_own_stream() {
    let fake = Arc::new(FakeDoor::default());
    let direct = FakeClient {
        door: fake.clone(),
        principal: "direct".into(),
    };
    for method in ["session.admit", "session.read", "session.cover"] {
        assert_eq!(
            direct.call(method, json!({})).unwrap_err().code,
            "caller_forbidden"
        );
    }
    let client = fake.client();
    assert_eq!(
        client.call("cut.seal", json!({})).unwrap_err().code,
        "caller_forbidden"
    );
    let broca = FakeClient {
        door: fake.clone(),
        principal: "reserved:broca".into(),
    };
    broca
        .call(
            "session.admit",
            json!({"sessionRef":SESSION,"fromOffset":0,"bytes":"616263","stream":STREAM}),
        )
        .unwrap();
    assert!(fake.stream(SESSION, STREAM).is_empty());
    assert_eq!(fake.stream(SESSION, "reserved:broca"), b"abc");
    EngramDoor::new(client)
        .admit(&item(b"ours".to_vec()))
        .unwrap();
    assert_eq!(fake.stream(SESSION, "reserved:broca"), b"abc");
    assert_eq!(fake.stream(SESSION, STREAM), b"ours");
    assert!(fake
        .calls()
        .iter()
        .filter(|(_, p)| p["bytes"] == "6f757273")
        .all(|(_, p)| p.get("stream").is_none()));
}

#[test]
fn door_resumes_lost_admit_reply_without_duplicate_bytes() {
    let fake = Arc::new(FakeDoor::default());
    fake.state.lock().unwrap().lost_admit_reply = true;
    let door = EngramDoor::new(fake.client());
    let item = item(vec![13; 5 * PAYLOAD_CAP + 19]);
    assert_eq!(
        door.admit(&item).unwrap_err().code,
        RefusalCode::Unavailable
    );
    assert_eq!(fake.stream(SESSION, STREAM).len(), PAYLOAD_CAP);
    door.admit(&item).unwrap();
    assert_eq!(fake.stream(SESSION, STREAM), item.bytes);
    let offsets = fake
        .calls()
        .into_iter()
        .filter(|(op, _)| op == "session.admit")
        .map(|(_, params)| params["fromOffset"].as_u64().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        offsets,
        [
            0,
            PAYLOAD_CAP as u64,
            (2 * PAYLOAD_CAP) as u64,
            (3 * PAYLOAD_CAP) as u64,
            (4 * PAYLOAD_CAP) as u64,
            (5 * PAYLOAD_CAP) as u64
        ]
    );
    assert!(!fake.calls().iter().any(|(op, _)| op == "session.read"));
    fake.publish(CUT);
    assert_eq!(read(&door).unwrap()[0].bytes, item.bytes);
}

#[test]
fn door_verifies_baseline_and_refuses_an_advanced_durable_end() {
    let fake = Arc::new(FakeDoor::default());
    let door = EngramDoor::new(fake.client());
    door.cover(SESSION, STREAM, b"").unwrap();
    door.admit(&item(b"abc".to_vec())).unwrap();
    door.cover(SESSION, STREAM, b"abc").unwrap();
    assert_eq!(
        door.cover(SESSION, STREAM, b"def").unwrap_err().code,
        RefusalCode::DigestMismatch
    );
    assert_eq!(
        door.admit(&item(b"ab".to_vec())).unwrap_err().code,
        RefusalCode::DigestMismatch
    );
    assert_eq!(fake.stream(SESSION, STREAM), b"abc");
}

#[tokio::test]
async fn live_client_without_attestation_never_falls_back_to_direct() {
    let client = LiveClient::new("must-not-open.connection".into(), "/unused".into(), None);
    let code = tokio::task::spawn_blocking(move || {
        client
            .call("session.cover", json!({"sessionRef":SESSION}))
            .unwrap_err()
            .code
    })
    .await
    .unwrap();
    assert_eq!(code, "caller_forbidden");
}

#[test]
fn door_resumes_expected_offset_without_resending_prefix() {
    let fake = Arc::new(FakeDoor::default());
    // Model a transport retry whose append committed but whose original reply
    // was lost: Engram refuses that retry with the new durable end.
    fake.state.lock().unwrap().mismatched_admit_reply = true;
    let door = EngramDoor::new(fake.client());
    let item = item(vec![17; 5 * PAYLOAD_CAP + 37]);
    door.admit(&item).unwrap();
    let calls = fake.calls();
    let offsets = calls
        .iter()
        .filter(|(op, _)| op == "session.admit")
        .map(|(_, params)| params["fromOffset"].as_u64().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        offsets,
        (0..6).map(|i| (i * PAYLOAD_CAP) as u64).collect::<Vec<_>>()
    );
    assert_eq!(fake.stream(SESSION, STREAM), item.bytes);
    assert!(!calls.iter().any(|(op, _)| op == "session.read"));
}

#[test]
fn door_small_suffix_never_reads_or_resends_durable_prefix() {
    let fake = Arc::new(FakeDoor::default());
    let door = EngramDoor::new(fake.client());
    let mut bytes = vec![23; 5 * PAYLOAD_CAP];
    fake.state
        .lock()
        .unwrap()
        .streams
        .insert((SESSION.into(), STREAM.into()), bytes.clone());
    let prior_end = bytes.len() as u64;
    bytes.extend(b"tiny suffix");
    door.admit(&item(bytes.clone())).unwrap();
    let calls = fake.calls();
    assert_eq!(
        calls.iter().filter(|(op, _)| op == "session.read").count(),
        0,
        "suffix admission reread the durable prefix"
    );
    let admits = calls
        .iter()
        .filter(|(op, _)| op == "session.admit")
        .collect::<Vec<_>>();
    assert_eq!(
        admits.len(),
        1,
        "suffix admission resent the durable prefix"
    );
    assert_eq!(admits[0].1["fromOffset"], prior_end);
    assert_eq!(
        unhex(admits[0].1["bytes"].as_str().unwrap()).unwrap(),
        b"tiny suffix"
    );
    assert_eq!(fake.stream(SESSION, STREAM), bytes);
}

struct ScratchFile(std::path::PathBuf);
impl ScratchFile {
    fn new() -> (Self, std::fs::File) {
        let path = std::env::temp_dir().join(format!("harness-cut-{}", uuid::Uuid::new_v4()));
        let file = std::fs::OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        (Self(path), file)
    }
}
impl Drop for ScratchFile {
    fn drop(&mut self) {
        std::fs::remove_file(&self.0).unwrap();
    }
}

#[test]
fn door_streams_multichunk_cut_to_file_and_refuses_corrupt_digest() {
    let fake = Arc::new(FakeDoor::default());
    let door = EngramDoor::new(fake.client());
    let item = item(vec![31; 5 * PAYLOAD_CAP + 73]);
    door.admit(&item).unwrap();
    fake.publish(CUT);
    let (_scratch, mut file) = ScratchFile::new();
    let cut = CutId::new(CUT).unwrap();
    let range = door.read_to(SESSION, &cut, &mut file).unwrap();
    assert_eq!(range.end_offset, item.end_offset);
    assert_eq!(range.digest, item.digest);
    // Hash the file, not the source buffer, so a sink that silently discards
    // bytes cannot pass this assertion merely by hashing the network pages.
    use std::io::{Read, Seek};
    file.rewind().unwrap();
    let mut actual = DigestWriter::new(std::io::sink());
    let mut page = vec![0; PAYLOAD_CAP];
    loop {
        let n = file.read(&mut page).unwrap();
        if n == 0 {
            break;
        }
        actual.write_all(&page[..n]).unwrap();
    }
    assert_eq!(actual.finish().1, item.digest);
    fake.corrupt_digest();
    assert_eq!(
        door.read_to(SESSION, &cut, &mut file).err().unwrap().code,
        RefusalCode::DigestMismatch
    );
}

/// A fake that discards payloads rather than retaining a test-sized session log.
#[derive(Default)]
struct DiscardClient(Mutex<(u64, usize)>);
impl Client for DiscardClient {
    fn call(&self, method: &str, params: Value) -> Result<Value, DoorError> {
        let mut state = self.0.lock().unwrap();
        match method {
            "session.admit" => {
                assert_eq!(params["fromOffset"], state.0);
                let bytes = unhex(params["bytes"].as_str().unwrap()).unwrap();
                assert!(bytes.len() <= 1_048_576);
                state.0 += bytes.len() as u64;
                state.1 += 1;
            }
            "session.cover" | "session.offsets" => {}
            _ => panic!("unexpected operation {method}"),
        }
        Ok(json!({"durableOffset":state.0,"cloudOffset":state.0}))
    }
}

#[test]
fn door_file_backed_64_mib_source_uses_only_capped_reads() {
    use thalamus_harness::agent_data::FileSource;
    struct CappedSource {
        file: FileSource,
        read_bytes: std::cell::Cell<u64>,
        max_read: std::cell::Cell<usize>,
    }
    impl CutSource for CappedSource {
        fn len(&self) -> u64 {
            self.file.len()
        }
        fn digest(&self) -> &str {
            self.file.digest()
        }
        fn read_at(&self, offset: u64, buf: &mut [u8]) -> std::io::Result<usize> {
            assert!(
                buf.len() <= 1_048_576,
                "source buffer exceeds raw payload cap"
            );
            self.max_read.set(self.max_read.get().max(buf.len()));
            let n = self.file.read_at(offset, buf)?;
            self.read_bytes.set(self.read_bytes.get() + n as u64);
            Ok(n)
        }
    }
    let (_scratch, file) = ScratchFile::new();
    let mut writer = DigestWriter::new(file);
    let page = vec![47; 1_048_576];
    for _ in 0..64 {
        writer.write_all(&page).unwrap();
    }
    let (file, hash) = writer.finish();
    let source = CappedSource {
        file: FileSource::new(file, 64 * 1_048_576, hash).unwrap(),
        read_bytes: std::cell::Cell::new(0),
        max_read: std::cell::Cell::new(0),
    };
    let door = EngramDoor::new(DiscardClient::default());
    let probe = AllocationProbe::start();
    door.admit_source(SESSION, STREAM, &source).unwrap();
    let largest = probe.largest();
    drop(probe);
    // Hex encoding needs 2*cap bytes, and String growth may reserve up to 4*cap.
    assert!(
        largest <= 4 * PAYLOAD_CAP,
        "transfer allocated {largest} bytes at once"
    );
    assert_eq!(source.max_read.get(), 1_048_576);
    assert_eq!(source.read_bytes.get(), source.len());
    assert_eq!(*door.client.0.lock().unwrap(), (source.len(), 64));
}

#[test]
fn admit_refusal_codes_are_exact_and_unknown_codes_retry() {
    for code in [
        "lease_held_elsewhere",
        "container_handed_off",
        "cut_pending_handoff",
        "takeover_verification_failed",
        "lease_not_writable",
    ] {
        assert_eq!(
            stop_for_code(code),
            Some("head_backup_lease_refused"),
            "{code}"
        );
        assert!(
            refused(code)
                .participant()
                .message
                .contains("head_backup_lease_refused"),
            "{code}"
        );
    }
    for code in [
        "lease_required",
        "lease_acquiring",
        "lease_unavailable",
        "unavailable",
        "writer_fold_failed",
        "cloud_unreachable",
        "unknown_future_code",
        "release_notes",
    ] {
        assert_eq!(stop_for_code(code), None, "{code}");
        assert!(
            !refused(code)
                .participant()
                .message
                .contains("head_backup_lease_refused"),
            "{code}"
        );
    }
    assert_eq!(
        stop_for_code("offset_mismatch"),
        Some("head_backup_stream_diverged")
    );
    assert_eq!(stop_for_code("taken_over"), Some("head_backup_taken_over"));
}

#[test]
fn floor_read_starts_at_the_committed_floor_and_checks_the_whole_stream_digest() {
    // Floors on and off a 64-byte block boundary.
    for floor in [PAYLOAD_CAP as u64 + 5, 2 * PAYLOAD_CAP as u64] {
        let fake = Arc::new(FakeDoor::default());
        let door = EngramDoor::new(fake.client());
        let bytes: Vec<u8> = (0..3 * PAYLOAD_CAP + 77).map(|i| (i % 251) as u8).collect();
        door.admit(&item(bytes.clone())).unwrap();
        fake.publish(CUT);
        fake.commit_floor(SESSION, floor);
        let mut sink = Vec::new();
        let range = door
            .read_cut_from_floor(SESSION, &CutId::new(CUT).unwrap(), &mut sink)
            .unwrap();
        assert_eq!(range.floor, floor);
        assert_eq!(range.end_offset, bytes.len() as u64);
        assert_eq!(sink, bytes[floor as usize..]);
        assert_eq!(range.digest, digest(&bytes));
        let state =
            crate::stream_digest::State::load(range.hash_state.as_deref().unwrap()).unwrap();
        assert_eq!(state.len(), bytes.len() as u64);
        assert_eq!(state.hex(), digest(&bytes));
        let starts: Vec<u64> = fake
            .calls()
            .into_iter()
            .filter(|(op, _)| op == "session.read")
            .map(|(_, p)| p["fromOffset"].as_u64().unwrap())
            .collect();
        // The first read from zero is refused below the floor; the read then
        // starts at the floor the refusal names.
        assert_eq!(starts[0], 0);
        assert_eq!(starts[1], floor);
        // A sealed digest the bytes from the floor do not finish is refused.
        fake.corrupt_digest();
        assert_eq!(
            door.read_cut_from_floor(SESSION, &CutId::new(CUT).unwrap(), &mut Vec::new())
                .unwrap_err()
                .code,
            RefusalCode::DigestMismatch
        );
    }
}

#[test]
fn untrimmed_cut_read_reports_floor_zero_and_hashes_from_the_start() {
    let fake = Arc::new(FakeDoor::default());
    let door = EngramDoor::new(fake.client());
    door.admit(&item(b"abcdef".to_vec())).unwrap();
    fake.publish(CUT);
    let mut sink = Vec::new();
    let range = door
        .read_cut_from_floor(SESSION, &CutId::new(CUT).unwrap(), &mut sink)
        .unwrap();
    assert_eq!((range.floor, sink.as_slice()), (0, b"abcdef".as_slice()));
    assert!(range.hash_state.is_none());
    assert_eq!(range.digest, digest(b"abcdef"));
}

#[test]
fn whole_stream_readers_refuse_a_trimmed_stream_by_name() {
    let fake = Arc::new(FakeDoor::default());
    let door = EngramDoor::new(fake.client());
    let bytes = vec![7; 300];
    door.admit(&item(bytes.clone())).unwrap();
    fake.publish(CUT);
    fake.commit_floor(SESSION, 100);
    // A cut read whose caller hashes from byte zero cannot take the bytes
    // from the floor.
    let error = door
        .read_to(SESSION, &CutId::new(CUT).unwrap(), &mut Vec::new())
        .unwrap_err();
    assert!(
        error.message.starts_with(STREAM_TRIMMED),
        "{}",
        error.message
    );
    // An unbound read carries no digest or midstate to check from the floor.
    let error = door.read_current_to(SESSION, &mut Vec::new()).unwrap_err();
    assert!(
        error.message.starts_with(FLOOR_UNVERIFIABLE),
        "{}",
        error.message
    );
    let hash = digest(&bytes);
    let source = MemorySource::new(&bytes, &hash);
    let error = door.verify_source(SESSION, STREAM, &source).unwrap_err();
    assert!(
        error.message.starts_with(FLOOR_UNVERIFIABLE),
        "{}",
        error.message
    );
}

struct BelowFloorClient(Value);
impl Client for BelowFloorClient {
    fn call(&self, _: &str, _: Value) -> Result<Value, DoorError> {
        Err(refused_with("below_floor", self.0.clone()))
    }
}

#[test]
fn below_floor_reads_the_floor_from_detail_floor_only() {
    for detail in [
        json!({}),
        json!({"committedFloor": 5}),
        json!({"floor": "5"}),
    ] {
        let door = EngramDoor::new(BelowFloorClient(detail));
        let error = door
            .read_cut_from_floor(SESSION, &CutId::new(CUT).unwrap(), &mut Vec::new())
            .unwrap_err();
        assert!(error.message.contains("detail.floor"), "{}", error.message);
    }
    // A floor that does not move the read forward is refused, not looped on.
    let door = EngramDoor::new(BelowFloorClient(json!({"floor": 0})));
    let error = door
        .read_cut_from_floor(SESSION, &CutId::new(CUT).unwrap(), &mut Vec::new())
        .unwrap_err();
    assert!(
        error.message.contains("without a higher floor"),
        "{}",
        error.message
    );
}

#[test]
fn retention_refusals_map_to_stop_retry_or_unsupported() {
    for code in [
        "invalid_request",
        "caller_forbidden",
        "stream_label_too_long",
        "checkpoint_invalid_offsets",
        "checkpoint_unindexed",
        "trim_checkpoint_unknown",
        "container_handed_off",
    ] {
        assert_eq!(retention_class(code), Retention::Stop, "{code}");
    }
    for code in [
        "unavailable",
        "trim_cut_reserved",
        "trim_checkpoint_uncovered",
        "cut_pending_handoff",
        "lease_not_active",
        "trim_unavailable_legacy",
        "door_connect_failed",
        "something_new",
    ] {
        assert_eq!(retention_class(code), Retention::Retry, "{code}");
    }
    assert_eq!(
        retention_class("plane_version_unsupported"),
        Retention::Unsupported
    );
    // A reply error member collapses its decision to `unavailable`; the
    // retention mapping reads Engram's own code from the cause instead.
    let collapsed = DoorError {
        code: "unavailable".into(),
        expected_offset: None,
        cause: refused_with("container_handed_off", json!({})).cause,
    };
    assert_eq!(
        retention_code(&retention_error(collapsed)),
        Some("container_handed_off")
    );
    assert_eq!(
        retention_code(&retention_error(refused("trim_cut_reserved"))),
        Some("trim_cut_reserved")
    );
    assert_eq!(retention_code(&unavailable("anything else")), None);
}

#[test]
fn checkpoint_and_trim_calls_carry_the_documented_shapes() {
    let fake = Arc::new(FakeDoor::default());
    fake.set_trimming(Trimming::On);
    let door = EngramDoor::new(fake.client());
    door.admit(&item(vec![1; 200])).unwrap();
    assert_eq!(door.checkpoint(SESSION, 0, 200).unwrap(), (0, 200));
    assert_eq!(door.trim(SESSION, 0).unwrap(), (0, 0));
    let calls = fake.calls();
    let checkpoint = calls
        .iter()
        .find(|(op, _)| op == "session.checkpoint")
        .unwrap();
    assert_eq!(
        checkpoint.1,
        json!({"sessionRef":SESSION,"start":0,"end":200})
    );
    let trim = calls.iter().find(|(op, _)| op == "session.trim").unwrap();
    assert_eq!(trim.1, json!({"sessionRef":SESSION,"floor":0}));
    // Engram's free probe: zero offsets write nothing and are refused.
    let probe = door.checkpoint(SESSION, 0, 0).unwrap_err();
    assert_eq!(retention_code(&probe), Some("checkpoint_invalid_offsets"));
}

/// A producer that records how much of its stream Engram acknowledged and
/// which end it journaled as in flight, as head backup's spool does.
struct Journaled {
    bytes: Vec<u8>,
    digest: String,
    acknowledged: u64,
    inflight: Option<u64>,
}
impl Journaled {
    fn new(bytes: Vec<u8>, acknowledged: u64, inflight: Option<u64>) -> Self {
        Self {
            digest: digest(&bytes),
            bytes,
            acknowledged,
            inflight,
        }
    }
}
impl CutSource for Journaled {
    fn len(&self) -> u64 {
        self.bytes.len() as u64
    }
    fn digest(&self) -> &str {
        &self.digest
    }
    fn read_at(&self, offset: u64, buffer: &mut [u8]) -> std::io::Result<usize> {
        let rest = &self.bytes[offset as usize..];
        let n = rest.len().min(buffer.len());
        buffer[..n].copy_from_slice(&rest[..n]);
        Ok(n)
    }
    fn durable_prefix(&self) -> std::io::Result<Option<CutRange>> {
        Ok(Some(CutRange {
            end_offset: self.acknowledged,
            digest: digest(&self.bytes[..self.acknowledged as usize]),
        }))
    }
    fn inflight_end(&self) -> std::io::Result<Option<u64>> {
        Ok(self.inflight)
    }
    fn digest_at(&self, end: u64) -> std::io::Result<String> {
        Ok(digest(&self.bytes[..end as usize]))
    }
}

#[test]
fn journaled_baseline_is_proved_by_its_suffix_above_a_trimmed_floor() {
    let fake = Arc::new(FakeDoor::default());
    let door = EngramDoor::new(fake.client());
    let bytes: Vec<u8> = (0..300).map(|i| i as u8).collect();
    door.admit(&item(bytes.clone())).unwrap();
    fake.commit_floor(SESSION, 100);
    let reads = |fake: &FakeDoor| -> Vec<u64> {
        fake.calls()
            .into_iter()
            .filter(|(op, _)| op == "session.read")
            .map(|(_, p)| p["fromOffset"].as_u64().unwrap())
            .collect()
    };
    // Fully acknowledged: Engram's end alone proves it, nothing is reread.
    door.verify_source(SESSION, STREAM, &Journaled::new(bytes.clone(), 300, None))
        .unwrap();
    assert!(reads(&fake).is_empty());
    // Engram ahead within the in-flight journal: only the unacknowledged
    // bytes are read back, from the acknowledged end, above the floor.
    door.verify_source(
        SESSION,
        STREAM,
        &Journaled::new(bytes.clone(), 150, Some(300)),
    )
    .unwrap();
    assert_eq!(reads(&fake), [150]);
    door.cover_source(
        SESSION,
        STREAM,
        &Journaled::new(bytes.clone(), 150, Some(300)),
    )
    .unwrap();
    // A differing journaled byte, an advance nothing journaled, and a
    // baseline Engram does not fully hold all fail by name.
    let mut changed = bytes.clone();
    changed[200] ^= 1;
    let error = door
        .verify_source(SESSION, STREAM, &Journaled::new(changed, 150, Some(300)))
        .unwrap_err();
    assert_eq!(error.message, "head_backup_stream_diverged");
    let error = door
        .verify_source(SESSION, STREAM, &Journaled::new(bytes.clone(), 150, None))
        .unwrap_err();
    assert_eq!(error.message, "head_backup_stream_diverged");
    let mut longer = bytes.clone();
    longer.extend([9; 50]);
    let error = door
        .verify_source(SESSION, STREAM, &Journaled::new(longer, 300, None))
        .unwrap_err();
    assert_eq!(error.code, RefusalCode::DigestMismatch);
    // No read ever started below the floor.
    assert!(reads(&fake).iter().all(|from| *from >= 100));
}
