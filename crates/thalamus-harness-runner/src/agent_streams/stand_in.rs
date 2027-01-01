//! A stand-in for Engram's `session-door`, for tests: one stream per container, admitted
//! only at its durable end and at most 1 MiB a call; offsets, digests from the record
//! index, flat reads, checkpoints over record boundaries and trims to a declared,
//! cloud-covered checkpoint start, each refusing with the code and detail Engram sends.
//! Tests move its cloud copy along, make it lose what it hadn't uploaded, inject a refusal
//! or stall a method.
use super::door::{hex, unhex, DoorError, Transport, PAYLOAD_CAP};
use super::hash::{self, State};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Mutex;

#[derive(Default)]
struct Container {
    /// The stream's bytes from `floor` to its durable end.
    bytes: Vec<u8>,
    floor: u64,
    floor_state: State,
    /// Each admitted record's `[start, end)` and the hash state at its end: the record
    /// index `session.digest` and checkpoints answer from.
    records: Vec<(u64, u64, State)>,
    cloud: u64,
    /// Declared checkpoints, start to end.
    checkpoints: BTreeMap<u64, u64>,
}

impl Container {
    fn end(&self) -> u64 {
        self.floor + self.bytes.len() as u64
    }

    fn state_at(&self, end: u64) -> Option<State> {
        if end == self.floor {
            return Some(self.floor_state.clone());
        }
        self.records
            .iter()
            .find(|(_, at, _)| *at == end)
            .map(|(_, _, state)| state.clone())
    }
}

#[derive(Default)]
struct Inner {
    containers: HashMap<String, Container>,
    cuts: HashMap<(String, String), Cut>,
    /// Refusals to answer, in order, for the next calls of their method.
    refusals: VecDeque<(String, String, Value)>,
    stalled: HashSet<String>,
    /// Calls waiting on a stalled method now.
    held: usize,
    /// Every call, by method.
    calls: Vec<String>,
    cut_payload_reads: usize,
    /// Upload every admit to the cloud at once.
    instant_cloud: bool,
    /// Containers that only the cloud holds: this computer never had them, or lost them.
    /// Offsets and digests answer from this computer, as for an empty container, until an
    /// admit at its start takes the container over. Reads reach the cloud's copy.
    cold: HashSet<String>,
    /// What `session.status` answers for a container, instead of what the door holds.
    status: HashMap<String, Value>,
    /// An Engram from before `session.status`.
    without_status: bool,
    /// This computer has no cloud backup: nothing uploads, `session.offsets` and
    /// `session.cover` say `cloudBackup: false`, and retention calls are refused
    /// `cloud_backup_off`.
    backup_off: bool,
}

struct Cut {
    bytes: Vec<u8>,
    floor: u64,
    midstate: super::door::Midstate,
    digest: String,
}

#[derive(Default)]
pub struct StandInDoor {
    inner: Mutex<Inner>,
}

/// Separate routes to the same stream. Sealing the cut blocks the source; accepting
/// the cut opens the receiver for writing.
#[cfg(any(test, feature = "test-seams"))]
pub struct Takeover {
    pub door: std::sync::Arc<StandInDoor>,
    phase: Mutex<TakeoverPhase>,
    source_admits: std::sync::atomic::AtomicUsize,
}

#[cfg(any(test, feature = "test-seams"))]
#[derive(Clone, Copy)]
enum TakeoverPhase {
    Source,
    Sealed,
    Receiver,
    Closed,
}

#[cfg(any(test, feature = "test-seams"))]
impl Takeover {
    pub fn new() -> std::sync::Arc<Self> {
        Self::over(std::sync::Arc::new(StandInDoor::uploading()))
    }

    /// The same for a stream that `door` holds already.
    pub fn over(door: std::sync::Arc<StandInDoor>) -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            door,
            phase: Mutex::new(TakeoverPhase::Source),
            source_admits: 0.into(),
        })
    }

    pub fn route(self: &std::sync::Arc<Self>, receiver: bool) -> std::sync::Arc<dyn Transport> {
        std::sync::Arc::new(TakeoverRoute {
            takeover: self.clone(),
            receiver,
        })
    }

    pub fn seal(&self, cut: &str, reference: &str, end: u64) {
        self.door.seal_for_move(cut, reference, end);
        *self.phase.lock().unwrap() = TakeoverPhase::Sealed;
    }

    pub fn accept(&self) {
        *self.phase.lock().unwrap() = TakeoverPhase::Receiver;
    }

    pub fn accept_return(&self) {
        *self.phase.lock().unwrap() = TakeoverPhase::Source;
    }

    pub(crate) fn close(&self) {
        *self.phase.lock().unwrap() = TakeoverPhase::Closed;
    }

    pub fn source_admits(&self) -> usize {
        self.source_admits
            .load(std::sync::atomic::Ordering::Relaxed)
    }
}

#[cfg(any(test, feature = "test-seams"))]
struct TakeoverRoute {
    takeover: std::sync::Arc<Takeover>,
    receiver: bool,
}

#[cfg(any(test, feature = "test-seams"))]
#[async_trait::async_trait]
impl Transport for TakeoverRoute {
    async fn call(&self, method: &str, params: Value) -> Result<Value, DoorError> {
        use TakeoverPhase::*;
        let phase = *self.takeover.phase.lock().unwrap();
        let refused = match method {
            "session.admit" => {
                assert!(
                    params.get("digest").is_none(),
                    "admit must not carry a digest"
                );
                if !self.receiver {
                    self.takeover
                        .source_admits
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                match (self.receiver, phase) {
                    (false, Source) | (true, Receiver) => None,
                    (false, Receiver | Closed) => Some("container_handed_off"),
                    _ => Some("cut_pending_handoff"),
                }
            }
            "session.read" if self.receiver && params.get("cutId").is_some() => match phase {
                Source | Sealed => Some("cut_import_pending"),
                Closed => Some("cut_takeover_closed"),
                Receiver => None,
            },
            _ => None,
        };
        if let Some(code) = refused {
            return Err(refusal(code, Value::Null));
        }
        self.takeover.door.call(method, params).await
    }
}

#[cfg(any(test, feature = "test-seams"))]
#[tokio::test]
async fn takeover_door_enforces_the_cut_lease_for_each_route() {
    use super::door::Door;
    let reference = "00000000000000000000000000000001";
    let cut = "00000000000000000000000000000042";
    let takeover = Takeover::new();
    let source = Door::new(takeover.route(false));
    let receiver = Door::new(takeover.route(true));
    source.admit(reference, 0, b"cut").await.unwrap();
    takeover.seal(cut, reference, 3);
    assert_eq!(
        source.admit(reference, 3, b"tail").await.unwrap_err().code,
        "cut_pending_handoff"
    );
    assert_eq!(
        receiver
            .admit(reference, 3, b"tail")
            .await
            .unwrap_err()
            .code,
        "cut_pending_handoff"
    );
    assert_eq!(
        receiver.read_cut(cut, reference, 0).await.unwrap_err().code,
        "cut_import_pending"
    );
    takeover.accept();
    assert_eq!(
        receiver.read_cut(cut, reference, 0).await.unwrap().0.bytes,
        b"cut"
    );
    assert_eq!(
        source.admit(reference, 3, b"tail").await.unwrap_err().code,
        "container_handed_off"
    );
    receiver.admit(reference, 3, b"tail").await.unwrap();
    takeover.close();
    assert_eq!(
        receiver.read_cut(cut, reference, 0).await.unwrap_err().code,
        "cut_takeover_closed"
    );
    assert_eq!(takeover.door.stream(reference).1, b"cuttail");
}

impl StandInDoor {
    pub fn new() -> Self {
        Self::default()
    }

    /// A door whose cloud copy keeps up with every admit.
    pub fn uploading() -> Self {
        let door = Self::default();
        door.lock().instant_cloud = true;
        door
    }

    /// A door on a computer without cloud backup.
    pub fn without_backup() -> Self {
        let door = Self::default();
        door.lock().backup_off = true;
        door
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// The stream's bytes from its floor, and the floor.
    pub fn stream(&self, container: &str) -> (u64, Vec<u8>) {
        let inner = self.lock();
        inner
            .containers
            .get(container)
            .map_or((0, Vec::new()), |c| (c.floor, c.bytes.clone()))
    }

    /// Each admit's `[start, end)`.
    pub fn records(&self, container: &str) -> Vec<(u64, u64)> {
        let inner = self.lock();
        inner.containers.get(container).map_or(Vec::new(), |c| {
            c.records
                .iter()
                .map(|(start, end, _)| (*start, *end))
                .collect()
        })
    }

    pub fn checkpoints(&self, container: &str) -> BTreeMap<u64, u64> {
        let inner = self.lock();
        inner
            .containers
            .get(container)
            .map_or(BTreeMap::new(), |c| c.checkpoints.clone())
    }

    /// Upload the stream to the cloud through `to` (a record end), or all of it.
    pub fn upload(&self, container: &str, to: Option<u64>) {
        let mut inner = self.lock();
        if let Some(c) = inner.containers.get_mut(container) {
            let end = c.end();
            c.cloud = to.unwrap_or(end).min(end).max(c.cloud);
        }
    }

    /// Lose every byte the cloud doesn't hold, as Engram does when its own store is lost.
    pub fn lose_unconfirmed(&self, container: &str) {
        let mut inner = self.lock();
        if let Some(c) = inner.containers.get_mut(container) {
            let keep = (c.cloud - c.floor) as usize;
            c.bytes.truncate(keep);
            let cloud = c.cloud;
            c.records.retain(|(_, end, _)| *end <= cloud);
            c.checkpoints.retain(|_, end| *end <= cloud);
        }
    }

    /// Hold the stream only through `to` (a record end), as after a repair of Engram's database.
    pub fn fall_back(&self, container: &str, to: u64) {
        let mut inner = self.lock();
        let c = inner.containers.get_mut(container).expect("a stream");
        c.bytes.truncate((to - c.floor) as usize);
        c.records.retain(|(_, end, _)| *end <= to);
        c.checkpoints.retain(|_, end| *end <= to);
        c.cloud = c.cloud.min(to);
    }

    /// This computer lost its copy of the container, or never had one; the cloud holds it.
    pub fn keep_only_in_cloud(&self, container: &str) {
        self.lock().cold.insert(container.into());
    }

    /// Answer `session.status` for the container with these members beside `sessionRef`;
    /// null for what the door holds.
    pub fn set_status(&self, container: &str, status: Value) {
        self.lock().status.insert(container.into(), status);
    }

    pub fn forget_status_operation(&self) {
        self.lock().without_status = true;
    }

    /// Answer the next call of `method` with this refusal.
    pub fn refuse_next(&self, method: &str, code: &str, detail: Value) {
        self.lock()
            .refusals
            .push_back((method.into(), code.into(), detail));
    }

    /// Never answer `method` until [`Self::release`].
    pub fn stall(&self, method: &str) {
        self.lock().stalled.insert(method.into());
    }

    pub fn release(&self, method: &str) {
        self.lock().stalled.remove(method);
    }

    /// How many calls are waiting on a stalled method now.
    pub fn held(&self) -> usize {
        self.lock().held
    }

    /// How many times `method` was called.
    pub fn calls(&self, method: &str) -> usize {
        self.lock().calls.iter().filter(|m| *m == method).count()
    }

    /// How many calls came in at all.
    pub fn all_calls(&self) -> usize {
        self.lock().calls.len()
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn cut_payload_reads(&self) -> usize {
        self.lock().cut_payload_reads
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn seal_for_move(&self, cut: &str, reference: &str, end: u64) {
        let mut inner = self.lock();
        let container = &inner.containers[reference];
        assert!(end <= container.cloud);
        let item = Cut {
            bytes: container.bytes[..(end - container.floor) as usize].to_vec(),
            floor: container.floor,
            midstate: hash::midstate(&container.floor_state),
            digest: container.state_at(end).unwrap().hex(),
        };
        inner.cuts.insert((cut.into(), reference.into()), item);
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn misreport_cut_digest(&self, cut: &str, reference: &str) {
        self.lock()
            .cuts
            .get_mut(&(cut.into(), reference.into()))
            .unwrap()
            .digest = "0".repeat(64);
    }

    fn execute(&self, method: &str, params: &Value) -> Result<Value, DoorError> {
        let mut inner = self.lock();
        inner.calls.push(method.into());
        if let Some(at) = inner.refusals.iter().position(|(m, _, _)| m == method) {
            let (_, code, detail) = inner.refusals.remove(at).expect("found above");
            return Err(refusal(&code, detail));
        }
        let container = params["sessionRef"]
            .as_str()
            .filter(|reference| reference.len() == 32 && unhex(reference).is_some())
            .ok_or_else(|| refusal("invalid_request", json!({"field": "sessionRef"})))?
            .to_owned();
        if method == "session.read" {
            if let Some(cut) = params["cutId"].as_str() {
                let cut = inner
                    .cuts
                    .get(&(cut.to_owned(), container))
                    .ok_or_else(|| {
                        let code = if inner.cuts.keys().any(|(id, _)| id == cut) {
                            "cut_item_missing"
                        } else {
                            "cut_import_pending"
                        };
                        refusal(code, Value::Null)
                    })?;
                let from = params["fromOffset"].as_u64().unwrap();
                let limit = params["limit"].as_u64().unwrap();
                assert!(limit <= PAYLOAD_CAP as u64);
                let end = cut.floor + cut.bytes.len() as u64;
                if from < cut.floor {
                    return Err(refusal("below_floor", json!({"floor": cut.floor})));
                }
                if from > end {
                    return Err(refusal("offset_out_of_range", json!({"streamEnd": end})));
                }
                let to = (from + limit).min(end);
                let page = &cut.bytes[(from - cut.floor) as usize..(to - cut.floor) as usize];
                let reply = json!({"bytes":hex(page), "fromOffset":from, "endOffset":to,
                    "streamEnd":end, "digest":cut.digest, "floor":cut.floor, "midstate":cut.midstate});
                if limit > 0 {
                    inner.cut_payload_reads += 1;
                }
                return Ok(reply);
            }
        }
        let instant_cloud = inner.instant_cloud;
        let backup_off = inner.backup_off;
        let cold = inner.cold.contains(&container);
        if method == "session.status" && !inner.without_status {
            let held = inner.containers.get(&container).map_or(0, Container::end);
            let place = match (cold, held) {
                (true, _) => "free",
                (false, 0) => "none",
                (false, _) => "this_computer",
            };
            let set = inner.status.get(&container).filter(|set| !set.is_null());
            let mut answer = set
                .cloned()
                .unwrap_or_else(|| json!({"place": place, "inUse": false}));
            answer["sessionRef"] = json!(container);
            return Ok(answer);
        }
        if cold {
            let from = params["fromOffset"].as_u64();
            match method {
                "session.offsets" => return Ok(json!({"durableOffset": 0, "cloudOffset": 0})),
                "session.digest" if params["end"].as_u64().is_none_or(|end| end == 0) => {
                    let start = hash::midstate(&State::default());
                    return Ok(
                        json!({"end": 0, "digest": State::default().hex(), "floor": 0,
                        "midstate": {"chaining": start.chaining, "tail": start.tail}}),
                    );
                }
                "session.digest" => {
                    return Err(refusal("offset_out_of_range", json!({"streamEnd": 0})))
                }
                "session.admit" if from != Some(0) => {
                    return Err(refusal("offset_mismatch", json!({"expectedOffset": 0})))
                }
                "session.admit" => {
                    inner.cold.remove(&container);
                }
                _ => {}
            }
        }
        let c = inner.containers.entry(container).or_default();
        let number = |field: &str| {
            params[field]
                .as_u64()
                .ok_or_else(|| refusal("invalid_request", json!({ "field": field })))
        };
        match method {
            "session.discard" => {
                let end = c.end();
                let state = c
                    .state_at(end)
                    .expect("the durable end is a record boundary");
                *c = Container {
                    floor: end,
                    floor_state: state,
                    cloud: end,
                    ..Container::default()
                };
                Ok(json!({"floor": end}))
            }
            "session.admit" => {
                let encoded = params["bytes"]
                    .as_str()
                    .ok_or_else(|| refusal("invalid_request", json!({"field": "bytes"})))?;
                if encoded.len() > PAYLOAD_CAP * 2 {
                    return Err(refusal("record_too_large", json!({"cap": PAYLOAD_CAP})));
                }
                let bytes = unhex(encoded)
                    .ok_or_else(|| refusal("invalid_request", json!({"field": "bytes"})))?;
                let from = number("fromOffset")?;
                if from != c.end() {
                    return Err(refusal(
                        "offset_mismatch",
                        json!({"expectedOffset": c.end()}),
                    ));
                }
                let mut state = c.state_at(from).unwrap_or_else(|| {
                    let mut state = c.floor_state.clone();
                    state.update(&c.bytes);
                    state
                });
                state.update(&bytes);
                c.bytes.extend_from_slice(&bytes);
                let end = c.end();
                c.records.push((from, end, state));
                if instant_cloud {
                    c.cloud = end;
                }
                Ok(json!({"durableOffset": end, "cloudOffset": c.cloud}))
            }
            "session.offsets" if backup_off => {
                Ok(json!({"durableOffset": c.end(), "cloudOffset": 0, "cloudBackup": false}))
            }
            "session.cover" if backup_off => {
                Ok(json!({"durableOffset": c.end(), "cloudOffset": 0, "cloudBackup": false}))
            }
            "session.checkpoint" | "session.trim" if backup_off => {
                Err(refusal("cloud_backup_off", Value::Null))
            }
            "session.offsets" => Ok(json!({"durableOffset": c.end(), "cloudOffset": c.cloud})),
            "session.cover" => {
                c.cloud = c.end();
                Ok(json!({"durableOffset": c.end(), "cloudOffset": c.cloud}))
            }
            "session.digest" => {
                let end = match params.get("end") {
                    Some(_) => number("end")?,
                    None => c.end(),
                };
                if end > c.end() {
                    return Err(refusal(
                        "offset_out_of_range",
                        json!({"streamEnd": c.end()}),
                    ));
                }
                if end < c.floor {
                    return Err(refusal("below_floor", json!({"floor": c.floor})));
                }
                let state = if end == 0 {
                    State::default()
                } else {
                    c.state_at(end)
                        .ok_or_else(|| refusal("digest_unindexed", Value::Null))?
                };
                let midstate = hash::midstate(&c.floor_state);
                Ok(json!({"end": end, "digest": state.hex(), "floor": c.floor,
                    "midstate": {"chaining": midstate.chaining, "tail": midstate.tail}}))
            }
            "session.read" => {
                let from = number("fromOffset")?;
                let limit = number("limit")?;
                if limit as usize > PAYLOAD_CAP {
                    return Err(refusal("record_too_large", json!({"cap": PAYLOAD_CAP})));
                }
                if from > c.end() {
                    return Err(refusal(
                        "offset_out_of_range",
                        json!({"streamEnd": c.end()}),
                    ));
                }
                if from < c.floor {
                    return Err(refusal("below_floor", json!({"floor": c.floor})));
                }
                let to = (from + limit).min(c.end());
                let page = &c.bytes[(from - c.floor) as usize..(to - c.floor) as usize];
                Ok(
                    json!({"bytes": hex(page), "fromOffset": from, "endOffset": to,
                    "streamEnd": c.end()}),
                )
            }
            "session.checkpoint" => {
                let start = number("start")?;
                let end = number("end")?;
                let is_start = start == c.floor || c.records.iter().any(|(at, _, _)| *at == start);
                let is_end = c.records.iter().any(|(_, at, _)| *at == end);
                if start >= end || end > c.end() || start < c.floor || !is_start || !is_end {
                    return Err(refusal("checkpoint_invalid_offsets", Value::Null));
                }
                if start != 0 && c.state_at(start).is_none() {
                    return Err(refusal("checkpoint_unindexed", Value::Null));
                }
                let kept = c.checkpoints.entry(start).or_insert(end);
                *kept = (*kept).max(end);
                Ok(json!({"start": start, "end": *kept}))
            }
            "session.trim" => {
                let floor = number("floor")?;
                let Some(&end) = c.checkpoints.get(&floor) else {
                    return Err(refusal("trim_checkpoint_unknown", Value::Null));
                };
                if end > c.cloud {
                    return Err(refusal("trim_checkpoint_uncovered", Value::Null));
                }
                if floor > c.floor {
                    let state = c.state_at(floor).expect("a checkpoint start is indexed");
                    c.bytes.drain(..(floor - c.floor) as usize);
                    c.floor = floor;
                    c.floor_state = state;
                    c.records.retain(|(_, at, _)| *at > floor);
                }
                Ok(json!({"requestedFloor": floor, "committedFloor": c.floor}))
            }
            other => Err(refusal(
                "invalid_request",
                json!({"method": other, "service": "session-door"}),
            )),
        }
    }
}

fn refusal(code: &str, detail: Value) -> DoorError {
    DoorError {
        code: code.into(),
        detail: (!detail.is_null()).then_some(detail),
        message: format!("stand-in session door refused: {code}"),
    }
}

#[async_trait::async_trait]
impl Transport for StandInDoor {
    async fn call(&self, method: &str, params: Value) -> Result<Value, DoorError> {
        if self.lock().stalled.contains(method) {
            /// Counts the call as held until it goes on or its caller drops it.
            struct Holding<'a>(&'a StandInDoor);
            impl Drop for Holding<'_> {
                fn drop(&mut self) {
                    self.0.lock().held -= 1;
                }
            }
            self.lock().held += 1;
            let _holding = Holding(self);
            while self.lock().stalled.contains(method) {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        }
        self.execute(method, &params)
    }
}
