//! Release-only healthy-turn measurement. Timers are test-only and disabled unless
//! this benchmark enables them; the production lane has no profiling overhead.

use std::cell::RefCell;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use cortexkit_role_compaction_provider as compaction;
use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};
use thalamus_core::{
    DeferredCommandStore, MidStore, ResponseObservationStore, TransformInput, TransformOutcome,
    UsageStore,
};

use super::{Budgets, CommandIntegration, StepLane, StepLaneConfig};
use crate::step_contract::StepTransport;

pub(super) const INGEST: usize = 0;
pub(super) const LEDGER: usize = 1;
pub(super) const STATUS: usize = 2;
pub(super) const RENDER: usize = 3;
pub(super) const OUTBOUND: usize = 4;
pub(super) const OTHER: usize = 5;
const LABELS: [&str; 6] = ["ingest", "ledger", "status", "render", "outbound", "other"];

struct Profile {
    current: usize,
    since: Instant,
    elapsed: [Duration; 6],
}

thread_local! {
    static PROFILE: RefCell<Option<Profile>> = const { RefCell::new(None) };
}

pub(super) struct Phase(Option<usize>);

pub(super) fn phase(current: usize) -> Phase {
    Phase(switch(current))
}

fn switch(current: usize) -> Option<usize> {
    PROFILE.with(|profile| {
        let mut profile = profile.borrow_mut();
        profile.as_mut().map(|profile| {
            let previous = profile.current;
            profile.elapsed[previous] += profile.since.elapsed();
            profile.current = current;
            profile.since = Instant::now();
            previous
        })
    })
}

impl Drop for Phase {
    fn drop(&mut self) {
        if let Some(previous) = self.0 {
            let _ = switch(previous);
        }
    }
}

fn start() {
    PROFILE.with(|profile| {
        *profile.borrow_mut() = Some(Profile {
            current: OTHER,
            since: Instant::now(),
            elapsed: [Duration::ZERO; 6],
        });
    });
}

fn finish() -> [Duration; 6] {
    PROFILE.with(|profile| {
        let mut profile = profile.borrow_mut().take().unwrap();
        profile.elapsed[profile.current] += profile.since.elapsed();
        profile.elapsed
    })
}

#[derive(Default)]
struct NoChange {
    cut: Mutex<Option<Value>>,
}

fn vector(name: &str) -> Value {
    serde_json::from_str(match name {
        "transform" => include_str!("../step_contract/vectors/transform.json"),
        "compaction" => include_str!("../step_contract/vectors/compaction.json"),
        _ => unreachable!(),
    })
    .unwrap()
}

#[async_trait]
impl StepTransport for NoChange {
    async fn call(
        &self,
        _target: RouteTarget,
        _bind: BindIdentity,
        body: Vec<u8>,
        _options: CallOptions,
    ) -> Result<Vec<u8>, CallError> {
        let op: Value = serde_json::from_slice(&body).unwrap();
        let params = &op["params"];
        let answer = match op["method"].as_str().unwrap() {
            "role.describe" => {
                let mut describe = vector("transform")["describe_base"].clone();
                describe["majors"].as_array_mut().unwrap().push(json!({
                    "version": "compaction-provider/v1",
                    "ops": ["role.describe", "compaction.setup", "compaction.step"],
                    "stability": "alpha",
                }));
                describe["claude_code"] = vector("transform")["bundle"].clone();
                describe
            }
            "transform.declare" => json!({
                "claude_code": vector("transform")["bundle"],
                "subscriptions": [
                    {"hook": "pre_user", "ops": ["prepend", "append", "replace"],
                     "budget_ms": 1500, "on_unavailable": "pass"},
                    {"hook": "post_assistant", "ops": ["prepend", "append", "replace"],
                      "budget_ms": 1500, "on_unavailable": "pass"},
                    {"hook": "post_tool", "ops": ["prepend", "append", "replace"],
                      "budget_ms": 1500, "on_unavailable": "pass"},
                ],
            }),
            "compaction.setup" => {
                let initial = compaction::answer::CompactionMessage::new(
                    "initial",
                    1,
                    compaction::answer::Range::new(0, 0),
                    vec![],
                );
                json!({"answer": "ready", "request_id": params["request_id"],
                       "initial": initial})
            }
            "transform.hook" => json!({"answer": "ops", "ops": []}),
            "compaction.step" => {
                let mut answer = self
                    .cut
                    .lock()
                    .unwrap()
                    .take()
                    .unwrap_or_else(|| json!({"answer": "noop"}));
                answer["request_id"] = params["request_id"].clone();
                answer
            }
            other => panic!("unexpected role call {other}"),
        };
        Ok(serde_json::to_vec(&answer).unwrap())
    }
}

struct Wake;
impl thalamus_core::CommandWakeSink for Wake {
    fn wake(&self, _command_id: &str) {}
}

fn input(messages: &[Value]) -> TransformInput {
    let real_shaped = std::env::var_os("CC_STEP_BENCH_REAL_SHAPED").is_some();
    let mut envelope = json!({
        "model": "claude-sonnet-5", "max_tokens": 1000,
        "system": [{"type": "text", "text": "Primary working directory: /w/p"}],
        "messages": messages,
    });
    if real_shaped {
        envelope["tools"] = json!([{"name":"read","description":"x".repeat(216_000),"input_schema":{"type":"object","properties":{}}}]);
        envelope["system"][0]["text"] =
            format!("Primary working directory: /w/p\n{}", "x".repeat(40_000)).into();
    }
    TransformInput {
        mid_turn: false,
        body: serde_json::to_vec(&envelope).unwrap(),
        wire_message_count: messages.len(),
        session_id: "healthy-benchmark".into(),
        agent_id: None,
        project_root: Some("/w/p".into()),
        guidance_hash16: "0".into(),
        tool_present: false,
        extended_cache_ttl_offered: false,
        request_stamp: None,
        instance_token: None,
        instance_map: None,
        channel2_ledger: None,
        geometry: thalamus_core::transform::TransformGeometry {
            usable_soft: 900_000,
            usable_hard: 1_000_000,
            derivation: "benchmark".into(),
        },
    }
}

fn message(index: usize, bytes: usize) -> Value {
    if std::env::var_os("CC_STEP_BENCH_REAL_SHAPED").is_some() {
        return real_shaped_message(index, bytes);
    }
    let mut message = json!({
        "role": if index.is_multiple_of(2) { "user" } else { "assistant" },
        "content": [{"type": "text", "text": format!("Turn {index}: inspected src/lib.rs; tests pass. ")}],
    });
    let padding = bytes - serde_json::to_vec(&message).unwrap().len();
    let text = message["content"][0]["text"].as_str().unwrap().to_string();
    message["content"][0]["text"] = format!("{text}{}", "x".repeat(padding)).into();
    message
}

fn real_shaped_message(index: usize, bytes: usize) -> Value {
    let mut message = if index < 2 {
        json!({"role":"user","content":[{"type":"text","text":format!("start {index}")}]})
    } else if index.is_multiple_of(2) {
        json!({"role":"assistant","content":[
            {"type":"thinking","thinking":"x".repeat(256),"signature":"s".repeat(256)},
            {"type":"text","text":format!("answer {index}")},
            {"type":"tool_use","id":format!("tool-{index}"),"name":"read","input":{"path":"src/lib.rs"}}
        ]})
    } else {
        json!({"role":"user","content":[{"type":"tool_result","tool_use_id":format!("tool-{}", index-1),"content":"output"}]})
    };
    let target = if index >= 3 && (index - 1).is_multiple_of(32) {
        bytes + 8 * 1024
    } else {
        bytes
    };
    let padding = target.saturating_sub(serde_json::to_vec(&message).unwrap().len());
    let text = if index < 2 {
        &mut message["content"][0]["text"]
    } else if !index.is_multiple_of(2) {
        &mut message["content"][0]["content"]
    } else {
        &mut message["content"][1]["text"]
    };
    *text = format!("{}{}", text.as_str().unwrap(), "x".repeat(padding)).into();
    message
}

#[test]
fn real_shaped_control_pairs_large_results_with_signed_calls() {
    let call = real_shaped_message(32, 1600);
    let result = real_shaped_message(33, 1600);
    assert_eq!(call["content"][0]["type"], "thinking");
    assert_eq!(call["content"][0]["signature"].as_str().unwrap().len(), 256);
    assert_eq!(result["content"][0]["type"], "tool_result");
    assert_eq!(
        result["content"][0]["tool_use_id"],
        call["content"][2]["id"]
    );
    assert_eq!(serde_json::to_vec(&call).unwrap().len(), 1600);
    assert_eq!(serde_json::to_vec(&result).unwrap().len(), 1600 + 8 * 1024);
    assert_eq!(
        serde_json::to_vec(&real_shaped_message(35, 1600))
            .unwrap()
            .len(),
        1600
    );
}

async fn turn(lane: &StepLane, input: &TransformInput) -> u64 {
    let (result, timing) =
        thalamus_core::decision_log::timing::capture(super::turn::apply(&lane.inner, input)).await;
    let TransformOutcome::Rewritten(bytes) = &result.outcome else {
        panic!(
            "benchmark must measure a healthy rewrite, got {:?}",
            result.outcome
        );
    };
    let _phase = phase(LEDGER);
    let observer = result
        .dispatch_observer
        .as_ref()
        .expect("dispatch publication");
    observer.0.before_dispatch(bytes).unwrap();
    observer.0.after_headers(200);
    timing.unwrap().gateway_local_us
}

fn percentile(values: &mut [f64], percentile: usize) -> f64 {
    values.sort_by(f64::total_cmp);
    values[(values.len() * percentile).div_ceil(100) - 1]
}

struct WalWrites {
    path: std::path::PathBuf,
    frames: u32,
    salt: [u8; 8],
    bytes: u64,
    resets: usize,
}

thread_local! {
    static WAL: RefCell<Option<WalWrites>> = const { RefCell::new(None) };
}

fn wal_header(path: &std::path::Path) -> (u32, [u8; 8]) {
    use std::io::Read;
    // Sampling the committed WAL-index header between publication transactions counts
    // frames even when SQLite checkpoints and reuses the file several times per turn.
    let mut bytes = [0; 40];
    std::fs::File::open(path.with_extension("db-shm"))
        .unwrap()
        .read_exact(&mut bytes)
        .unwrap();
    (
        u32::from_ne_bytes(bytes[16..20].try_into().unwrap()),
        bytes[32..40].try_into().unwrap(),
    )
}

pub(super) fn sample_wal() {
    WAL.with(|wal| {
        if let Some(wal) = wal.borrow_mut().as_mut() {
            let (frames, salt) = wal_header(&wal.path);
            let written = if salt == wal.salt {
                frames
                    .checked_sub(wal.frames)
                    .expect("WAL frame count is monotonic within a salt")
            } else {
                wal.resets += 1;
                frames
            };
            wal.bytes += u64::from(written) * (4096 + 24);
            wal.frames = frames;
            wal.salt = salt;
        }
    });
}

fn file_len(path: &std::path::Path) -> u64 {
    std::fs::metadata(path).map_or(0, |meta| meta.len())
}

/// Run locally: cargo test --release -p thalamus-module --bin ck-thalamus
/// healthy_turn_cost -- --ignored --nocapture --test-threads=1
#[tokio::test(flavor = "current_thread")]
#[ignore = "release benchmark on the Mac; not a correctness gate"]
async fn healthy_turn_cost() {
    if cfg!(debug_assertions) {
        panic!("use --release for latency measurements");
    }
    let turns =
        std::env::var("CC_STEP_BENCH_TURNS").map_or(128, |value| value.parse::<usize>().unwrap());
    assert!(turns >= 100, "p99 requires at least 100 samples");
    let growth = if std::env::var_os("CC_STEP_BENCH_REAL_SHAPED").is_some() {
        2
    } else {
        1
    };
    for (label, count, average, exact_body, installed) in [
        ("100", 100, 1600, None, false),
        ("400", 400, 1600, None, false),
        ("1500", 1500, 1600, None, false),
        ("767KiB", 395, 1980, Some(767 * 1024), false),
        ("installed-100", 100, 1600, None, true),
        ("installed-400", 400, 1600, None, true),
        ("installed-1500", 1500, 1600, None, true),
        ("installed-767KiB", 395, 1980, Some(767 * 1024), true),
    ] {
        if std::env::var_os("CC_STEP_BENCH_REAL_SHAPED").is_some()
            && (installed || exact_body.is_some() || count == 100)
        {
            continue;
        }
        let dir = thalamus_core::test_scratch_dir("healthy-step-benchmark");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("store.db");
        let descriptor = cortexkit_store_types::StorageDescriptor {
            module_id: "thalamus".into(),
            storage_namespace: "thalamus".into(),
            isolation: cortexkit_store_types::Isolation::Module,
            backend: cortexkit_store_types::StorageBackend::Sqlite {
                path: path.to_string_lossy().into_owned(),
            },
        };
        let mids = Arc::new(MidStore::open(&descriptor).unwrap());
        let shared = mids.shared_store();
        let mc = Arc::new(NoChange::default());
        let lane = StepLane::new(StepLaneConfig {
            reduce_stats: Arc::new(thalamus_core::ReduceStats::default()),
            transport: Arc::clone(&mc) as Arc<dyn StepTransport>,
            module_id: "magic-context".into(),
            mids: Arc::clone(&mids),
            usage_store: UsageStore::new(),
            commands: CommandIntegration {
                commands: Arc::new(DeferredCommandStore::from_shared(Arc::clone(&shared)).unwrap()),
                wake: Arc::new(Wake),
                response_observations: ResponseObservationStore::new(),
            },
            expected_bundle: serde_json::from_value(vector("transform")["bundle"].clone()).unwrap(),
            budgets: Budgets::default(),
        })
        .unwrap();
        let mut messages: Vec<Value> = (0..count).map(|index| message(index, average)).collect();
        if let Some(exact) = exact_body {
            let current = input(&messages).body.len();
            let text = messages[0]["content"][0]["text"]
                .as_str()
                .unwrap()
                .to_string();
            messages[0]["content"][0]["text"] =
                format!("{text}{}", "x".repeat(exact - current)).into();
            assert_eq!(input(&messages).body.len(), exact);
        }
        turn(&lane, &input(&messages)).await;
        if installed {
            install_cut(&lane, &mc, &mut messages).await;
            turn(&lane, &input(&messages)).await;
        }
        let wire_seed = messages.len();
        let allocated = || {
            shared
                .with_conn(|conn| {
                    let pages: u64 = conn.query_row("PRAGMA page_count", [], |row| row.get(0))?;
                    let free: u64 =
                        conn.query_row("PRAGMA freelist_count", [], |row| row.get(0))?;
                    Ok((pages - free) * 4096)
                })
                .unwrap()
        };
        let (page_size, checkpoint): (u64, u64) = shared
            .with_conn(|conn| {
                Ok((
                    conn.query_row("PRAGMA page_size", [], |row| row.get(0))?,
                    conn.query_row("PRAGMA wal_autocheckpoint", [], |row| row.get(0))?,
                ))
            })
            .unwrap();
        assert_eq!(page_size, 4096);
        let db_before = allocated();
        let wal_path = path.with_extension("db-wal");
        let wal_before = file_len(&wal_path);
        let mut wal_peak = wal_before;
        let mut resets = 0;
        let mut writes = Vec::new();
        let mut phases: [Vec<f64>; 6] = std::array::from_fn(|_| Vec::new());
        let mut totals = Vec::new();
        let mut locals = Vec::new();
        let mut body_min = usize::MAX;
        let mut body_max = 0;
        for index in count..count + turns {
            let next = count + (index - count) * growth;
            for index in next..next + growth {
                messages.push(message(index, average));
            }
            let input = input(&messages);
            body_min = body_min.min(input.body.len());
            body_max = body_max.max(input.body.len());
            let (frames, salt) = wal_header(&path);
            WAL.with(|wal| {
                *wal.borrow_mut() = Some(WalWrites {
                    path: path.clone(),
                    frames,
                    salt,
                    bytes: 0,
                    resets: 0,
                })
            });
            start();
            let now = Instant::now();
            locals.push(turn(&lane, &input).await as f64 / 1000.0);
            totals.push(now.elapsed().as_secs_f64() * 1000.0);
            for (samples, elapsed) in phases.iter_mut().zip(finish()) {
                samples.push(elapsed.as_secs_f64() * 1000.0);
            }
            sample_wal();
            let wal = WAL.with(|wal| wal.borrow_mut().take().unwrap());
            writes.push(wal.bytes as f64);
            resets += wal.resets;
            wal_peak = wal_peak.max(file_len(&wal_path));
        }
        println!("BENCH {label}: {turns} appended turns, logical messages {}..{}, wire messages {}..{}, body {body_min}..{body_max} bytes", count + growth, count + turns * growth, wire_seed + growth, wire_seed + turns * growth);
        println!(
            "  total_ms p50={:.3} p99={:.3}",
            percentile(&mut totals, 50),
            percentile(&mut totals, 99)
        );
        println!(
            "  gateway_local_ms p50={:.3} p99={:.3}",
            percentile(&mut locals, 50),
            percentile(&mut locals, 99)
        );
        for (label, samples) in LABELS.into_iter().zip(&mut phases) {
            println!(
                "  {label}_ms p50={:.3} p99={:.3}",
                percentile(samples, 50),
                percentile(samples, 99)
            );
        }
        println!("  wal_written_bytes p50={:.0} p99={:.0} ({} turns); checkpoint_threshold={checkpoint} frames, observed_resets={resets}",
            percentile(&mut writes, 50), percentile(&mut writes, 99), writes.len());
        println!("  live_store_growth_bytes_per_turn={:.0}, wal_bytes before={wal_before} end={} peak={wal_peak}",
            (allocated() - db_before) as f64 / turns as f64, file_len(&wal_path));
        let key = mids
            .current_conversation_key("healthy-benchmark", None)
            .unwrap();
        let scope = lane.inner.ledger.current_scope("/w/p", &key).unwrap();
        let actor = lane.inner.ledger.actor(&scope).await.unwrap();
        assert_eq!(
            actor.lane().unwrap().cursor,
            Some((count + turns * growth - 1) as u64)
        );
        let steps = actor.steps().unwrap();
        assert_eq!(steps.len(), count + turns * growth);
        assert!(
            steps.iter().all(|step| {
                matches!(
                    step.answer.as_ref().map(|answer| &answer.outcome),
                    Some(thalamus_core::mid::cc_step_state::MessageOutcome::Applied(
                        _
                    ))
                )
            }),
            "no hook may have silently fallen back to unavailable"
        );
        drop(actor);
        drop(lane);
        drop(mids);
        drop(shared);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

async fn install_cut(lane: &StepLane, mc: &NoChange, messages: &mut Vec<Value>) {
    use thalamus_core::hook_cut::{CutRequest, CutResponse, HookMessage, PROTOCOL_VERSION};

    let key = lane
        .inner
        .mids
        .current_conversation_key("healthy-benchmark", None)
        .unwrap();
    let scope = lane.inner.ledger.current_scope("/w/p", &key).unwrap();
    let actor = lane.inner.ledger.actor(&scope).await.unwrap();
    let sources = actor.sources().unwrap();
    let first_kept = sources.len() - 64;
    let endpoint = json!({"message_id": sources[first_kept - 1].mid, "part_index": 0});
    let head =
        r#"[{"role":"user","content":"Compacted history: the repository builds and tests pass."}]"#;
    let view = json!({
        "view_id": "benchmark-cut", "version": 2, "byte_length": head.len(),
        "sha256": cortexkit_role_compaction_provider::view::sha256(head.as_bytes()),
    });
    let mut answer = vector("compaction")["replacement"].clone();
    answer.as_object_mut().unwrap().remove("channel2_directive");
    answer.as_object_mut().unwrap().remove("bootstrap_complete");
    let compaction = &mut answer["compaction"];
    compaction["compaction_id"] = "benchmark-cut".into();
    compaction["version"] = 2.into();
    compaction["range"] = json!({"from": 0, "to": first_kept});
    compaction["replacement"] = json!([{"role": "user", "content": "Compacted history: the repository builds and tests pass."}]);
    let raw = &mut compaction["raw_view"];
    for field in ["view_id", "version", "byte_length", "sha256"] {
        raw[field] = view[field].clone();
    }
    raw["lineage_id"] = actor.lineage_id().into();
    raw["endpoint"] = endpoint.clone();
    raw["payload"] = json!({"kind": "inline", "bytes": head});
    raw["cut_replacement_ref"] = view;
    raw["retained_tail"] = sources[first_kept..]
        .iter()
        .map(|source| {
            json!({"endpoint": {"message_id": source.mid, "part_index": 0},
               "engine_handle": format!("h{}", source.ordinal)})
        })
        .collect::<Vec<_>>()
        .into();
    answer["coverage"] = json!({"end_mid": sources[first_kept - 1].mid,
        "ordinal": first_kept - 1, "endpoint": endpoint});
    *mc.cut.lock().unwrap() = Some(answer);
    drop(actor);
    let request = CutRequest {
        protocol_version: PROTOCOL_VERSION,
        session_id: "healthy-benchmark".into(),
        agent_id: None,
        trigger: "auto".into(),
        messages: messages
            .iter()
            .enumerate()
            .map(|(index, message)| HookMessage {
                role: message["role"].as_str().unwrap().into(),
                text: message["content"][0]["text"].as_str().unwrap().into(),
                tool_use_ids: Vec::new(),
                tool_result_ids: Vec::new(),
                handle: format!("h{index}"),
            })
            .collect(),
    };
    let response = super::cut::cut(&lane.inner, request).await;
    let CutResponse::Replacement { replacement } = response else {
        panic!("benchmark cut must be installed, got {response:?}");
    };
    assert_eq!(replacement.kept_handles.len(), 64);
    let tail = messages.split_off(first_kept);
    *messages = replacement
        .messages
        .into_iter()
        .map(|message| json!({"role": message.role, "content": message.text}))
        .chain(tail)
        .collect();
}
