//! Opt-in measurements of imported histories, using the real-host rig and its seed copier.

use super::*;
mod number_fill_cost;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

type Fields = BTreeMap<String, String>;
static EVENTS: Mutex<Vec<(String, Fields)>> = Mutex::new(Vec::new());
static PHASE: Mutex<String> = Mutex::new(String::new());
static CLOCK: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();

struct Measurements;
impl tracing::Subscriber for Measurements {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() <= tracing::Level::INFO
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Visit(Fields);
        impl tracing::field::Visit for Visit {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.insert(field.name().into(), format!("{value:?}"));
            }
        }
        let mut fields = Visit(Fields::new());
        event.record(&mut fields);
        fields.0.insert(
            "at_us".into(),
            CLOCK
                .get_or_init(Instant::now)
                .elapsed()
                .as_micros()
                .to_string(),
        );
        fields
            .0
            .insert("target".into(), event.metadata().target().into());
        let phase = PHASE.lock().unwrap().clone();
        // Keep timing and diagnostic fields, never transcript bodies or model requests.
        if matches!(
            fields.0.get("message").map(String::as_str),
            Some(
                "step answer"
                    | "whole transcript read"
                    | "long writer call"
                    | "startup writer pass"
                    | "SESSION_LOCK_HOLD"
                    | "a pass handed the runner messages"
                    | "a moved session's history is taken in from its rows file"
                    | "a moved session's history was taken in from its rows file"
            )
        ) || phase == "moved_first"
            || *event.metadata().level() <= tracing::Level::WARN
        {
            eprintln!("LONG_LOG phase={phase} {}", json!(fields.0));
            EVENTS.lock().unwrap().push((phase, fields.0));
        }
    }
}

fn phase(name: &str) {
    *PHASE.lock().unwrap() = name.into();
    eprintln!("LONG_PHASE {name}");
}

fn stats(values: &[u64]) -> Value {
    if values.is_empty() {
        return json!({"n": 0});
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    let percentile = |p: usize| sorted[(sorted.len() * p).div_ceil(100) - 1];
    json!({"n": sorted.len(), "median_us": percentile(50), "p95_us": percentile(95),
        "max_us": sorted.last().unwrap()})
}

fn emit(item: &str, mut value: Value) {
    value["at_us"] = json!(CLOCK.get_or_init(Instant::now).elapsed().as_micros() as u64);
    eprintln!("LONG_RESULT item={item} {value}");
}

fn memory_kib(field: &str) -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix(field))
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

/// Add the requested size distribution and real tool shapes to the existing copier's
/// rows. Only the test's private OpenCode database is edited, before its restart.
async fn realistic_history(rig: &Rig, id: &str, size: usize) {
    let (mut prompt, mut reply) = cost_shapes(rig).await;
    lengthen_texts(&mut reply, &"r".repeat(1_024));
    prompt["text"] = json!("p".repeat(1_024));
    let seed = rig.binding("ses_costseed");
    let status = rig
        .turn(
            &seed,
            json!({"prompt": "TOOL_TURN", "send_id": "tool-shape"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let stored = server_api(
        rig,
        "GET",
        "/api/session/ses_costseed/message?order=asc",
        None,
    );
    let tool = stored["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|row| row["content"].as_array())
        .flatten()
        .find(|part| part["type"] == "tool")
        .expect("real tool shape")
        .clone();
    seed_cost_history(rig, id, &prompt, &reply, size);
    let mut db = server_store(rig);
    let tx = db.transaction().unwrap();
    let rows: Vec<(String, i64)> = tx
        .prepare("SELECT id,seq FROM session_message WHERE session_id=?1 ORDER BY seq")
        .unwrap()
        .query_map([id], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(rows.len(), size);
    for (n, (mid, _)) in rows.iter().enumerate().filter(|(n, _)| n % 10 == 9) {
        let mut part = tool.clone();
        part["id"] = json!(format!("call_long_{n}"));
        part["state"]["content"] = json!([{"type": "text", "text": "t".repeat(
            if n % 50 == 49 { 200 * 1_024 } else { 128 })}]);
        tx.execute("INSERT INTO session_part(message_id,session_id,ordinal,type,call_id,time_created,time_updated,data)
            SELECT ?1,?2,coalesce(max(ordinal),-1)+1,'tool',?3,1,1,?4 FROM session_part WHERE message_id=?1",
            rusqlite::params![mid,id,format!("call_long_{n}"),part.to_string()]).unwrap();
    }
    tx.commit().unwrap();
    let bytes: u64 = db
        .query_row(
            "SELECT sum(length(CAST(data AS BLOB))) FROM session_message WHERE session_id=?1",
            [id],
            |r| r.get(0),
        )
        .unwrap();
    let parts: u64 = db
        .query_row(
            "SELECT sum(length(CAST(data AS BLOB))) FROM session_part WHERE session_id=?1",
            [id],
            |r| r.get(0),
        )
        .unwrap();
    emit(
        "seed",
        json!({"messages": size, "large_messages": size/50,
        "tool_messages": size/10, "host_json_bytes": bytes+parts}),
    );
}

/// Count session-keyed SQL rows and their value payloads, not SQLite's shared page overhead.
fn store_rows(rig: &Rig, reference: &str) -> Value {
    rig.store
        .with_conn(|conn| {
            let tables = conn
                .prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")?
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut result = BTreeMap::new();
            for table in tables {
                let keyed: bool = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info(?1) WHERE name='session_ref')",
                    [&table],
                    |r| r.get(0),
                )?;
                if !keyed {
                    continue;
                }
                let mut query =
                    conn.prepare(&format!("SELECT * FROM \"{table}\" WHERE session_ref=?1"))?;
                let columns = query.column_count();
                let mut rows = query.query([reference])?;
                let (mut count, mut bytes) = (0u64, 0u64);
                while let Some(row) = rows.next()? {
                    count += 1;
                    for col in 0..columns {
                        use rusqlite::types::ValueRef;
                        bytes += match row.get_ref(col)? {
                            ValueRef::Null => 0,
                            ValueRef::Integer(_) | ValueRef::Real(_) => 8,
                            ValueRef::Text(v) | ValueRef::Blob(v) => v.len() as u64,
                        };
                    }
                }
                if count > 0 {
                    result.insert(table, json!({"rows": count, "payload_bytes": bytes}));
                }
            }
            Ok(json!(result))
        })
        .unwrap()
}

fn disk_bytes(rig: &Rig) -> u64 {
    ["store.db", "store.db-wal", "store.db-shm"]
        .iter()
        .filter_map(|name| std::fs::metadata(rig.root.join(name)).ok())
        .map(|m| m.len())
        .sum()
}

async fn measured_read(
    rig: &Rig,
    binding: &super::super::Binding,
    name: &str,
    method: &str,
    params: Value,
) -> Value {
    phase(name);
    let started = Instant::now();
    let body = json!({"method": method, "params": params}).to_string();
    let answer = rig.runner.dispatch(binding, body.as_bytes()).await;
    let us = started.elapsed().as_micros() as u64;
    match answer {
        Ok(body) => {
            let value: Value = serde_json::from_str(&body).unwrap();
            emit(
                name,
                json!({"wall_us": us, "reply_bytes": body.len(),
                "messages": value["messages"].as_array().map(Vec::len),
                "entries": value["entries"].as_array().map(Vec::len),
                "whole_reads": EVENTS.lock().unwrap().iter().filter(|(p,f)| p == name && f.get("message").map(String::as_str)==Some("whole transcript read")).count()}),
            );
            value
        }
        Err(refusal) => {
            emit(
                name,
                json!({"wall_us": us, "refusal": format!("{refusal:?}")}),
            );
            Value::Null
        }
    }
}

async fn small_steps(
    rig: &Rig,
    binding: &super::super::Binding,
    done: &AtomicBool,
    limit: usize,
    prefix: &str,
) -> Value {
    let mut wall = Vec::new();
    let mut scheduled = Vec::new();
    let mut failures = Vec::new();
    let mut due = tokio::time::Instant::now();
    for n in 0..limit {
        if done.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep_until(due).await;
        let started = Instant::now();
        let status = rig
            .turn_within(
                binding,
                json!({"prompt": "Short measurement reply.",
            "send_id": format!("{prefix}-{n}")}),
                120,
            )
            .await;
        wall.push(started.elapsed().as_micros() as u64);
        scheduled.push(due.elapsed().as_micros() as u64);
        if status["state"] != "completed" {
            failures.push(status);
        }
        due += Duration::from_millis(200);
    }
    json!({"turn_wall": stats(&wall), "scheduled_to_answer": stats(&scheduled), "failures": failures})
}

fn step_fields(phase_name: &str, reference: &str) -> Vec<Fields> {
    EVENTS
        .lock()
        .unwrap()
        .iter()
        .filter(|(p, f)| {
            p == phase_name
                && f.get("message").map(String::as_str) == Some("step answer")
                && f.get("session")
                    .is_some_and(|s| s.trim_matches('"') == reference)
        })
        .map(|(_, f)| f.clone())
        .collect()
}

fn small_answers(phase_name: &str, reference: &str) -> Value {
    let answers = step_fields(phase_name, reference);
    let values: Vec<u64> = answers
        .iter()
        .filter_map(|f| f.get("elapsed_ms")?.parse::<u64>().ok())
        .map(|ms| ms * 1_000)
        .collect();
    stats(&values)
}

fn view(version: u64, cut: &str) -> cortexkit_role_compaction::view::View {
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    View::seal(
        version,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head",
                        Role::User,
                        vec!["MOVED_SUMMARY synthetic coding history.".into()],
                    ),
                },
            ),
            Edit::new(
                version,
                EditOp::Cut {
                    through: cut.into(),
                },
            ),
        ],
    )
}

async fn moved_turn(rig: &Rig, binding: &super::super::Binding, label: &str) -> Value {
    phase(label);
    let started = Instant::now();
    let status = bounded_turn(rig, binding, label).await;
    emit(
        label,
        json!({"wall_us": started.elapsed().as_micros() as u64, "status": status,
        "step_answers": step_fields(label, &native_of(rig, binding))}),
    );
    status
}

fn process_sample(pid: u32) -> Value {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    let fields: Vec<&str> = stat
        .rsplit_once(')')
        .map(|(_, fields)| fields.split_whitespace().collect())
        .unwrap_or_default();
    let ticks = fields
        .get(11)
        .and_then(|v| v.parse::<u64>().ok())
        .zip(fields.get(12).and_then(|v| v.parse::<u64>().ok()))
        .map(|(u, s)| u + s);
    let rss = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|v| v.split_whitespace().next()?.parse::<u64>().ok());
    json!({"pid": pid, "cpu_ticks": ticks, "rss_kib": rss})
}

fn thread_counters() -> Value {
    let mut rows = Vec::new();
    for task in std::fs::read_dir(format!("/proc/{}/task", std::process::id())).unwrap() {
        let task = task.unwrap().path();
        let Ok(stat) = std::fs::read_to_string(task.join("stat")) else {
            continue;
        };
        let Some((_, rest)) = stat.rsplit_once(')') else {
            continue;
        };
        let fields: Vec<&str> = rest.split_whitespace().collect();
        if let (Some(user), Some(system)) = (fields.get(11), fields.get(12)) {
            rows.push(json!({"tid": task.file_name().unwrap().to_str().unwrap(),
                "name": std::fs::read_to_string(task.join("comm")).unwrap_or_default().trim(),
                "user": user.parse::<u64>().unwrap(), "system": system.parse::<u64>().unwrap()}));
        }
    }
    json!(rows)
}

fn owed_state(rig: &Rig, reference: &str) -> Value {
    rig.store.with_conn(|conn| {
        let (rows, owed, without_writing): (u64, u64, u64) = conn.query_row(
            "SELECT count(*), coalesce(sum(mid<>''),0), coalesce(sum(mid<>'' AND json_extract(request,'$.writing') IS NULL),0) FROM harness_runner_output_ref_request WHERE session_ref=?1",
            [reference], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
        let mut query = conn.prepare("SELECT mid,request FROM harness_runner_output_ref_request WHERE session_ref=?1 AND mid<>'' ORDER BY mid LIMIT 3")?;
        let examples = query.query_map([reference], |r| Ok(json!({"mid": r.get::<_, String>(0)?,
            "request": r.get::<_, String>(1)?})))?.collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(json!({"rows": rows, "owed": owed, "without_writing": without_writing, "examples": examples}))
    }).unwrap()
}

fn host_log_offsets(root: &std::path::Path) -> BTreeMap<std::path::PathBuf, u64> {
    let mut found = BTreeMap::new();
    let mut dirs = vec![root.to_owned()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap().flatten() {
            let kind = entry.file_type().unwrap();
            let path = entry.path();
            if kind.is_dir() {
                dirs.push(path);
            } else if kind.is_file()
                && (path.extension().is_some_and(|ext| ext == "log")
                    || matches!(entry.file_name().to_str(), Some("stdout" | "stderr")))
            {
                found.insert(path, entry.metadata().unwrap().len());
            }
        }
    }
    found
}

fn host_log_window(
    rig: &Rig,
    offsets: &BTreeMap<std::path::PathBuf, u64>,
    native: &str,
    label: &str,
) {
    use std::io::{Read, Seek};
    for (path, end) in host_log_offsets(&rig.root) {
        let begin = offsets.get(&path).copied().unwrap_or(0).min(end);
        let mut file = std::fs::File::open(&path).unwrap();
        file.seek(std::io::SeekFrom::Start(begin)).unwrap();
        let mut bytes = Vec::new();
        file.take(1_048_576).read_to_end(&mut bytes).unwrap();
        let text = String::from_utf8_lossy(&bytes);
        let lines: Vec<&str> = text.lines().collect();
        let mut selected = std::collections::BTreeSet::new();
        for (at, line) in lines.iter().enumerate() {
            if line.contains(native) || line.contains("WARN") || line.contains("ERROR") {
                for n in at.saturating_sub(1)..=(at + 1).min(lines.len() - 1) {
                    selected.insert(n);
                }
            }
        }
        emit(
            &format!("{label}_host_log"),
            json!({"path": path.strip_prefix(&rig.root).unwrap(),
            "begin": begin, "end": end, "captured_bytes": bytes.len(),
            "lines": selected.into_iter().map(|n| lines[n]).collect::<Vec<_>>()}),
        );
    }
}

/// Follow the rig's send/replay/status protocol with the same 300-second bound,
/// but report a stuck operation instead of losing the remaining measurements.
async fn bounded_turn(rig: &Rig, binding: &super::super::Binding, label: &str) -> Value {
    let start = Instant::now();
    let deadline = start + Duration::from_secs(300);
    let host_pid = held_record(rig).host.unwrap().identity.pid;
    let offsets = host_log_offsets(&rig.root);
    let native = native_of(rig, binding);
    emit(
        &format!("{label}_host_log_sources"),
        json!({"files": offsets.keys().map(|p| p.strip_prefix(&rig.root).unwrap()).collect::<Vec<_>>(),
        "stdout": std::fs::read_link(format!("/proc/{host_pid}/fd/1")).ok(),
        "stderr": std::fs::read_link(format!("/proc/{host_pid}/fd/2")).ok()}),
    );
    let snapshots = || {
        let mut value = json!({"elapsed_us": start.elapsed().as_micros() as u64,
        "module": process_sample(std::process::id()), "host": process_sample(host_pid)});
        if std::env::var_os("THALAMUS_LONG_PATCHED").is_some() {
            value["threads"] = thread_counters();
        }
        value
    };
    emit(&format!("{label}_process_start"), snapshots());
    let mut last_sample = Instant::now();
    let send = json!({"prompt": "Short moved-session measurement reply.", "send_id": label});
    let mut run_id = Value::Null;
    let mut accepted = false;
    loop {
        let method = if run_id.is_null() {
            "session.send"
        } else {
            "run.status"
        };
        let params = if run_id.is_null() {
            send.clone()
        } else {
            json!({"run_id": run_id})
        };
        let request = json!({"method": method, "params": params}).to_string();
        let reply = match rig.runner.dispatch(binding, request.as_bytes()).await {
            Ok(body) => serde_json::from_str::<Value>(&body).unwrap(),
            Err(refusal) => {
                return json!({"state": "measurement_refusal", "refusal": format!("{refusal:?}")})
            }
        };
        if !accepted {
            emit(
                &format!("{label}_send_accepted"),
                json!({"reply": reply, "processes": snapshots()}),
            );
            accepted = true;
        }
        if !reply["run_id"].is_null() && run_id.is_null() {
            run_id = reply["run_id"].clone();
            emit(
                &format!("{label}_run_started"),
                json!({"reply": reply, "processes": snapshots()}),
            );
            if std::env::var_os("THALAMUS_LONG_PATCHED").is_some() {
                emit(
                    &format!("{label}_owed_at_run_start"),
                    owed_state(rig, &binding.session_ref().unwrap()),
                );
            }
        } else if !run_id.is_null() && !matches!(reply["state"].as_str(), Some("active" | "paused"))
        {
            host_log_window(rig, &offsets, &native, label);
            emit(&format!("{label}_process_end"), snapshots());
            return reply;
        }
        if last_sample.elapsed() >= Duration::from_secs(5) {
            emit(&format!("{label}_process_sample"), snapshots());
            last_sample = Instant::now();
        }
        if Instant::now() >= deadline {
            host_log_window(rig, &offsets, &native, label);
            emit(&format!("{label}_process_end"), snapshots());
            return json!({"state": "measurement_timeout", "limit_seconds": 300, "last_reply": reply});
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn entry_reads(rig: &Rig, head: &CostHead, size: usize, prefix: &str) {
    let reference = head.binding.session_ref().unwrap();
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let newest = rig
        .runner
        .store
        .snapshot(&reference, |tx| tx.entry_catalog(&session.lineage))
        .unwrap()
        .end
        - 1;
    measured_read(rig, &head.provider, &format!("{prefix}_entries_newest"), "session.entries",
        json!({"select": {"by": "after", "after_ordinal": newest-512, "limit": 512}, "detail": "compact"})).await;
    let middle = measured_read(rig, &head.provider, &format!("{prefix}_entries_middle"), "session.entries",
        json!({"select": {"by": "after", "after_ordinal": size/2, "limit": 512}, "detail": "compact"})).await;
    let names: Vec<Value> = middle["entries"]
        .as_array()
        .into_iter()
        .flatten()
        .take(256)
        .map(|entry| entry["mid"].clone())
        .collect();
    let named = format!("{prefix}_entries_named");
    if names.len() == 256 {
        measured_read(
            rig,
            &head.provider,
            &named,
            "session.entries",
            json!({"select": {"by": "mids", "mids": names}, "detail": "compact"}),
        )
        .await;
    } else {
        emit(
            &named,
            json!({"not_made": "middle page yielded fewer than 256 entry ids"}),
        );
    }
}

async fn measure(size: usize) {
    let patched_only = std::env::var_os("THALAMUS_LONG_PATCHED").is_some();
    let profile_only = std::env::var_os("THALAMUS_LONG_PROFILE").is_some();
    let reduced =
        patched_only || profile_only || std::env::var_os("THALAMUS_LONG_REDUCED").is_some();
    tracing::subscriber::set_global_default(Measurements).expect("run this measurement alone");
    assert_eq!(
        std::env::consts::OS,
        "linux",
        "measurement reads Linux process counters"
    );
    emit(
        "configuration",
        json!({"size": size, "reduced": reduced, "profile_only": profile_only, "patched_only": patched_only, "debug_assertions": cfg!(debug_assertions),
        "model": "loopback stand-in", "cadence_ms": 200, "runtime_workers": 2,
        "clock_ticks_per_second": String::from_utf8(std::process::Command::new("getconf").arg("CLK_TCK").output().unwrap().stdout).unwrap().trim(),
        "cgroup_memory_max": std::fs::read_to_string("/sys/fs/cgroup/memory.max").ok()}),
    );
    phase("prepare");
    let mc = Arc::new(super::super::test_providers::Mc::default());
    let mut rig = Rig::start_with(&format!("long-session-{size}"), Some(mc.clone())).await;
    let id = format!("ses_long{size:06}");
    realistic_history(&rig, &id, size).await;
    let last: String = server_store(&rig)
        .query_row(
            "SELECT id FROM session_message WHERE session_id=?1 ORDER BY seq DESC LIMIT 1",
            [&id],
            |r| r.get(0),
        )
        .unwrap();
    rig.restart().await;
    let folder = rig.root.join("moved-views");
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(
        folder.join(format!("{id}.json")),
        serde_json::to_vec(&json!({
        "view": view(1, &last), "tag_checkpoint": 1_000_000}))
        .unwrap(),
    )
    .unwrap();
    super::super::test_providers::attach_with_moved_views(
        &rig.runner,
        &rig.store,
        &mc,
        Some(folder.clone()),
    );
    let small = rig.binding("ses_smallcost");
    let status = rig
        .turn(
            &small,
            json!({"prompt": "Small session warmup.", "send_id": "warmup",
        "plan": plan(&["prefrontal-core"]), "model": model()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let small_ref = native_of(&rig, &small);
    phase("baseline");
    let baseline = small_steps(&rig, &small, &AtomicBool::new(false), 50, "baseline").await;
    emit(
        "small_baseline",
        json!({"turns": baseline, "step_answer": small_answers("baseline", &small_ref)}),
    );
    let before_disk = disk_bytes(&rig);
    let before_writes = rig.runner.store.write_transactions();
    let done = AtomicBool::new(false);
    let monitor_done = Arc::new(AtomicBool::new(false));
    let stopped = monitor_done.clone();
    // A separate OS thread continues to sample while a synchronous writer occupies
    // an async worker. The process's peak resident memory (VmHWM) is also
    // reported, including fixture preparation.
    let monitor = std::thread::spawn(move || {
        let mut peak = 0;
        while !stopped.load(Ordering::SeqCst) {
            peak = peak.max(memory_kib("VmRSS:"));
            std::thread::sleep(Duration::from_millis(10));
        }
        peak
    });
    phase("arrival");
    let owed_monitor = if patched_only {
        emit(
            "patched_arrival_begin",
            json!({"process": process_sample(std::process::id()), "threads": thread_counters()}),
        );
        // Observe the OpenCode intake driver's committed output-reference work. A
        // second resolver beside it would change the pass whose cost is measured.
        let store = rig.store.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let monitor = std::thread::spawn(move || {
            let mut prior = BTreeMap::new();
            while !stopped.load(Ordering::SeqCst) {
                let counts: BTreeMap<String, u64> = store.with_conn(|conn| {
                    let mut query = conn.prepare("SELECT session_ref,count(*) FROM harness_runner_output_ref_request WHERE mid<>'' GROUP BY session_ref")?;
                    let rows = query.query_map([], |r| Ok((r.get(0)?,r.get(1)?)))?;
                    rows.collect()
                }).unwrap();
                if counts != prior {
                    emit("owed_transition", json!({"counts": counts}));
                    prior = counts;
                }
                std::thread::sleep(Duration::from_millis(100));
            }
        });
        Some((stop, monitor))
    } else {
        None
    };
    let started = Instant::now();
    let arrival = async {
        // Moved-head tests first call host_start on the already existing server
        // session, then adopt it. CostHead follows that same path and waits for
        // session.read to serve the final seeded ordinal.
        let (head, cpu) = CostHead::start_on(&rig, &id, size, wide_model()).await;
        let reference = head.binding.session_ref().unwrap();
        let session = rig.runner.session(&reference).unwrap().unwrap();
        let ordinal = rig
            .runner
            .store
            .snapshot(&reference, |tx| tx.entry_ordinal(&session.lineage, &last))
            .unwrap()
            .unwrap();
        let final_row = rig
            .call(
                &head.binding,
                "session.read",
                json!({"from_ordinal": ordinal, "limit": 1}),
            )
            .await;
        assert_eq!(
            final_row["messages"][0]["mid"], last,
            "final seeded message is readable"
        );
        done.store(true, Ordering::SeqCst);
        monitor_done.store(true, Ordering::SeqCst);
        (
            head,
            cpu,
            started.elapsed().as_micros() as u64,
            rig.runner.store.write_transactions() - before_writes,
        )
    };
    let ((head, cpu, wall, writes), competing) = tokio::join!(
        arrival,
        small_steps(&rig, &small, &done, usize::MAX, "arrival")
    );
    monitor_done.store(true, Ordering::SeqCst);
    let peak = monitor.join().unwrap();
    let logs: Vec<Fields> = EVENTS
        .lock()
        .unwrap()
        .iter()
        .filter(|(p, f)| {
            p == "arrival"
                && matches!(
                    f.get("message").map(String::as_str),
                    Some("whole transcript read" | "long writer call")
                )
        })
        .map(|(_, f)| f.clone())
        .collect();
    emit(
        "arrival",
        json!({"wall_us": wall, "cpu_us": cpu, "module_write_transactions": writes,
        "peak_sampled_rss_kib": peak, "process_hwm_kib": memory_kib("VmHWM:"),
        "writer_duration_hook": null, "arrival_logs": logs, "small": competing,
        "small_step_answer": small_answers("arrival", &small_ref)}),
    );
    let reference = head.binding.session_ref().unwrap();
    if patched_only {
        emit("owed_after_arrival", owed_state(&rig, &reference));
    }
    if !patched_only {
        phase("store_size");
        emit(
            "store_size",
            json!({"tables": store_rows(&rig, &reference),
            "module_files_growth_bytes": disk_bytes(&rig).saturating_sub(before_disk),
            "module_files_total_bytes": disk_bytes(&rig)}),
        );
    }
    if !reduced {
        measured_read(&rig, &head.binding, "head", "session.head", json!({})).await;
        measured_read(
            &rig,
            &head.binding,
            "history_newest",
            "session.history",
            json!({"limit": 50}),
        )
        .await;
        measured_read(
            &rig,
            &head.binding,
            "history_middle",
            "session.history",
            json!({"before_ordinal": size/2+1, "limit": 50}),
        )
        .await;
        measured_read(
            &rig,
            &head.binding,
            "read_middle",
            "session.read",
            json!({"from_ordinal": size/2, "limit": 1}),
        )
        .await;
        let compaction = rig.runner.compaction().unwrap();
        assert!(compaction.sessions.moved(&reference).unwrap().is_none());
        assert!(compaction
            .sessions
            .window_state(&reference)
            .unwrap()
            .view
            .is_none());
        emit(
            "plain_control",
            json!({"moved": false, "applied_view": null}),
        );
        entry_reads(&rig, &head, size, "plain").await;
    }

    let first = moved_turn(&rig, &head.binding, "moved_first").await;
    if patched_only {
        emit("owed_after_first_run", owed_state(&rig, &reference));
        if first["state"] == "completed" && std::env::var_os("THALAMUS_LONG_FINAL").is_none() {
            let later = Instant::now();
            rig.runner
                .record_opencode2_output_refs(&reference, &[])
                .await;
            emit(
                "later_reference_pass",
                json!({"wall_us": later.elapsed().as_micros() as u64,
                "owed_after": owed_state(&rig, &reference)}),
            );
            moved_turn(&rig, &head.binding, "patched_warm").await;
        } else if first["state"] != "completed" {
            emit(
                "later_reference_pass",
                json!({"not_made": "first run did not complete"}),
            );
        }
        if std::env::var_os("THALAMUS_LONG_FINAL").is_none() {
            emit("owed_after_warm_run", owed_state(&rig, &reference));
        }
        if let Some((stop, monitor)) = owed_monitor {
            stop.store(true, Ordering::SeqCst);
            monitor.join().unwrap();
        }
        phase("shutdown");
        rig.running.shutdown().await;
        return;
    }
    if profile_only {
        phase("shutdown");
        rig.running.shutdown().await;
        return;
    }
    if first["state"] == "completed" {
        moved_turn(&rig, &head.binding, "moved_warm").await;
        emit(
            "moved_reads_state",
            json!({"moved": rig.runner.compaction().unwrap().sessions.moved(&reference).unwrap().is_some(),
            "applied_version": rig.runner.compaction().unwrap().sessions.window_state(&reference).unwrap().view.map(|v| v.version)}),
        );
        if !reduced {
            entry_reads(&rig, &head, size, "moved").await;
        }
        let page = rig
            .call(
                &head.binding,
                "session.read",
                json!({"from_ordinal": size+2, "limit": 1}),
            )
            .await;
        let cut = page["messages"][0]["mid"].as_str().unwrap();
        measured_read(
            &rig,
            &head.provider,
            "later_view",
            "session.apply_view",
            json!({"view": view(2, cut)}),
        )
        .await;
        moved_turn(&rig, &head.binding, "later_first").await;
        moved_turn(&rig, &head.binding, "later_warm").await;
    }
    phase("restart");
    let restart = Instant::now();
    rig.restart().await;
    let recovery_wall = restart.elapsed().as_micros() as u64;
    let recovery_writes = rig.runner.store.write_transactions();
    super::super::test_providers::attach_with_moved_views(
        &rig.runner,
        &rig.store,
        &mc,
        Some(folder),
    );
    measured_read(
        &rig,
        &head.binding,
        "restart_head",
        "session.head",
        json!({}),
    )
    .await;
    let head_wall = restart.elapsed().as_micros() as u64;
    let restart_status = moved_turn(&rig, &head.binding, "restart_step").await;
    emit(
        "restart",
        json!({"recovery_us": recovery_wall, "until_head_us": head_wall,
        "until_step_us": if restart_status["state"] == "completed" { Some(restart.elapsed().as_micros() as u64) } else { None },
        "attempt_elapsed_us": restart.elapsed().as_micros() as u64, "new_runner_write_transactions": recovery_writes}),
    );
    if !reduced {
        // Make a real later view invalid by undoing a message it drops, following
        // the moved-head regression test. No production state is bypassed.
        let page = rig.call(&head.provider, "session.entries", json!({"select": {"by": "after", "after_ordinal": size, "limit": 512}, "detail": "compact"})).await;
        if let Some(prompt) = page["entries"]
            .as_array()
            .and_then(|entries| entries.iter().rev().find(|e| e["role"] == "user"))
        {
            use cortexkit_role_compaction::view::{Edit, EditOp};
            let prompt = prompt["mid"].as_str().unwrap().to_owned();
            let mut next = view(3, &last);
            next.edits.push(Edit::new(
                3,
                EditOp::Drop {
                    mid: prompt.clone(),
                    part: None,
                },
            ));
            let next = cortexkit_role_compaction::view::View::seal(3, next.edits);
            rig.call(&head.provider, "session.apply_view", json!({"view": next}))
                .await;
            moved_turn(&rig, &head.binding, "before_undo").await;
            let version = rig
                .runner
                .session(&reference)
                .unwrap()
                .unwrap()
                .history_version;
            server_api(
                &rig,
                "POST",
                &format!("/api/session/{id}/revert/stage"),
                Some(&json!({"messageID": prompt})),
            );
            server_api(
                &rig,
                "POST",
                &format!("/api/session/{id}/revert/commit"),
                None,
            );
            let deadline = Instant::now() + Duration::from_secs(20);
            while rig
                .runner
                .session(&reference)
                .unwrap()
                .unwrap()
                .history_version
                == version
                && Instant::now() < deadline
            {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            let before = rig.captures().len();
            let status = moved_turn(&rig, &head.binding, "no_view").await;
            emit(
                "no_view",
                json!({"status": status, "model_calls": rig.captures().len() - before,
            "applied": rig.runner.compaction().unwrap().sessions.window_state(&reference).unwrap().view.map(|v| v.version)}),
            );
        } else {
            emit("no_view", json!({"not_made": "no post-move prompt found"}));
        }
    }
    phase("retained_answers");
    let answers = rig.store.with_conn(|conn| {
        let mut query = conn.prepare("SELECT route, count(*), sum(length(answer))/1024, max(length(answer))/1024 FROM harness_runner_request_answers GROUP BY route")?;
        let rows = query.query_map([], |r| Ok(json!({"route": r.get::<_, String>(0)?,
            "count": r.get::<_, u64>(1)?, "sum_kib": r.get::<_, u64>(2)?, "max_kib": r.get::<_, u64>(3)?})))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    });
    match answers {
        Ok(rows) => emit("retained_answers", json!({"rows": rows})),
        Err(error) => emit("retained_answers", json!({"error": error.to_string()})),
    }
    phase("shutdown");
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "measurement: real OpenCode 2.2.3, Linux, release, run alone with output"]
async fn opencode2_runner_cost_at_48000_messages() {
    measure(48_000).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "measurement: real OpenCode 2.2.3, Linux, release, run alone with output"]
async fn opencode2_runner_cost_at_123000_messages() {
    measure(123_000).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "measurement: real OpenCode 2.2.3, Linux, release, run alone with output"]
async fn opencode2_runner_cost_at_240000_messages() {
    measure(240_000).await;
}

/// Save session `id`'s messages from the server's API, oldest first, one per line, as a
/// move saves them, and place the file in the module's data folder with
/// `install-moved-rows`. Each page is written out as it is read.
fn save_rows(rig: &Rig, id: &str) -> (usize, u64) {
    use std::io::Write;
    let from = rig.root.join(format!("{id}-rows.jsonl"));
    let mut out = std::io::BufWriter::new(std::fs::File::create(&from).unwrap());
    let mut path = format!("/api/session/{id}/message?limit=200&order=asc");
    let mut lines = 0;
    loop {
        let page = server_api(rig, "GET", &path, None);
        for row in page["data"].as_array().unwrap_or_else(|| panic!("{page}")) {
            writeln!(out, "{row}").unwrap();
            lines += 1;
        }
        match page["cursor"]["next"].as_str() {
            Some(next) => path = format!("/api/session/{id}/message?limit=200&cursor={next}"),
            None => break,
        }
    }
    out.flush().unwrap();
    drop(out);
    let bytes = std::fs::metadata(&from).unwrap().len();
    let args = [
        "--data".into(),
        rig.root.clone().into_os_string(),
        "--session".into(),
        id.into(),
        "--from".into(),
        from.clone().into_os_string(),
    ];
    assert_eq!(crate::moved_rows::run(args.to_vec()), 0);
    std::fs::remove_file(&from).unwrap();
    (lines, bytes)
}

/// A moved session of `size` messages of realistic size taken in from its rows file while
/// a small session runs turns: the intake's time and longest store write, the small
/// session's turn times meanwhile, the module's peak memory, and every request the module
/// made of the server, in number and reply bytes.
async fn measure_moved_rows(size: usize) {
    use thalamus_harness_opencode::http::recorded;
    tracing::subscriber::set_global_default(Measurements).expect("run this measurement alone");
    assert_eq!(
        std::env::consts::OS,
        "linux",
        "measurement reads Linux process counters"
    );
    emit(
        "configuration",
        json!({"size": size, "debug_assertions": cfg!(debug_assertions),
            "batch": crate::opencode2::driver::moved::BATCH, "model": "loopback stand-in"}),
    );
    phase("prepare");
    let mc = Arc::new(super::super::test_providers::Mc::default());
    let mut rig = Rig::start_with(&format!("moved-rows-cost-{size}"), Some(mc.clone())).await;
    let id = format!("ses_rows{size:06}");
    realistic_history(&rig, &id, size).await;
    rig.restart().await;
    let (lines, bytes) = save_rows(&rig, &id);
    emit("rows_file", json!({"lines": lines, "bytes": bytes}));
    let small = rig.binding("ses_smallrows");
    let status = rig
        .turn(
            &small,
            json!({"prompt": "Small session warmup.", "send_id": "warmup",
                "plan": plan(&["prefrontal-core"]), "model": model()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let small_ref = native_of(&rig, &small);
    phase("baseline");
    let baseline = small_steps(&rig, &small, &AtomicBool::new(false), 50, "baseline").await;
    emit(
        "small_baseline",
        json!({"turns": baseline, "step_answer": small_answers("baseline", &small_ref)}),
    );
    let done = AtomicBool::new(false);
    let monitor_done = Arc::new(AtomicBool::new(false));
    let stopped = monitor_done.clone();
    let monitor = std::thread::spawn(move || {
        let mut peak = 0;
        while !stopped.load(Ordering::SeqCst) {
            peak = peak.max(memory_kib("VmRSS:"));
            std::thread::sleep(Duration::from_millis(10));
        }
        peak
    });
    let before_rss = memory_kib("VmRSS:");
    let every = recorded::all();
    let session = recorded::session(&id);
    phase("arrival");
    let started = Instant::now();
    let arrival = async {
        let (head, cpu) = CostHead::start_on(&rig, &id, size, wide_model()).await;
        done.store(true, Ordering::SeqCst);
        monitor_done.store(true, Ordering::SeqCst);
        (head, cpu, started.elapsed().as_micros() as u64)
    };
    let ((_head, cpu, wall), competing) = tokio::join!(
        arrival,
        small_steps(&rig, &small, &done, usize::MAX, "arrival")
    );
    monitor_done.store(true, Ordering::SeqCst);
    let peak = monitor.join().unwrap();
    let logs: Vec<Fields> = EVENTS
        .lock()
        .unwrap()
        .iter()
        .filter(|(p, f)| {
            p == "arrival"
                && matches!(
                    f.get("message").map(String::as_str),
                    Some(
                        "a moved session's history is taken in from its rows file"
                            | "a moved session's history was taken in from its rows file"
                            | "long writer call"
                            | "whole transcript read"
                            | "a pass handed the runner messages"
                    )
                )
        })
        .map(|(_, f)| f.clone())
        .collect();
    let requests = every.requests();
    let mut kinds: BTreeMap<String, (u64, u64)> = BTreeMap::new();
    for request in &requests {
        let path = request.path.split('?').next().unwrap_or_default();
        let kind = if path.ends_with("/message") {
            "list"
        } else if path.contains("/message/") {
            "message_by_id"
        } else if path == "/api/session/active" {
            "active"
        } else {
            path
        };
        let entry = kinds
            .entry(format!("{} {kind}", request.method))
            .or_default();
        entry.0 += 1;
        entry.1 += request.reply_bytes.unwrap_or_default();
    }
    emit(
        "moved_rows_arrival",
        json!({"wall_us": wall, "cpu_us": cpu, "rss_before_kib": before_rss,
            "peak_sampled_rss_kib": peak, "process_hwm_kib": memory_kib("VmHWM:"),
            "logs": logs, "small": competing,
            "small_step_answer": small_answers("arrival", &small_ref),
            "requests": {"count": requests.len(), "reply_bytes": every.reply_bytes(),
                "by_kind": kinds},
            "session_requests": {"lists": session.lists().len(),
                "lists_past_the_first_page": session.lists().iter().filter(|list| list.cursor.is_some()).count(),
                "by_id": session.reads_by_id().len(),
                "count": session.requests().len(), "reply_bytes": session.reply_bytes()}}),
    );
    phase("shutdown");
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "measurement: real OpenCode 2.2.3, Linux, release, run alone with output"]
async fn opencode2_moved_rows_intake_cost_at_123000_messages() {
    measure_moved_rows(123_000).await;
}

#[test]
fn latency_percentiles_use_nearest_rank_and_keep_the_maximum() {
    assert_eq!(stats(&[]), json!({"n": 0}));
    assert_eq!(
        stats(&[9, 1, 5, 3]),
        json!({"n": 4, "median_us": 3, "p95_us": 9, "max_us": 9})
    );
    let values: Vec<u64> = (1..=100).rev().collect();
    assert_eq!(
        stats(&values),
        json!({"n": 100, "median_us": 50, "p95_us": 95, "max_us": 100})
    );
}
