//! What a long imported chat's first history intake costs: a head adopted on a session
//! whose whole history is only on the server, as a chat brought in from another program
//! is, with no rows file beside it.

use super::*;
use crate::runner::tests_intake_cost as cost;

/// A plan whose session record is about as large as an agent's main session's: 50 tools
/// with long descriptions and schemas. The record is read again and again during an
/// intake, so a small one would hide what those reads cost.
fn main_session_plan(rig: &Rig) -> Value {
    let mut tools = Vec::new();
    for n in 0..50 {
        let name = format!("tool{n:02}");
        tools.push(json!({"name": name, "capabilities": []}));
        let key = ("aft".to_owned(), name);
        rig.provider.tool_descriptions.lock().unwrap().insert(
            key.clone(),
            "Read or update the selected project resource. Validate the path first. ".repeat(24),
        );
        rig.provider.tool_schemas.lock().unwrap().insert(
            key,
            json!({"type": "object", "properties": {
                "path": {"type": "string", "description": "The project-relative path. ".repeat(6)},
                "content": {"type": "string", "description": "The new content. ".repeat(10)},
            }, "required": ["path"], "additionalProperties": false}),
        );
    }
    let mut plan = plan(&["prefrontal-core"]);
    plan["tool_items"] = json!([{"provider": "aft", "params": {}}]);
    plan["composition"]["providers"] = json!([
        {"provider": "aft", "tools": tools},
        {"provider": "prefrontal-core", "tools": []}
    ]);
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan
}

/// How long a synced 4 KiB write takes in `folder`: what each commit of a store there
/// waits for at least.
fn sync_us(folder: &std::path::Path) -> Value {
    use std::io::Write;
    let path = folder.join("sync-probe");
    let mut file = std::fs::File::create(&path).unwrap();
    let took: Vec<u64> = (0..200)
        .map(|_| {
            let started = Instant::now();
            file.write_all(&[7; 4096]).unwrap();
            file.sync_data().unwrap();
            started.elapsed().as_micros() as u64
        })
        .collect();
    std::fs::remove_file(path).unwrap();
    stats(&took)
}

/// When the measured chat's turns were typed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Typed {
    /// Before the runner took the chat over, as in any imported chat: no turn of it is a
    /// run of the runner's.
    Earlier,
    /// After, by the messages' own times: each turn is a run the person started, which the
    /// runner starts, announces and ends while it takes the history in.
    Since,
}

/// Give session `id`'s copied messages times of their own, one millisecond apart, a turn
/// after the answer before it, from `start_ms` on.
fn stamp_history(rig: &Rig, id: &str, start_ms: u64) {
    let db = server_store(rig);
    db.execute(
        "UPDATE session_message SET time_created=?2+seq, time_updated=?2+seq,
            data=json_set(data,'$.time.created',?2+seq) WHERE session_id=?1",
        rusqlite::params![id, start_ms as i64],
    )
    .unwrap();
    db.execute(
        "UPDATE session_message SET data=json_set(data,'$.time.completed',time_created)
            WHERE session_id=?1 AND type='assistant'",
        [id],
    )
    .unwrap();
}

/// Take in `size` messages and print the whole time, the module's processor time, each
/// part's time, the store's writes and reads by the line that made them, and the time
/// each further 1,000 messages took.
async fn measure_intake(size: usize, typed: Typed) {
    tracing::subscriber::set_global_default(Measurements).expect("run this measurement alone");
    phase("prepare");
    let mc = Arc::new(super::super::super::test_providers::Mc::default());
    let mut rig = Rig::start_with(&format!("intake-cost-{size}"), Some(mc)).await;
    let id = format!("ses_take{size:06}");
    realistic_history(&rig, &id, size).await;
    stamp_history(
        &rig,
        &id,
        match typed {
            Typed::Earlier => 1_780_000_000_000,
            Typed::Since => {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis() as u64
                    + 3_600_000
            }
        },
    );
    rig.restart().await;
    let synchronous: i64 = rig
        .store
        .with_conn(|conn| conn.query_row("PRAGMA synchronous", [], |row| row.get(0)))
        .unwrap();
    emit(
        "configuration",
        json!({"size": size, "typed": format!("{typed:?}"), "debug_assertions": cfg!(debug_assertions),
            "processors": std::thread::available_parallelism().map(usize::from).ok(),
            "store_folder": rig.root, "store_synchronous": synchronous,
            "synced_write": sync_us(&rig.root),
            "load": std::fs::read_to_string("/proc/loadavg").unwrap_or_default().trim()}),
    );
    let plan = main_session_plan(&rig);
    // Another chat's writes meet this intake at the store's one writer.
    let done = Arc::new(AtomicBool::new(false));
    let progress = {
        let (store, done, id) = (rig.store.clone(), done.clone(), id.clone());
        std::thread::spawn(move || {
            let started = Instant::now();
            let mut reached = Vec::new();
            while !done.load(Ordering::SeqCst) {
                let stored = store
                    .with_read(|conn| {
                        conn.query_row(
                            "SELECT coalesce(max(l.host_count),0) FROM harness_runner_lineage l
                             JOIN harness_runner_session s ON s.session_ref=l.session_ref
                             WHERE json_extract(s.record,'$.host.native_id')=?1",
                            [&id],
                            |row| read_u64(row, 0),
                        )
                    })
                    .unwrap();
                let at = started.elapsed().as_millis() as u64;
                while stored / 1_000 > reached.len() as u64 {
                    reached.push(at);
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            reached
        })
    };
    let other = {
        let (runner, done) = (rig.runner.clone(), done.clone());
        std::thread::spawn(move || {
            let mut took = Vec::new();
            while !done.load(Ordering::SeqCst) {
                let started = Instant::now();
                runner.store.write("another-chat", |_| Ok(())).unwrap();
                took.push(started.elapsed().as_micros() as u64);
                std::thread::sleep(Duration::from_millis(20));
            }
            took
        })
    };
    let host = held_record(&rig).host.unwrap().identity.pid;
    let host_before = process_sample(host);
    phase("intake");
    let before = rig.runner.store.write_transactions();
    cost::start();
    let cpu = process_cpu_us();
    let started = Instant::now();
    let (head, _) = CostHead::start_planned(&rig, &id, size, wide_model(), plan).await;
    let reference = head.binding.session_ref().unwrap();
    while rig.runner.intake_running(&reference) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let wall = started.elapsed();
    let cpu = process_cpu_us() - cpu;
    let spent = cost::stop();
    let writes = rig.runner.store.write_transactions() - before;
    done.store(true, Ordering::SeqCst);
    let reached = progress.join().unwrap();
    let others = other.join().unwrap();
    let per_thousand: Vec<u64> = reached
        .iter()
        .scan(0, |last, at| Some(at - std::mem::replace(last, *at)))
        .collect();
    let mut by_time: Vec<_> = spent.iter().collect();
    by_time.sort_by_key(|(_, spent)| std::cmp::Reverse(spent.total));
    let shown = |kind: &str| -> Vec<Value> {
        by_time
            .iter()
            .filter(|(name, _)| name.starts_with(kind))
            .take(14)
            .map(|(name, spent)| {
                json!({"at": name, "calls": spent.calls, "ms": spent.total.as_millis() as u64,
                    "longest_us": spent.longest.as_micros() as u64})
            })
            .collect()
    };
    let total = |kind: &str| -> u64 {
        spent
            .iter()
            .filter(|(name, _)| name.starts_with(kind))
            .map(|(_, spent)| spent.total.as_millis() as u64)
            .sum()
    };
    for kind in [
        "part ",
        "writer held ",
        "writer commit ",
        "writer wait ",
        "read ",
    ] {
        for line in shown(kind) {
            eprintln!("LONG_SPENT size={size} {line}");
        }
    }
    let record: u64 = rig
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT length(record) FROM harness_runner_session WHERE session_ref=?1",
                [&reference],
                |row| read_u64(row, 0),
            )
        })
        .unwrap();
    emit(
        "intake",
        json!({"size": size, "wall_ms": wall.as_millis() as u64, "cpu_ms": cpu / 1_000,
            "us_per_message": wall.as_micros() as u64 / size as u64,
            "cpu_us_per_message": cpu / size as u64,
            "write_transactions": writes,
            "writer_held_ms": total("writer held "),
            "writer_commit_ms": total("writer commit "),
            "writer_wait_ms": total("writer wait "),
            "reads_ms": total("read "),
            "longest_writer_held_us": spent.iter()
                .filter(|(name, _)| name.starts_with("writer held "))
                .map(|(_, spent)| spent.longest.as_micros() as u64).max(),
            "another_chats_writes": stats(&others),
            "typed": format!("{typed:?}"),
            "session_record_bytes": record,
            "ms_per_1000": per_thousand,
            "host_before": host_before, "host_after": process_sample(host),
            "process_hwm_kib": memory_kib("VmHWM:")}),
    );
    phase("shutdown");
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "measurement: real OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN, Linux, release, run alone with output"]
async fn opencode2_first_intake_cost_at_2000_messages() {
    measure_intake(2_000, Typed::Earlier).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "measurement: real OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN, Linux, release, run alone with output"]
async fn opencode2_first_intake_cost_at_20000_messages() {
    measure_intake(20_000, Typed::Earlier).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "measurement: real OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN, Linux, release, run alone with output"]
async fn opencode2_first_intake_cost_at_60000_messages() {
    measure_intake(60_000, Typed::Earlier).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "measurement: real OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN, Linux, release, run alone with output"]
async fn opencode2_first_intake_cost_at_140000_messages() {
    measure_intake(140_000, Typed::Earlier).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "measurement: real OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN, Linux, release, run alone with output"]
async fn opencode2_first_intake_cost_of_2000_messages_typed_since() {
    measure_intake(2_000, Typed::Since).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "measurement: real OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN, Linux, release, run alone with output"]
async fn opencode2_first_intake_cost_of_20000_messages_typed_since() {
    measure_intake(20_000, Typed::Since).await;
}
