//! Opt-in real-server measurements; no shipping pacing or reader is replaced.

use super::*;
use crate::runner::store::harness_content::HarnessContent;
use futures_util::StreamExt;
use std::collections::HashMap;

type Reads = Arc<Mutex<Vec<(u64, u64, usize)>>>;

/// Time the production reader, including its runtime handoff and JSON decoding.
struct TimedReader {
    inner: Arc<dyn HarnessContent>,
    reads: Reads,
    reference: String,
}

impl HarnessContent for TimedReader {
    fn requires_live_host(&self) -> bool {
        self.inner.requires_live_host()
    }
    fn profile(&self) -> &'static str {
        self.inner.profile()
    }
    fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String> {
        self.inner.messages(mids)
    }
    fn messages_later(
        self: Arc<Self>,
        mids: Vec<String>,
    ) -> futures_util::future::BoxFuture<'static, Result<HashMap<String, Value>, String>> {
        let n = mids.len();
        let reads = self.reads.clone();
        let reference = self.reference.clone();
        let started = now_us();
        let future = self.inner.clone().messages_later(mids);
        Box::pin(async move {
            let answer = future.await;
            let ended = now_us();
            reads.lock().unwrap().push((started, ended, n));
            emit(
                "fill_host_read",
                json!({"session": reference, "start_us": started,
                "end_us": ended, "messages": n, "ok": answer.is_ok()}),
            );
            answer
        })
    }
    fn messages_run_later(
        self: Arc<Self>,
        mids: Vec<String>,
        previous: Option<String>,
        full_pages: bool,
    ) -> futures_util::future::BoxFuture<'static, Result<HashMap<String, Value>, String>> {
        let n = mids.len();
        let reads = self.reads.clone();
        let reference = self.reference.clone();
        let started = now_us();
        let future = self
            .inner
            .clone()
            .messages_run_later(mids, previous, full_pages);
        Box::pin(async move {
            let answer = future.await;
            let ended = now_us();
            reads.lock().unwrap().push((started, ended, n));
            emit(
                "fill_host_read",
                json!({"session": reference, "start_us": started,
                "end_us": ended, "messages": n, "ok": answer.is_ok()}),
            );
            answer
        })
    }
}

fn now_us() -> u64 {
    CLOCK.get_or_init(Instant::now).elapsed().as_micros() as u64
}

fn client(rig: &Rig) -> thalamus_harness_opencode::v2::Client {
    let Some(crate::opencode2::Reach::Held(endpoint)) =
        crate::opencode2::server_endpoint(&rig.root.join("opencode2-server").to_string_lossy())
    else {
        panic!("the private server has no holder");
    };
    thalamus_harness_opencode::v2::Client::through_holder(endpoint).unwrap()
}

struct Monitor {
    done: Arc<AtomicBool>,
    thread: std::thread::JoinHandle<Value>,
}

impl Monitor {
    fn start(server: u32, label: &str) -> Self {
        let done = Arc::new(AtomicBool::new(false));
        let stopped = done.clone();
        let label = label.to_owned();
        let thread = std::thread::spawn(move || {
            let pids = [server, std::process::id()];
            let hz: f64 = String::from_utf8(
                std::process::Command::new("getconf")
                    .arg("CLK_TCK")
                    .output()
                    .unwrap()
                    .stdout,
            )
            .unwrap()
            .trim()
            .parse()
            .unwrap();
            let before = pids.map(process_sample);
            let mut prior = before.clone();
            let mut prior_at = Instant::now();
            let started = prior_at;
            let mut peak = before.clone().map(|s| s["rss_kib"].as_u64().unwrap());
            let mut cpu = [Vec::new(), Vec::new()];
            loop {
                std::thread::sleep(Duration::from_secs(1));
                let at = Instant::now();
                let samples = pids.map(process_sample);
                for n in 0..2 {
                    let ticks = samples[n]["cpu_ticks"].as_u64().unwrap()
                        - prior[n]["cpu_ticks"].as_u64().unwrap();
                    let percent =
                        ticks as f64 / hz / at.duration_since(prior_at).as_secs_f64() * 100.0;
                    cpu[n].push((percent * 1_000.0).round() as u64);
                    peak[n] = peak[n].max(samples[n]["rss_kib"].as_u64().unwrap());
                    emit(
                        "process_sample",
                        json!({"phase": label, "process": if n == 0 {"server"} else {"module"},
                        "elapsed_s": started.elapsed().as_secs_f64(), "cpu_percent_one_core": percent,
                        "sample": samples[n]}),
                    );
                }
                prior = samples;
                prior_at = at;
                if stopped.load(Ordering::SeqCst) {
                    break;
                }
            }
            json!({"before": before, "after": prior, "peak_rss_kib": peak,
                "cpu_millipercent": cpu.map(|v| stats(&v)),
                "elapsed_s": started.elapsed().as_secs_f64(), "ticks_per_second": hz})
        });
        Self { done, thread }
    }

    fn finish(self) -> Value {
        self.done.store(true, Ordering::SeqCst);
        self.thread.join().unwrap()
    }
}

/// Closed-loop tool turns at a 500 ms minimum spacing on the same session in every phase.
async fn tool_turns(rig: &Rig, done: &AtomicBool, limit: usize, label: &str) -> Value {
    let binding = rig.binding("ses_fill_other");
    let mut wall = Vec::new();
    for n in 0..limit {
        if done.load(Ordering::SeqCst) {
            break;
        }
        let started = Instant::now();
        let status = rig
            .turn_within(
                &binding,
                json!({"prompt": "EACH_TOOL",
            "send_id": format!("{label}-{n}")}),
                120,
            )
            .await;
        let us = started.elapsed().as_micros() as u64;
        emit(
            "small_tool_turn",
            json!({"phase": label, "n": n, "wall_us": us, "status": status["state"]}),
        );
        assert_eq!(status["state"], "completed", "{status}");
        wall.push(us);
        tokio::time::sleep(Duration::from_millis(500).saturating_sub(started.elapsed())).await;
    }
    let reference = native_of(rig, &binding);
    let hook = small_answers(label, &reference);
    assert_eq!(
        hook["n"],
        json!(2 * wall.len()),
        "one tool call and two model requests per turn: {hook}"
    );
    json!({"turn_wall": stats(&wall), "model_request_hook": small_answers(label, &reference),
        "tool_turns": wall.len(), "session": reference})
}

async fn raw_reads(rig: &mut Rig, id: &str) {
    let api = client(rig);
    let mut batches = Vec::new();
    let mut cursor: Option<String> = None;
    let mut first_cursor = None;
    for n in 0..100 {
        let (rows, cursors) = api
            .messages(id, "asc", cursor.as_deref(), 64)
            .await
            .unwrap();
        assert_eq!(rows.len(), 64, "page {n}: {cursors}");
        let mids: Vec<String> = rows
            .iter()
            .map(|row| row["id"].as_str().unwrap().to_owned())
            .collect();
        batches.push((cursor.clone(), mids));
        cursor = cursors["next"].as_str().map(str::to_owned);
        assert!(cursor.is_some(), "{cursors}");
        if first_cursor.is_none() {
            first_cursor = cursor.clone();
            emit(
                "cursor_shape",
                json!({"cursor": cursors, "last_row_id": rows.last().unwrap()["id"]}),
            );
        }
    }
    let server = rig.running.server_pid().await.unwrap();
    for mode in ["by_id_four", "list_page"] {
        phase(mode);
        let monitor = Monitor::start(server, mode);
        let mut times = Vec::new();
        let started = Instant::now();
        for (n, (cursor, mids)) in batches.iter().enumerate() {
            let at = Instant::now();
            if mode == "by_id_four" {
                let rows: Vec<_> =
                    futures_util::stream::iter(mids.iter().map(|mid| api.message(id, mid)))
                        .buffered(4)
                        .collect()
                        .await;
                assert!(rows.iter().all(|row| matches!(row, Ok(Some(_)))));
            } else {
                let (rows, _) = api
                    .messages(id, "asc", cursor.as_deref(), 64)
                    .await
                    .unwrap();
                let found: Vec<_> = rows.iter().map(|r| r["id"].as_str().unwrap()).collect();
                assert_eq!(found, mids.iter().map(String::as_str).collect::<Vec<_>>());
            }
            let us = at.elapsed().as_micros() as u64;
            times.push(us);
            emit(
                "raw_batch",
                json!({"mode": mode, "n": n, "messages": 64, "wall_us": us}),
            );
        }
        let wall = started.elapsed().as_micros() as u64;
        let processes = monitor.finish();
        emit(
            "raw_summary",
            json!({"mode": mode, "batch": stats(&times), "wall_us": wall,
            "messages": 6_400, "us_per_message": wall as f64 / 6_400.0, "processes": processes}),
        );
    }
    let cursor = first_cursor.unwrap();
    let (before, _) = api.messages(id, "asc", Some(&cursor), 64).await.unwrap();
    let arbitrary = &batches[50].1[31];
    let arbitrary_answer = api.messages(id, "asc", Some(arbitrary), 64).await;
    emit(
        "message_id_as_cursor",
        json!({"id": arbitrary, "result": format!("{arbitrary_answer:?}")}),
    );
    use base64::Engine;
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(&cursor)
        .unwrap();
    emit(
        "cursor_decoded",
        json!({"utf8": String::from_utf8(decoded).unwrap()}),
    );
    let built = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(format!(
        r#"{{"id":"{arbitrary}","order":"asc","direction":"next"}}"#
    ));
    let (from_arbitrary, _) = api.messages(id, "asc", Some(&built), 64).await.unwrap();
    assert_eq!(from_arbitrary[0]["id"], json!(batches[50].1[32]));
    emit(
        "constructed_cursor",
        json!({"cursor": built, "anchor": arbitrary,
        "first_returned": from_arbitrary[0]["id"], "expected_next": batches[50].1[32], "rows": from_arbitrary.len()}),
    );
    rig.restart().await;
    let (after, _) = client(rig)
        .messages(id, "asc", Some(&cursor), 64)
        .await
        .unwrap();
    let ids = |rows: &[Value]| rows.iter().map(|r| r["id"].clone()).collect::<Vec<_>>();
    assert_eq!(ids(&before), ids(&after));
    emit(
        "cursor_restart",
        json!({"cursor": cursor, "same_64_ids": true,
        "server_pid_before": server, "server_pid_after": rig.running.server_pid().await}),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN background-fill measurement; release, alone, --nocapture"]
async fn opencode2_number_fill_host_cost() {
    if cfg!(debug_assertions) {
        panic!("measure a release build");
    }
    assert_eq!(std::env::consts::OS, "linux");
    tracing::subscriber::set_global_default(Measurements).expect("run this test alone");
    let size: usize = std::env::var("THALAMUS_FILL_MESSAGES")
        .unwrap_or_else(|_| "10000".into())
        .parse()
        .unwrap();
    let copies: usize = std::env::var("THALAMUS_FILL_SESSIONS")
        .unwrap_or_else(|_| "1".into())
        .parse()
        .unwrap();
    assert!([10_000, 30_000, 60_000].contains(&size));
    assert!([1, 2].contains(&copies));
    emit(
        "fill_configuration",
        json!({"messages_below_cut": size, "sessions": copies,
        "release": true, "runtime_workers": 2, "tool_cadence_ms": 500}),
    );
    phase("prepare");
    let mc = Arc::new(super::super::super::test_providers::Mc::default());
    let mut rig = Rig::start_with(&format!("number-fill-{size}-{copies}"), Some(mc)).await;
    for n in 0..copies {
        realistic_history(&rig, &format!("ses_fill_large{n}"), size + 2).await;
    }
    rig.restart().await;
    rig.runner.number_fills().gate.allow(Some(0));
    let mut measured = Vec::new();
    for n in 0..copies {
        let id = format!("ses_fill_large{n}");
        let (mut head, _) = CostHead::start_on(&rig, &id, size + 2, wide_model()).await;
        head.hand_over_keeping(&rig, 2).await;
        let reference = head.binding.session_ref().unwrap();
        let deleted = rig
            .runner
            .store
            .write(&reference, |tx| tx.refill_numbers_through(size as u64))
            .unwrap();
        assert_eq!(deleted, size);
        let reads: Reads = Arc::default();
        let locator = crate::runner::store::harness_content::ContentLocator::Opencode2 {
            session: id.clone(),
            server: rig
                .root
                .join("opencode2-server")
                .to_string_lossy()
                .into_owned(),
        };
        let inner = rig
            .runner
            .store
            .content
            .reader(&reference, &locator, 0, false)
            .unwrap();
        rig.runner.store.install_test_reader(
            &reference,
            Arc::new(TimedReader {
                inner,
                reads: reads.clone(),
                reference: reference.clone(),
            }),
        );
        measured.push((id, reference, reads));
    }
    phase("before");
    let before = tool_turns(&rig, &AtomicBool::new(false), 50, "before").await;
    emit(
        "other_agent",
        json!({"phase": "before", "measurements": before}),
    );
    for mode in ["alone", "during"] {
        phase(mode);
        let monitor = Monitor::start(rig.running.server_pid().await.unwrap(), mode);
        let done = AtomicBool::new(false);
        let started = Instant::now();
        for (_, reference, _) in &measured {
            rig.runner.queue_number_fill(
                reference,
                crate::runner::compaction::number_fill::Priority::Background,
            );
        }
        rig.runner.number_fills().gate.allow(None);
        let fill = async {
            let deadline = Instant::now() + Duration::from_secs(720);
            loop {
                assert_eq!(rig.runner.number_fill_page_fallbacks(), 0,
                    "a real page fell back; the first number_fill_page_fallbacks WARN names the reason");
                let mut filled = true;
                for (_, reference, _) in &measured {
                    let state = rig
                        .runner
                        .store
                        .read(reference, |tx| tx.number_fill_state())
                        .unwrap();
                    if let Some(state) = &state {
                        assert!(state.unfillable.is_none(), "{state:?}");
                    }
                    filled &= state.is_some_and(|s| s.filled);
                }
                if filled {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "background fill exceeded 12 minutes"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let wall = started.elapsed().as_micros() as u64;
            done.store(true, Ordering::SeqCst);
            wall
        };
        let competing = async {
            if mode == "during" {
                tool_turns(&rig, &done, usize::MAX, "during").await
            } else {
                Value::Null
            }
        };
        let (wall, during) = tokio::join!(fill, competing);
        let processes = monitor.finish();
        assert_eq!(rig.runner.number_fill_page_fallbacks(), 0);
        if mode == "during" {
            emit(
                "other_agent",
                json!({"phase": "during", "measurements": during}),
            );
        }
        for (_, reference, reads) in &measured {
            rig.runner.until_number_fill_idle(reference).await;
            let reads = reads.lock().unwrap();
            let durations: Vec<_> = reads.iter().map(|(start, end, _)| end - start).collect();
            let gaps: Vec<_> = reads
                .windows(2)
                .map(|pair| pair[1].0.saturating_sub(pair[0].1).saturating_sub(200_000))
                .collect();
            let messages: usize = reads.iter().map(|r| r.2).sum();
            assert_eq!(messages, size);
            emit(
                "fill_session",
                json!({"phase": mode, "session": reference, "host_read": stats(&durations),
            "non_read_excess_over_pause": stats(&gaps), "body_read_steps": reads.len(), "messages": messages}),
            );
        }
        emit(
            "fill_summary",
            json!({"phase": mode, "wall_us": wall, "messages": size * copies,
        "messages_per_second": (size * copies) as f64 / (wall as f64 / 1_000_000.0), "processes": processes,
        "number_fill_page_fallbacks": rig.runner.number_fill_page_fallbacks()}),
        );
        if mode == "alone" {
            rig.runner.number_fills().gate.allow(Some(0));
            for (_, reference, reads) in &measured {
                reads.lock().unwrap().clear();
                let deleted = rig
                    .runner
                    .store
                    .write(reference, |tx| tx.refill_numbers_through(size as u64))
                    .unwrap();
                assert_eq!(deleted, size);
            }
        }
    }
    phase("after");
    let after = tool_turns(&rig, &AtomicBool::new(false), 50, "after").await;
    emit(
        "other_agent",
        json!({"phase": "after", "measurements": after}),
    );
    if copies == 1 {
        raw_reads(&mut rig, &measured[0].0).await;
    }
    rig.running.shutdown().await;
}
