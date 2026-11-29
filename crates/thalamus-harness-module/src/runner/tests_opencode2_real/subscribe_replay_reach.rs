//! A probe, not a regression test: what replaying a long session's event log through
//! `session.subscribe` costs the shared OpenCode 2 server's holder, and whether ordinary
//! calls through that holder still reach the server meanwhile.
//!
//! Each replay page whose tool events belong to stored messages reads those messages'
//! bodies back from the server. The counters distinguish paged reads from one
//! `GET /api/session/<id>/message/<mid>` per message. The holder forwards each read on
//! one of a few kept connections to the server (`holder::host_calls::HostControl::open`);
//! before it kept them, every forwarded call opened a new TCP connection, and each closed
//! one held a local port in TIME_WAIT. This probe seeds a session of
//! `SUBSCRIBE_REPLAY_MESSAGES` messages (80,000 by default, every reply carrying one tool
//! call), lets the runner take it in, then replays its whole event log as prefrontal does
//! (reopening from the last cursor whenever a stream ends with an error) while a second
//! task makes ordinary reads through the holder. It prints:
//!
//! - `SUBSCRIBE_REPLAY_PHASE`: frames, streams, stream errors by text, the module's
//!   requests to the holder per second, and the ordinary reads' failures with the
//!   holder's own `message`;
//! - `SUBSCRIBE_REPLAY_SAMPLE`: once a second, the TIME_WAIT sockets on each side of the
//!   server's port, from `ss`. The holder's side counts the connections it really opened
//!   and closed, which the request rate no longer does.
//!
//! Linux reuses a loopback TIME_WAIT port after about a second (`tcp_tw_reuse=2`), and a
//! build-server job can't change that or its port range. So a phase may first take all but
//! `N` of the job's ephemeral ports (`SUBSCRIBE_REPLAY_FREE_PORTS`, a comma list of phases,
//! `none` for no limit; default `none,1024,256`) by binding them in a helper process, which
//! leaves the replay a pool as tight as a macOS machine's 16,384 ports held for 30 s each.
//! The job runs in a network namespace of its own, so this touches no other job.
use super::*;
use crate::sqlite_integer::read_u64;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// How long core waited before opening a stream again after one ended in an error, in the
/// live log: between 0.2 and 3 s.
const REOPEN_AFTER: Duration = Duration::from_millis(500);

/// How often the ordinary-load task reads through the holder.
const ORDINARY_EVERY: Duration = Duration::from_millis(50);

fn emit(kind: &str, value: Value) {
    eprintln!("{kind} {value}");
}

/// The ports the server listens on, from `ss`: every listening socket of a process named
/// like OpenCode.
fn server_ports() -> Vec<u16> {
    let out = std::process::Command::new("ss")
        .args(["-Htlnp"])
        .output()
        .expect("ss runs");
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter(|line| line.contains("opencode"))
        .filter_map(|line| line.split_whitespace().nth(3))
        .filter_map(|local| local.rsplit_once(':')?.1.parse().ok())
        .collect()
}

/// What `ss` shows at one moment, by TIME_WAIT side: a socket whose peer is the server
/// was closed first by the holder, one whose local port is the server's by the server; the
/// same for the holder's own listener, where the module is the client.
#[derive(Default, serde::Serialize)]
struct Sockets {
    time_wait_holder_to_server: u64,
    time_wait_server_side: u64,
    time_wait_module_to_holder: u64,
    time_wait_holder_listener_side: u64,
    time_wait_all: u64,
    open_to_server: u64,
    open_to_holder: u64,
}

fn sample(server: &[u16], holder: u16) -> Sockets {
    let out = std::process::Command::new("ss")
        .args(["-Htan"])
        .output()
        .expect("ss runs");
    let port = |address: &str| {
        address
            .rsplit_once(':')
            .and_then(|(_, port)| port.parse::<u16>().ok())
    };
    let mut seen = Sockets::default();
    for line in String::from_utf8_lossy(&out.stdout).lines() {
        let fields: Vec<&str> = line.split_whitespace().collect();
        if fields.len() < 5 {
            continue;
        }
        let (local, peer) = (port(fields[3]), port(fields[4]));
        let to_server = peer.is_some_and(|p| server.contains(&p));
        let to_holder = peer == Some(holder);
        match fields[0] {
            "TIME-WAIT" => {
                seen.time_wait_all += 1;
                if to_server {
                    seen.time_wait_holder_to_server += 1;
                }
                if local.is_some_and(|p| server.contains(&p)) {
                    seen.time_wait_server_side += 1;
                }
                if to_holder {
                    seen.time_wait_module_to_holder += 1;
                }
                if local == Some(holder) {
                    seen.time_wait_holder_listener_side += 1;
                }
            }
            "ESTAB" if to_server => seen.open_to_server += 1,
            "ESTAB" if to_holder => seen.open_to_holder += 1,
            _ => {}
        }
    }
    seen
}

/// Binds every port of the job's ephemeral range but the top `free` in a helper process,
/// so no connection can take them, until it is killed. Ports busy now (open connections,
/// TIME_WAIT) are retried for up to 70 s, as their TIME_WAIT ends.
const RESERVE: &str = r#"
import resource, socket, sys, time
lo, hi = map(int, open('/proc/sys/net/ipv4/ip_local_port_range').read().split())
free = int(sys.argv[1])
soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
resource.setrlimit(resource.RLIMIT_NOFILE, (min(hard, 200000), hard))
keep = set(range(hi - free + 1, hi + 1))
held, want = [], [p for p in range(lo, hi + 1) if p not in keep]
deadline = time.time() + 70
while want and time.time() < deadline:
    left = []
    for p in want:
        s = socket.socket()
        try:
            s.bind(('127.0.0.1', p)); held.append(s)
        except OSError:
            s.close(); left.append(p)
    want = left
    if want:
        time.sleep(1)
print(f"reserved={len(held)} still_busy={len(want)} free={free} range={lo}-{hi}", flush=True)
sys.stdin.read()
"#;

struct Reserved(std::process::Child);

impl Reserved {
    fn take(free: u32) -> Self {
        use std::io::BufRead;
        let mut child = std::process::Command::new("python3")
            .args(["-c", RESERVE, &free.to_string()])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("python3 runs");
        let mut line = String::new();
        std::io::BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        emit("SUBSCRIBE_REPLAY_RESERVED", json!({"report": line.trim()}));
        Self(child)
    }
}

impl Drop for Reserved {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// What the ordinary reads through the holder met during a phase.
#[derive(Default)]
struct Ordinary {
    ok: u64,
    /// Failures by status and the holder's answer (or the client's error).
    failed: BTreeMap<String, u64>,
    /// Seconds into the phase of the first and last failure.
    first_failure: Option<f64>,
    last_failure: Option<f64>,
}

/// Read through the holder every [`ORDINARY_EVERY`], as the module's passes and liveness
/// probe do (a session's newest messages, then `/api/info`), on a pooled client of its
/// own, until `stop`. These reads compete with the replay's for the holder's connections
/// to the server.
async fn ordinary_load(
    endpoint: thalamus_harness_opencode::http::HolderEndpoint,
    session: String,
    stop: Arc<AtomicBool>,
    started: Instant,
) -> Ordinary {
    use http_body_util::{BodyExt, Full};
    let client = hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
        .build_http::<Full<bytes::Bytes>>();
    let base = endpoint.base_url.trim_end_matches('/').to_owned();
    let paths = [
        format!("/api/session/{session}/message?limit=8&order=desc"),
        "/api/info".to_owned(),
    ];
    let mut seen = Ordinary::default();
    let mut at = 0usize;
    while !stop.load(Ordering::SeqCst) {
        at += 1;
        let mut request = hyper::Request::builder()
            .method("GET")
            .uri(format!("{base}{}", paths[at % 2]))
            .header("authorization", format!("Bearer {}", endpoint.token));
        if let Some(generation) = endpoint.generation {
            request = request.header("x-thalamus-generation", generation.to_string());
        }
        let request = request.body(Full::new(bytes::Bytes::new())).unwrap();
        let outcome = tokio::time::timeout(Duration::from_secs(10), async {
            let response = client
                .request(request)
                .await
                .map_err(|e| format!("client: {e:?}"))?;
            let status = response.status().as_u16();
            let body = response
                .into_body()
                .collect()
                .await
                .map_err(|e| format!("body: {e}"))?
                .to_bytes();
            if (200..300).contains(&status) {
                Ok(())
            } else {
                Err(format!(
                    "{status} {}",
                    String::from_utf8_lossy(&body[..body.len().min(300)])
                ))
            }
        })
        .await
        .unwrap_or_else(|_| Err("no answer in 10 s".into()));
        match outcome {
            Ok(()) => seen.ok += 1,
            Err(why) => {
                let now = started.elapsed().as_secs_f64();
                seen.first_failure.get_or_insert(now);
                seen.last_failure = Some(now);
                *seen.failed.entry(why).or_default() += 1;
            }
        }
        tokio::time::sleep(ORDINARY_EVERY).await;
    }
    seen
}

/// Replay `binding`'s whole event log from its start through `until`, as core follows a
/// session: a stream that ends in an error is opened again from the last cursor it
/// delivered. Answers the frames, the streams and the errors that ended them.
async fn replay(
    rig: &Rig,
    binding: &super::super::Binding,
    until: &crate::runner::Cursor,
) -> (u64, u64, BTreeMap<String, u64>, Vec<u64>) {
    let mut from = json!("start");
    let (mut frames, mut streams) = (0u64, 0u64);
    let mut errors: BTreeMap<String, u64> = BTreeMap::new();
    let mut per_stream = Vec::new();
    loop {
        streams += 1;
        let mut subscription = match rig.runner.subscribe(binding, &json!({"from": from})).await {
            Ok(subscription) => subscription,
            Err(refusal) => {
                *errors
                    .entry(format!(
                        "subscribe refused: {} {}",
                        refusal.code, refusal.message
                    ))
                    .or_default() += 1;
                tokio::time::sleep(REOPEN_AFTER).await;
                continue;
            }
        };
        let mut delivered = 0u64;
        let ended = loop {
            if subscription
                .after
                .as_ref()
                .is_some_and(|after| after >= until)
            {
                break None;
            }
            match tokio::time::timeout(
                Duration::from_secs(60),
                rig.runner.next_events(&mut subscription),
            )
            .await
            {
                Ok(Ok(events)) => delivered += events.len() as u64,
                Ok(Err(error)) => break Some(error.to_string()),
                Err(_) => break Some("no events in 60 s".to_owned()),
            }
        };
        frames += delivered;
        per_stream.push(delivered);
        if let Some(after) = &subscription.after {
            from = Value::Object(after.to_head());
        }
        match ended {
            None => return (frames, streams, errors, per_stream),
            Some(error) => {
                *errors.entry(error).or_default() += 1;
                tokio::time::sleep(REOPEN_AFTER).await;
            }
        }
    }
}

/// Lay down `size` messages for session `id`, every reply carrying one call of the real
/// tool shape the stand-in model's `TOOL_TURN` makes, then restart so the server reads them.
async fn seed(rig: &mut Rig, id: &str, size: usize) {
    let (prompt, reply) = cost_shapes(rig).await;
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
        .expect("a real tool shape")
        .clone();
    seed_cost_history(rig, id, &prompt, &reply, size);
    let mut db = server_store(rig);
    let tx = db.transaction().unwrap();
    let replies: Vec<String> = tx
        .prepare(
            "SELECT id FROM session_message WHERE session_id=?1 AND type='assistant' ORDER BY seq",
        )
        .unwrap()
        .query_map([id], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    for (n, mid) in replies.iter().enumerate() {
        let mut part = tool.clone();
        part["id"] = json!(format!("call_replay_{n}"));
        tx.execute("INSERT INTO session_part(message_id,session_id,ordinal,type,call_id,time_created,time_updated,data)
            SELECT ?1,?2,coalesce(max(ordinal),-1)+1,'tool',?3,1,1,?4 FROM session_part WHERE message_id=?1",
            rusqlite::params![mid, id, format!("call_replay_{n}"), part.to_string()]).unwrap();
    }
    tx.commit().unwrap();
    emit(
        "SUBSCRIBE_REPLAY_SEED",
        json!({"messages": size, "tool_messages": replies.len()}),
    );
    rig.restart().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.2 in THALAMUS_OPENCODE2_BIN; a probe of the holder's connections, Linux only"]
async fn real_opencode2_probe_subscribe_replay_and_the_holders_connections() {
    const ID: &str = "ses_replayreach";
    let size: usize = std::env::var("SUBSCRIBE_REPLAY_MESSAGES")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(80_000);
    let phases: Vec<Option<u32>> = std::env::var("SUBSCRIBE_REPLAY_FREE_PORTS")
        .unwrap_or_else(|_| "none,1024,256".into())
        .split(',')
        .map(|phase| phase.trim().parse().ok())
        .collect();
    let mut rig = Rig::start("subscribe-replay-reach").await;
    let prepared = Instant::now();
    seed(&mut rig, ID, size).await;
    let binding = rig.binding(ID);
    let head = plan(&["prefrontal-core"]);
    let started = rig
        .call(
            &binding,
            "harness.host_start",
            json!({"send_id": "start", "plan": head, "model": model()}),
        )
        .await;
    assert_eq!(started["started"], true, "{started}");
    rig.call(
        &binding,
        "session.adopt",
        json!({"send_id": "adopt", "plan": head}),
    )
    .await;
    let deadline = Instant::now() + Duration::from_secs(1_800);
    loop {
        let read = rig
            .call(
                &binding,
                "session.read",
                json!({"from_ordinal": size, "limit": 1}),
            )
            .await;
        if read["messages"][0]["ordinal"] == json!(size) {
            break;
        }
        assert!(Instant::now() < deadline, "history not taken in: {read}");
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let reference = binding.session_ref().unwrap();
    let until = rig
        .runner
        .store
        .last_cursor(&reference)
        .unwrap()
        .expect("the session has events");
    let events: u64 = rig
        .store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT count(*) FROM harness_runner_event WHERE session_ref=?1",
                [&reference],
                |r| read_u64(r, 0),
            )
        })
        .unwrap();
    let by_type: BTreeMap<String, u64> = rig
        .store
        .with_conn(|conn| {
            let mut query = conn.prepare("SELECT coalesce(json_extract(event,'$.event.type'),json_extract(event,'$.event')),count(*) FROM harness_runner_event WHERE session_ref=?1 GROUP BY 1")?;
            let rows = query.query_map([&reference], |r| {
                Ok((r.get::<_, Option<String>>(0)?.unwrap_or_default(), read_u64(r, 1)?))
            })?;
            rows.collect()
        })
        .unwrap();
    let ports = server_ports();
    assert!(!ports.is_empty(), "no OpenCode listener found by ss");
    let Some(crate::opencode2::Reach::Held(endpoint)) =
        crate::opencode2::server_endpoint(&rig.root.join("opencode2-server").to_string_lossy())
    else {
        panic!("the server isn't reached through its holder");
    };
    let native = native_of(&rig, &binding);
    let holder_port: u16 = endpoint
        .base_url
        .trim_end_matches('/')
        .rsplit_once(':')
        .and_then(|(_, port)| port.parse().ok())
        .expect("the holder's endpoint names its port");
    emit(
        "SUBSCRIBE_REPLAY_READY",
        json!({"events": events, "by_type": by_type, "server_ports": ports, "holder_port": holder_port,
            "prepare_s": prepared.elapsed().as_secs(),
            "ip_local_port_range": std::fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range").ok(),
            "tcp_tw_reuse": std::fs::read_to_string("/proc/sys/net/ipv4/tcp_tw_reuse").ok(),
            "somaxconn": std::fs::read_to_string("/proc/sys/net/core/somaxconn").ok()}),
    );
    // Passes the intake started may still run; the replay's numbers are its own after this.
    tokio::time::sleep(Duration::from_secs(5)).await;

    for free in phases {
        let reserved = free.map(Reserved::take);
        let phase = free.map_or("unlimited".to_owned(), |free| format!("free_{free}"));
        let recorder = thalamus_harness_opencode::http::recorded::all();
        let started = Instant::now();
        let stop = Arc::new(AtomicBool::new(false));
        let peak = Arc::new(AtomicU64::new(0));
        let sampler = {
            let (stop, peak, ports, phase) =
                (stop.clone(), peak.clone(), ports.clone(), phase.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    let seen = sample(&ports, holder_port);
                    peak.fetch_max(seen.time_wait_holder_to_server, Ordering::SeqCst);
                    emit(
                        "SUBSCRIBE_REPLAY_SAMPLE",
                        json!({"phase": phase, "t": (started.elapsed().as_secs_f64() * 10.0).round() / 10.0,
                            "sockets": seen}),
                    );
                    std::thread::sleep(Duration::from_secs(1));
                }
            })
        };
        let load = tokio::spawn(ordinary_load(
            endpoint.clone(),
            native.clone(),
            stop.clone(),
            started,
        ));
        let (frames, streams, errors, per_stream) = replay(&rig, &binding, &until).await;
        let elapsed = started.elapsed().as_secs_f64();
        stop.store(true, Ordering::SeqCst);
        let ordinary = load.await.unwrap();
        sampler.join().unwrap();
        let requests = recorder.requests();
        let by_id = recorder.reads_by_id().len();
        drop(recorder);
        drop(reserved);
        emit(
            "SUBSCRIBE_REPLAY_PHASE",
            json!({"phase": phase, "elapsed_s": elapsed, "frames": frames,
                "frames_per_s": frames as f64 / elapsed, "streams": streams,
                "stream_errors": errors, "frames_per_stream": per_stream,
                "module_requests_to_holder": requests.len(), "message_reads_by_id": by_id,
                "module_requests_per_s": requests.len() as f64 / elapsed,
                "holder_connections_per_frame": requests.len() as f64 / frames.max(1) as f64,
                "peak_time_wait_holder_side": peak.load(Ordering::SeqCst),
                "ordinary_ok": ordinary.ok, "ordinary_failed": ordinary.failed,
                "ordinary_first_failure_s": ordinary.first_failure,
                "ordinary_last_failure_s": ordinary.last_failure}),
        );
        // Let this phase's TIME_WAIT ports go before the next one counts its own.
        tokio::time::sleep(Duration::from_secs(65)).await;
    }
    rig.running.shutdown().await;
}
