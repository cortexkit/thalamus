//! What many worker-shaped sessions at once cost the shared OpenCode 2 server. Each
//! session runs one capped turn of six `bash` steps and an answer (`LOAD_TURN` in the
//! stand-in model), every session in its own project folder, as workers and sidekicks
//! run. The test prints, for each session count, the server's CPU time, how long the
//! turns took and what the runner asked the server; it asserts only that every turn
//! completed. `THALAMUS_LOAD_SESSIONS` lists the counts, comma-separated.
use super::*;

/// CPU time `pid` has used, in milliseconds, from `/proc/<pid>/stat`.
fn cpu_ms(pid: u32) -> u64 {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    // The fields after the command name, which is in parentheses and may hold spaces.
    let fields: Vec<&str> = stat[stat.rfind(')').unwrap() + 2..].split(' ').collect();
    // utime and stime are fields 14 and 15 of the whole line, 12 and 13 after the name.
    let ticks: u64 = fields[11].parse::<u64>().unwrap() + fields[12].parse::<u64>().unwrap();
    // The Linux build server counts 100 clock ticks a second.
    ticks * 10
}

fn percentile(values: &mut [u64], p: usize) -> u64 {
    values.sort_unstable();
    values[(values.len() * p / 100).min(values.len() - 1)]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "measurement: needs OpenCode 2.4.2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn opencode2_server_cost_by_concurrent_capped_sessions() {
    let counts: Vec<usize> = std::env::var("THALAMUS_LOAD_SESSIONS")
        .unwrap_or_else(|_| "8".into())
        .split(',')
        .map(|n| n.trim().parse().unwrap())
        .collect();
    for n in counts {
        let rig = Rig::start(&format!("real-opencode2-load-{n}")).await;
        let send = |i: usize| {
            json!({"prompt": format!("LOAD_TURN {i}"), "send_id": format!("load-{n}-{i}"),
                "model": model(), "plan": plan(&["aft", "prefrontal-core"]),
                "generation": {"max_output_tokens": 4000}})
        };
        // One turn first, so the server, its plugins and the first folder are up.
        let warm = rig.binding("ses_loadwarm0000001");
        let status = rig.turn_within(&warm, send(usize::MAX), 300).await;
        assert_eq!(status["state"], "completed", "{status}");
        let server = rig.running.server_pid().await.expect("the server runs");
        let names: Vec<String> = (0..n).map(|i| format!("ses_load{n:03}x{i:07}")).collect();
        let cpu_before = cpu_ms(server);
        let started = std::time::Instant::now();
        let turns = names.iter().enumerate().map(|(i, name)| {
            let rig = &rig;
            let binding = rig.binding(name);
            let send = send(i);
            async move {
                let began = std::time::Instant::now();
                let status = rig.turn_within(&binding, send, 900).await;
                (status, began.elapsed().as_millis() as u64)
            }
        });
        let ended = futures_util::future::join_all(turns).await;
        let wall_ms = started.elapsed().as_millis() as u64;
        let server_ms = cpu_ms(server) - cpu_before;
        let mut turn_ms: Vec<u64> = ended.iter().map(|(_, ms)| *ms).collect();
        for (status, _) in &ended {
            assert_eq!(status["state"], "completed", "{status}");
        }
        // The counters are keyed by OpenCode's own session ids.
        let natives: Vec<String> = names
            .iter()
            .map(|name| native_of(&rig, &rig.binding(name)))
            .collect();
        let (passes, read) = {
            let counts = crate::opencode2::driver::PASS_COUNTS.lock().unwrap();
            natives.iter().fold((0, 0), |(p, r), native| {
                let c = counts.get(native).copied().unwrap_or_default();
                (p + c.0, r + c.1)
            })
        };
        let step_passes: u64 = {
            let steps = crate::opencode2::endpoint::STEP_PASSES.lock().unwrap();
            natives
                .iter()
                .map(|native| steps.get(native).copied().unwrap_or(0))
                .sum()
        };
        let windows: usize = natives.iter().map(|native| window_requests(native)).sum();
        let steps = n * 7;
        // A step brings the session in at most once: its run limits count from what that
        // pass stored.
        assert!(
            step_passes <= steps as u64,
            "{step_passes} step passes for {steps} steps"
        );
        println!(
            "LOAD sessions={n} steps={steps} wall_ms={wall_ms} server_cpu_ms={server_ms} \
             server_cpu_share={:.2} server_cpu_per_step_ms={} turn_p50_ms={} turn_p95_ms={} \
             passes={passes} passes_per_step={:.1} messages_read={read} step_passes={step_passes} \
             window_requests={windows}",
            server_ms as f64 / wall_ms as f64,
            server_ms / steps as u64,
            percentile(&mut turn_ms, 50),
            percentile(&mut turn_ms, 95),
            passes as f64 / steps as f64,
        );
        rig.running.shutdown().await;
    }
}
