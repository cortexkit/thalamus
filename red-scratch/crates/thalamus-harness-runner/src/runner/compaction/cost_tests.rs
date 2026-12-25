//! Where a request's compaction step spends its time on a long window. A session under a
//! compaction provider whose view keeps its newest 500 messages is served by an
//! in-memory host ([`super::rig`]) whose rows have the shape OpenCode 2 or Pi stores a
//! coding session in. Every model step of a turn adds the previous step's reply, as the
//! host adds it before asking for the next request, and each step's time is split by
//! phase (`crate::neutral::session::timing`). Release mode with `--nocapture` prints
//! numbers worth reading.

use super::rig::{surface, Rig, Shape};

/// Each phase's milliseconds in `phases`, and the rest of the step's total as `other`.
/// A phase named `outer/inner` is part of another phase's time, so it isn't counted
/// again in `other`.
fn split(phases: &[(&'static str, u64)]) -> Vec<(String, f64)> {
    let ms = |nanos: u64| nanos as f64 / 1e6;
    let total = phases
        .iter()
        .find(|(name, _)| *name == "total")
        .map_or(0, |(_, nanos)| *nanos);
    let mut out: Vec<(String, f64)> = phases
        .iter()
        .filter(|(name, _)| *name != "total")
        .map(|(name, nanos)| ((*name).to_owned(), ms(*nanos)))
        .collect();
    let leaves: u64 = phases
        .iter()
        .filter(|(name, _)| *name != "total" && *name != "plan_json" && !name.contains('/'))
        .map(|(_, nanos)| nanos)
        .sum();
    out.push(("other".into(), ms(total.saturating_sub(leaves))));
    out.push(("total".into(), ms(total)));
    out
}

/// The test's name, for running it again in a process of its own.
const TEST: &str =
    "runner::compaction::cost_tests::a_steps_compaction_time_split_by_phase_on_a_500_message_window";

/// Turns of model steps over a 500-message window, each step's compaction time split by
/// phase, for each harness. The session holds 1,000 messages; the provider's view keeps
/// the newest 500. Prints one line per phase with every measured step's milliseconds,
/// and the size of the store's write-ahead log after each step, which falls when a
/// write checkpoints it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "a measurement: run in release mode with --nocapture"]
async fn a_steps_compaction_time_split_by_phase_on_a_500_message_window() {
    // Phase times are recorded process-wide, so the measurement runs in a process of its
    // own, where no other test's steps add to them.
    const ISOLATED: &str = "THALAMUS_COMPACTION_PHASES_ISOLATED";
    if std::env::var_os(ISOLATED).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", TEST, "--nocapture", "--ignored"])
            .env(ISOLATED, "1")
            .output()
            .unwrap();
        println!("{}", String::from_utf8_lossy(&output.stdout));
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    const KEPT: usize = 500;
    const STEPS: usize = 8;
    // `THALAMUS_COST_TURNS` measured turns per harness, 5 by default.
    let turns: usize = std::env::var("THALAMUS_COST_TURNS")
        .ok()
        .and_then(|turns| turns.parse().ok())
        .unwrap_or(5);
    let _exclusive = crate::step_cost::EXCLUSIVE.lock().await;
    let (system, tools) = surface();
    for shape in [Shape::Opencode2, Shape::Pi] {
        // About 1,000 messages of eight-step turns, and one more prompt.
        let per_turn = shape.turns(0, 1, STEPS, 0).len();
        let mut rows = shape.turns(0, 1_000 / per_turn, STEPS, 1_000);
        rows.extend(shape.prompt(rows.len(), 1_000 + rows.len() as u64));
        let mut rig = Rig::new(shape, rows).await;
        // Setup, then the view, then a step that applies it and starts the window.
        rig.set_up(&system, &tools).await;
        rig.hand_over(KEPT).await;
        rig.step(&system, &tools).await;
        let window_bytes: usize = {
            let rows = rig.host.rows.lock().unwrap();
            rows[rows.len() - KEPT..]
                .iter()
                .map(|row| row.to_string().len())
                .sum()
        };
        let wal = rig.wal();
        let mut steps: Vec<Vec<(String, f64)>> = Vec::new();
        let mut wal_bytes = Vec::new();
        for _ in 0..turns {
            rig.prompt();
            for step in 0..STEPS {
                if step > 0 {
                    rig.reply();
                }
                crate::step_cost::start_phases();
                let plan = rig.step(&system, &tools).await;
                let encoding = std::time::Instant::now();
                let encoded = serde_json::to_value(&plan.plan).unwrap();
                crate::step_cost::phase("plan_json", encoding.elapsed());
                let phases = crate::step_cost::finish_phases();
                assert!(encoded["items"]
                    .as_array()
                    .is_some_and(|items| !items.is_empty()));
                steps.push(split(&phases));
                wal_bytes.push(std::fs::metadata(&wal).map_or(0, |wal| wal.len()));
            }
            rig.reply();
        }
        println!(
            "compaction phases {shape:?}: window_messages={KEPT} window_bytes={window_bytes} steps={} system_bytes={} tools_bytes={}",
            steps.len(),
            system.len(),
            tools.len()
        );
        // Every phase any step reached, in the order steps first reached them; a step
        // that didn't reach a phase (one that asked the provider for no view, say) spent
        // nothing in it.
        let mut names: Vec<&str> = Vec::new();
        for step in &steps {
            for (name, _) in step {
                if !names.contains(&name.as_str()) {
                    names.push(name);
                }
            }
        }
        for name in names {
            let mut values: Vec<f64> = steps
                .iter()
                .map(|step| {
                    step.iter()
                        .find(|(phase, _)| phase == name)
                        .map_or(0.0, |(_, ms)| *ms)
                })
                .collect();
            let raw = values
                .iter()
                .map(|ms| format!("{ms:.2}"))
                .collect::<Vec<_>>()
                .join(" ");
            values.sort_by(f64::total_cmp);
            println!(
                "compaction phase {shape:?} {name}: median_ms={:.2} min_ms={:.2} max_ms={:.2} raw_ms=[{raw}]",
                values[values.len() / 2],
                values[0],
                values[values.len() - 1]
            );
        }
        println!("compaction phases {shape:?}: wal_bytes_after_each_step={wal_bytes:?}");
    }
}
