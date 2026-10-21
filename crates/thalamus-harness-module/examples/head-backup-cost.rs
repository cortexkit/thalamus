//! Operator-only cost measurement. Native databases are opened by the production
//! read-only scanner; generated stores/spools live in a unique local directory
//! that the probe removes on exit.
use serde_json::{json, Value};
use std::{
    path::PathBuf,
    time::{Duration, Instant},
};
use thalamus_harness_module::head_backup::cost_probe::Probe;

fn cpu() -> f64 {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // getrusage writes this process's counters into the caller-owned structure.
    let result = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
    assert_eq!(result, 0);
    let usage = unsafe { usage.assume_init() };
    usage.ru_utime.tv_sec as f64
        + usage.ru_utime.tv_usec as f64 / 1_000_000.0
        + usage.ru_stime.tv_sec as f64
        + usage.ru_stime.tv_usec as f64 / 1_000_000.0
}

#[cfg(target_os = "macos")]
fn disk_read() -> Option<u64> {
    #[repr(C)]
    struct Usage {
        uuid: [u8; 16],
        counters: [u64; 18],
    }
    #[link(name = "proc")]
    extern "C" {
        fn proc_pid_rusage(pid: i32, flavor: i32, buffer: *mut std::ffi::c_void) -> i32;
    }
    let mut usage = Usage {
        uuid: [0; 16],
        counters: [0; 18],
    };
    // Flavor 2 is rusage_info_v2, whose final fields are disk read/write bytes.
    let code = unsafe {
        proc_pid_rusage(
            std::process::id() as i32,
            2,
            (&mut usage as *mut Usage).cast(),
        )
    };
    (code == 0).then_some(usage.counters[16])
}
#[cfg(not(target_os = "macos"))]
fn disk_read() -> Option<u64> {
    None
}

fn phase(
    probe: &mut Probe,
    name: &str,
    operation: impl FnOnce(&mut Probe) -> Result<(), Box<dyn std::error::Error + Send + Sync>>,
) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
    let before = probe.statistics()?;
    let disk = disk_read();
    let start = Instant::now();
    let started_cpu = cpu();
    operation(probe)?;
    let cpu_ms = (cpu() - started_cpu) * 1000.0;
    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
    let physical_read_bytes = disk.zip(disk_read()).map(|(a, b)| b.saturating_sub(a));
    let after = probe.statistics()?;
    let mut sample = json!({"phase":name,"cpu_ms":cpu_ms,"elapsed_ms":elapsed_ms,"physical_read_bytes":physical_read_bytes,"read_holds":after["read_holds"],"tracked_rows":after["tracked_rows"]});
    for key in [
        "payload_rows",
        "payload_bytes",
        "metadata_rows",
        "metadata_bytes",
        "point_queries",
        "bytes_hashed",
        "native_guard_bytes_read",
        "native_guard_bytes_hashed",
        "spool_bytes_read",
        "spool_bytes",
    ] {
        sample[key] = json!(after[key]
            .as_u64()
            .unwrap()
            .saturating_sub(before[key].as_u64().unwrap()));
    }
    Ok(sample)
}

fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if cfg!(debug_assertions) {
        return Err("cost measurement requires a --release build".into());
    }
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.len() == 4 && args[0] == "--paired" {
        use thalamus_harness_module::head_backup::cost_probe::{
            snapshot_database, snapshot_database_at,
        };
        let copies = tempfile::tempdir_in("target")?;
        let source = PathBuf::from(&args[1]);
        let s1 = copies.path().join("s1.db");
        let s2 = copies.path().join("s2.db");
        let first = snapshot_database(&source, &s1)?;
        let scheduled =
            first["start_ns"].as_u64().ok_or("snapshot start missing")? + 60_000_000_000;
        let output = PathBuf::from(&args[3]);
        let mut report = std::thread::scope(
            |scope| -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
                let second = scope.spawn(|| snapshot_database_at(&source, &s2, Some(scheduled)));
                let mut probe = Probe::open(&s1, &PathBuf::from(&args[2]), None)?;
                probe.freeze_pi_inputs()?;
                let baseline = phase(&mut probe, "complete_bounded_baseline_S1", |p| p.baseline())?;
                let second = second.join().map_err(|_| "second snapshot panicked")??;
                let settled = probe.statistics()?;
                let idle = phase(&mut probe, "idle_minute_S1", |p| {
                    std::thread::sleep(Duration::from_secs(60));
                    p.fast()
                })?;
                probe.switch_database(&s2)?;
                let busy = phase(&mut probe, "busy_minute_S2", |p| p.fast())?;
                Ok(
                    json!({"method":"per-head worker pass on private consistent snapshots; one shared 4096-row reconciliation budget/pass; bounded batches and simulated durable spool sink; no registry network or Engram HTTP latency; Pi files frozen at S1 baseline", "admission":probe.admission,"S1":first,"S2":second,"snapshot_start_delta_ms":(second["start_ns"].as_u64().unwrap()-first["start_ns"].as_u64().unwrap()) as f64/1e6,"baseline":baseline,"settled":settled,"idle":idle,"busy":busy}),
                )
            },
        )?;
        let copies_path = copies.path().to_owned();
        drop(copies);
        report["private_copies_removed"] = json!(!copies_path.exists());
        std::fs::write(&output, serde_json::to_vec_pretty(&report)?)?;
        println!("report: {}", output.display());
        return Ok(());
    }
    if args.len() == 2 && args[0] == "--cold-spool" {
        let started = cpu();
        let mut report = thalamus_harness_module::head_backup::cost_probe::cold_spool_append(
            &PathBuf::from(&args[1]),
        )?;
        report["cpu_ms"] = json!((cpu() - started) * 1000.0);
        println!("{}", serde_json::to_string(&report)?);
        return Ok(());
    }
    if args.len() == 4 && args[0] == "--spool-frozen" {
        let output = PathBuf::from(&args[3]);
        let mut probe = Probe::open(&PathBuf::from(&args[1]), &PathBuf::from(&args[2]), None)?;
        let snapshot = probe.snapshot_inputs()?;
        let baseline = phase(
            &mut probe,
            "frozen_baseline_with_simulated_durability",
            |p| {
                p.fast()?;
                p.settle()
            },
        )?;
        let settled = probe.statistics()?;
        let directory = probe.release_for_restart();
        let child = std::process::Command::new(std::env::current_exe()?)
            .arg("--cold-spool")
            .arg(&directory)
            .output()?;
        let result = if child.status.success() {
            serde_json::from_slice::<Value>(&child.stdout).map_err(|e| e.to_string())
        } else {
            Err(String::from_utf8_lossy(&child.stderr).into_owned())
        };
        let _ = std::fs::remove_dir_all(&directory);
        let cold = result.map_err(|e| format!("cold spool probe failed: {e}"))?;
        let report = json!({"build_mode":"release","method":"actual frozen-input scanner; simulated durable sink (no Engram upload); fresh process storage-only cold append","admission":probe.admission,"snapshot":snapshot,"baseline":baseline,"settled":settled,"cold_process_append":cold});
        std::fs::write(&output, serde_json::to_vec_pretty(&report)?)?;
        println!("report: {}", output.display());
        return Ok(());
    }
    if !(4..=6).contains(&args.len()) {
        return Err("usage: head-backup-cost <opencode.db> <authoritative-roster.json> <report.json> <live-minutes> [pi-session-root-or--] [idle-minutes]".into());
    }
    let output = PathBuf::from(&args[2]);
    let minutes: usize = args[3].to_str().ok_or("invalid minutes")?.parse()?;
    if minutes > 20 {
        return Err("minutes must be 0..20; zero compares todo strategies only".into());
    }
    let idle_minutes = args
        .get(5)
        .map(|s| {
            s.to_str()
                .ok_or("invalid idle minutes")?
                .parse::<usize>()
                .map_err(|_| "invalid idle minutes")
        })
        .transpose()?
        .unwrap_or(0);
    if idle_minutes > 20 {
        return Err("idle minutes must be 0..20".into());
    }
    let pi_root = args
        .get(4)
        .filter(|s| s.as_os_str() != "-")
        .map(PathBuf::from);
    let mut probe = Probe::open(&PathBuf::from(&args[0]), &PathBuf::from(&args[1]), pi_root)?;
    if minutes == 0 {
        probe.todo_setup()?;
        let mut samples = Vec::new();
        for round in 0..4 {
            for indexed in if round % 2 == 0 {
                [false, true]
            } else {
                [true, false]
            } {
                let sample = phase(
                    &mut probe,
                    if indexed {
                        "todo_indexed_candidate"
                    } else {
                        "todo_global_candidate"
                    },
                    |p| p.todos(indexed),
                )?;
                samples.push(sample);
            }
        }
        let report = json!({"build_mode":"release","method":"actual bounded todo readers; alternating order; no payload reads or uploads","admission":probe.admission,"samples":samples});
        std::fs::write(&output, serde_json::to_vec_pretty(&report)?)?;
        println!("{report}");
        return Ok(());
    }
    let baseline = phase(&mut probe, "initial_baseline", |p| p.fast())?;
    let todo_global = phase(&mut probe, "todo_global_candidate", |p| p.todos(false))?;
    let todo_indexed = phase(&mut probe, "todo_indexed_candidate", |p| p.todos(true))?;
    let mut report = json!({"method":"release production scanner and spool writer; no door uploads; process CPU and macOS process disk-read counters","admission":probe.admission,"baseline":baseline,"todo_comparison":{"global":todo_global,"indexed":todo_indexed},"samples":[]});
    std::fs::write(&output, serde_json::to_vec_pretty(&report)?)?;
    let schedule = Instant::now();
    for minute in 1..=minutes {
        std::thread::sleep(
            Duration::from_secs(minute as u64 * 60).saturating_sub(schedule.elapsed()),
        );
        let fast = phase(&mut probe, "fast_minute", |p| p.fast())?;
        let reconciliation = phase(&mut probe, "reconciliation_budget", |p| p.reconcile())?;
        report["samples"]
            .as_array_mut()
            .unwrap()
            .push(json!({"minute":minute,"fast":fast,"reconciliation":reconciliation}));
        std::fs::write(&output, serde_json::to_vec_pretty(&report)?)?;
        println!(
            "minute {minute}: {}",
            report["samples"].as_array().unwrap().last().unwrap()
        );
    }
    if idle_minutes > 0 {
        let start = Instant::now();
        let mut snapshot = probe.snapshot_inputs()?;
        snapshot["creation_elapsed_ms"] = json!(start.elapsed().as_secs_f64() * 1000.0);
        let warmup = phase(&mut probe, "snapshot_warmup", |p| p.fast())?;
        report["idle_snapshot"] = snapshot;
        report["idle_warmup"] = warmup;
        report["idle_samples"] = json!([]);
        std::fs::write(&output, serde_json::to_vec_pretty(&report)?)?;
        let schedule = Instant::now();
        for minute in 1..=idle_minutes {
            std::thread::sleep(
                Duration::from_secs(minute as u64 * 60).saturating_sub(schedule.elapsed()),
            );
            let idle = phase(&mut probe, "idle_readonly_copy", |p| p.fast())?;
            println!("idle minute {minute}: {idle}");
            report["idle_samples"]
                .as_array_mut()
                .unwrap()
                .push(json!({"minute":minute,"fast":idle}));
            std::fs::write(&output, serde_json::to_vec_pretty(&report)?)?;
        }
    }
    println!("report: {}", output.display());
    Ok(())
}
