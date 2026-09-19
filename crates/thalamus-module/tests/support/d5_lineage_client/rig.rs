use std::{
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::OnceLock,
    time::Duration,
};

#[path = "evidence.rs"]
mod evidence;

const PIN: &str = "d95a6d620d46e7f8905d47f31c937fa0705f500f";
static BIN: OnceLock<PathBuf> = OnceLock::new();

pub fn daemon_binary() -> PathBuf {
    BIN.get_or_init(|| {
        let root = PathBuf::from(
            std::env::var_os("THALAMUS_SUBCONSCIOUS_ROOT")
                .expect("set THALAMUS_SUBCONSCIOUS_ROOT to the clean pinned daemon checkout"),
        );
        let git = |args: &[&str]| {
            let output = Command::new("git")
                .current_dir(&root)
                .args(args)
                .output()
                .unwrap();
            assert!(output.status.success());
            String::from_utf8(output.stdout).unwrap()
        };
        assert_eq!(git(&["rev-parse", "HEAD"]).trim(), PIN);
        assert!(
            git(&["status", "--porcelain", "--untracked-files=no"]).is_empty(),
            "daemon source modified"
        );
        let output = Command::new(env!("CARGO"))
            .current_dir(&root)
            .args([
                "build",
                "--locked",
                "--bin",
                "ck-subc",
                "--message-format=json-render-diagnostics",
            ])
            .stderr(Stdio::inherit())
            .output()
            .unwrap();
        assert!(output.status.success(), "pinned daemon build failed");
        String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .find_map(|msg| {
                if msg["target"]["name"] == "ck-subc" {
                    msg["executable"].as_str().map(PathBuf::from)
                } else {
                    None
                }
            })
            .unwrap()
    })
    .clone()
}

pub struct Rig {
    child: Child,
    pub root: PathBuf,
    pub connection: PathBuf,
}

/// Terminate gateways left behind by earlier runs of this rig.
///
/// The rig's `Drop` kills the daemon's process group and the pinned daemon puts
/// supervised modules in that same group, so an ordinary finish leaves nothing. A
/// harness killed outright never runs `Drop` at all, and a gateway deliberately
/// outlives the loss of its control connection rather than dropping in-flight
/// requests, so the module survives its daemon and is reparented. Cleanup that runs
/// at exit cannot cover being killed; the next start is the only point that always
/// arrives. An orphan matters beyond the process: it holds a lease and an open
/// database under a directory an operator may be about to reclaim.
///
/// Matching is by the `--subc` path, which names one connection file, rather than by
/// a process name a supervised gateway also answers to. Only paths under this rig's
/// own runs directory qualify.
fn sweep_orphans_from_earlier_runs() {
    let runs_root = evidence::runs_root();
    let Some(marker) = runs_root.to_str() else {
        return;
    };
    let Ok(output) = Command::new("/bin/ps")
        .args(["-eo", "pid=,command="])
        .output()
    else {
        return;
    };
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        let Some((pid, command)) = line.trim_start().split_once(char::is_whitespace) else {
            continue;
        };
        if !is_orphan_of_this_rig(command, marker) {
            continue;
        }
        let _ = Command::new("/bin/kill").args(["-KILL", pid]).status();
    }
}

/// Decide whether one command line names a gateway belonging to this rig.
///
/// Separated from the sweep because this predicate is the whole safety boundary:
/// everything it accepts gets killed, and the same binary name appears in the
/// operator's own supervised process. It is tested directly against both shapes.
fn is_orphan_of_this_rig(command: &str, runs_root: &str) -> bool {
    command.contains("ck-thalamus") && command.contains(runs_root)
}

impl Rig {
    pub async fn start() -> Self {
        sweep_orphans_from_earlier_runs();
        let binary = daemon_binary();
        let root = evidence::new_run("adapter");
        std::fs::create_dir_all(root.join("config/cortexkit")).unwrap();
        std::fs::create_dir_all(root.join("runtime")).unwrap();
        std::fs::write(
            root.join("config/cortexkit/subc.jsonc"),
            r#"{"version":1,"modules":{}}"#,
        )
        .unwrap();
        // Both streams land in one file because the daemon's diagnostics arrive on
        // STDOUT: subc-core installs `tracing_subscriber::fmt()`, whose default
        // writer is `io::stdout`. Attaching only stderr produced a daemon.log that
        // was always empty, which reads like a daemon with nothing to say rather
        // than one whose output was thrown away.
        let log_path = root.join("daemon.log");
        let log = std::fs::File::create(&log_path).unwrap();
        let log_err = log.try_clone().unwrap();
        use std::os::unix::process::CommandExt;
        let child = Command::new(binary)
            .process_group(0)
            .env("XDG_CONFIG_HOME", root.join("config"))
            .env("XDG_RUNTIME_DIR", root.join("runtime"))
            .env("XDG_DATA_HOME", root.join("data"))
            .env("SUBC_PORT", "0")
            .stdout(log)
            .stderr(log_err)
            .spawn()
            .unwrap();
        let connection = root.join("runtime/subc-connection.json");
        let rig = Self {
            child,
            root,
            connection,
        };
        tokio::time::timeout(Duration::from_secs(60), async {
            while !rig.connection.exists() {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("daemon connection file");
        // Require a line from a daemon that has demonstrably started, so this file
        // can distinguish a quiet daemon from a discarded one. Bounded rather than
        // immediate: the startup line is emitted around the same instant the
        // connection file appears and can land just after it.
        tokio::time::timeout(Duration::from_secs(10), async {
            while std::fs::read_to_string(&log_path)
                .unwrap_or_default()
                .trim()
                .is_empty()
            {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "daemon published its connection file but {} stayed empty, so daemon-side diagnostics are being discarded",
                log_path.display()
            )
        });
        rig
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        let _ = Command::new("/bin/kill")
            .args(["-TERM", "--", &format!("-{}", self.child.id())])
            .status();
        for _ in 0..20 {
            if self.child.try_wait().unwrap().is_some() {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let _ = Command::new("/bin/kill")
            .args(["-KILL", "--", &format!("-{}", self.child.id())])
            .status();
        let _ = self.child.wait();
    }
}

#[cfg(test)]
mod sweep_tests {
    use super::*;

    /// The sweep kills by pattern, so the pattern is what has to be right.
    ///
    /// The dangerous direction is not failing to reap an orphan, which costs a stale
    /// process; it is matching the gateway serving live traffic, which is the same
    /// binary name under a different connection file. Both shapes are asserted here
    /// because a predicate that has only ever seen the one it should accept cannot
    /// show that it rejects anything.
    #[test]
    fn sweep_matches_this_rig_and_spares_the_supervised_gateway() {
        let runs_root =
            "/Users/someone/.local/share/cortexkit/thalamus/verification/d5-lineage-client";

        let orphan = format!(
            "/repo/target/debug/ck-thalamus --subc {runs_root}/adapter-123-456-0/runtime/subc-connection.json"
        );
        assert!(
            is_orphan_of_this_rig(&orphan, runs_root),
            "a gateway launched against this rig's own run directory is ours to reap"
        );

        let supervised = "/Users/someone/.local/share/cortexkit/bin/ck-thalamus --subc /Users/someone/.local/share/cortexkit/run/subc-connection.json";
        assert!(
            !is_orphan_of_this_rig(supervised, runs_root),
            "the supervised gateway shares the binary name and must never match"
        );

        // A different rig's runs directory is also not ours: the binary name alone
        // decides nothing, which is the property that keeps the two cases apart.
        let other_rig = format!(
            "/repo/target/debug/ck-thalamus --subc {}/other-rig/run/subc-connection.json",
            runs_root.trim_end_matches("/d5-lineage-client")
        );
        assert!(
            !is_orphan_of_this_rig(&other_rig, runs_root),
            "only this rig's runs directory qualifies"
        );
    }
}
