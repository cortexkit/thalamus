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

impl Rig {
    pub async fn start() -> Self {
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
