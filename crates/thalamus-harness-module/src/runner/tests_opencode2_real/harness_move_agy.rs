//! Antigravity host and loopback model setup for real sealed moves.

use super::*;
use std::io::BufRead;
use std::process::{Command, Stdio};

pub(super) const MODEL: &str = "antigravity-gemini-4-neon";

pub(super) struct Upstream(std::process::Child);

impl Drop for Upstream {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

pub(super) fn upstream(out: &std::path::Path) -> (Upstream, std::net::SocketAddr) {
    std::fs::create_dir_all(out).unwrap();
    let mut child = Command::new("python3")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../probes/antigravity-linux/stand-in.py"
        ))
        .arg(out)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut port = String::new();
    std::io::BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut port)
        .unwrap();
    (
        Upstream(child),
        (
            std::net::Ipv4Addr::LOCALHOST,
            port.trim().parse::<u16>().unwrap(),
        )
            .into(),
    )
}

/// The module's Antigravity host for `rig`, run from the agent at `agy_bin`, whose release
/// is `THALAMUS_ANTIGRAVITY_VERSION` or else the pinned one.
pub(super) fn antigravity_host(
    rig: &Rig,
    agy_bin: std::ffi::OsString,
) -> Arc<crate::antigravity::host::AntigravityHost> {
    antigravity_at(&rig.root, &rig.ledger, agy_bin)
}

pub(super) fn antigravity_at(
    root: &std::path::Path,
    ledger: &crate::management::SharedLedger,
    agy_bin: std::ffi::OsString,
) -> Arc<crate::antigravity::host::AntigravityHost> {
    crate::antigravity::host::AntigravityHost::new(
        ledger.clone(),
        crate::antigravity::Config {
            executable: std::path::PathBuf::from(agy_bin).canonicalize().unwrap(),
            version: std::env::var("THALAMUS_ANTIGRAVITY_VERSION")
                .unwrap_or_else(|_| crate::antigravity::PINNED_VERSION.into()),
            gateway: true,
        },
        root,
    )
}

/// The Antigravity host served by `runner`, its gateway forwarding to the loopback
/// stand-in at `addr`.
pub(super) async fn start_antigravity(
    runner: &Arc<Runner>,
    rig: &Rig,
    agy: &Arc<crate::antigravity::host::AntigravityHost>,
    addr: std::net::SocketAddr,
) -> crate::wire::Antigravity {
    serve_antigravity(runner, &rig.ledger, agy, addr).await
}

pub(super) async fn serve_antigravity(
    runner: &Arc<Runner>,
    ledger: &crate::management::SharedLedger,
    agy: &Arc<crate::antigravity::host::AntigravityHost>,
    addr: std::net::SocketAddr,
) -> crate::wire::Antigravity {
    agy.attach_runner(runner);
    let deps = crate::antigravity::ports::deps(
        runner,
        agy,
        crate::antigravity::ports::Upstream::Loopback {
            addr,
            synthetic_account: true,
        },
        None,
    )
    .unwrap();
    crate::wire::start_antigravity_with_deps(runner, ledger, agy.clone(), deps)
        .await
        .unwrap()
}
