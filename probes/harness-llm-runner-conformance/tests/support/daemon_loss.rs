//! The daemon-loss survivor control.
//!
//! This is not a runner kill: the runner-only crash cuts keep their daemon
//! ([`super::held_restart`]). This control covers the other event on its own. The daemon
//! dies while a process it didn't start is still in its harness module's process group. A
//! new daemon on the same root must then refuse to start the module (`module_warming`)
//! while that survivor is alive, and start it again once the survivor has exited.
//!
//! The survivor is the test's own short-lived child. It joins the module's process group
//! only after the rig has checked that the group belongs to this rig's module. It exits
//! normally when the test closes its input pipe, or after a fixed bound if the test never
//! does. Nothing here signals the module or the survivor. The only signal goes to the
//! rig's own direct daemon child: the SIGKILL that stands for the daemon's loss.

use super::{held_restart::proc, route, Instance, Subject};
use cortexkit_role_harness::{HarnessError, RouteStamp};
use cortexkit_role_llm_runner_conformance::{LlmRunnerSubject as _, Reply};
use serde_json::{json, Value};
use std::{
    os::unix::process::{CommandExt, ExitStatusExt},
    path::Path,
    process::{Child, ChildStdin, Command, Stdio},
    time::{Duration, Instant},
};
use thalamus_harness_module::process_identity::{self, ProcessIdentity};

fn error(e: impl std::fmt::Display) -> HarnessError {
    HarnessError::new(e.to_string())
}

/// The survivor exits by itself after this long even if the test never closes its pipe.
const SURVIVOR_LIFETIME_SECS: u32 = 240;
/// How long the module may take to start, to exit after its daemon is gone, or to come
/// back once the survivor has exited.
const MODULE_BOUND: Duration = Duration::from_secs(60);

/// The harness module this rig's daemon started on `root`, with the checks that make its
/// process group safe to join: the daemon is the rig's own child working in `root`, and
/// the module is that daemon's only direct child with the harness executable, in the
/// test's user and session, leading a group of its own that is neither the test's nor
/// the daemon's.
pub(super) fn module_of(
    subject: &Subject,
    root: &Path,
    daemon: &ProcessIdentity,
) -> Result<ProcessIdentity, HarnessError> {
    use std::os::unix::fs::MetadataExt;
    if proc::cwd(daemon).map_err(error)? != root.canonicalize().map_err(error)? {
        return Err(error("the daemon does not serve this state root"));
    }
    let harness = std::fs::metadata(&subject.harness).map_err(error)?;
    let harness = (harness.dev(), harness.ino());
    let found: Vec<_> = process_identity::direct_children(daemon)
        .map_err(error)?
        .into_iter()
        .filter(|child| proc::image(child).is_ok_and(|image| image == harness))
        .collect();
    let [module] = found.as_slice() else {
        return Err(error(format!(
            "expected one harness module, found {found:?}"
        )));
    };
    let own = process_identity::read_identity(std::process::id())
        .map_err(error)?
        .ok_or_else(|| error("the test's own identity is unreadable"))?;
    if module.uid != own.uid
        || proc::session(module).map_err(error)? != proc::session(&own).map_err(error)?
    {
        return Err(error(
            "the harness module is not in the test's user and session",
        ));
    }
    if module.group != module.pid
        || module.group <= 1
        || module.group == own.group
        || module.group == daemon.group
    {
        return Err(error(format!(
            "refusing to join process group {} of module {}",
            module.group, module.pid
        )));
    }
    Ok(module.clone())
}

/// The test's own child in the module's process group. It waits for its input pipe to
/// close, or for its bounded lifetime, and then exits normally. Dropping it closes the
/// pipe and reaps it, on every path.
struct Survivor {
    child: Child,
    input: Option<ChildStdin>,
    identity: ProcessIdentity,
}

impl Survivor {
    fn join(module: &ProcessIdentity) -> Result<Self, HarnessError> {
        let group = i32::try_from(module.group).map_err(error)?;
        // The kernel accepts the group only when it exists in the test's session.
        let mut child = Command::new("python3")
            .args([
                "-c",
                "import select, sys\nselect.select([sys.stdin], [], [], float(sys.argv[1]))",
            ])
            .arg(SURVIVOR_LIFETIME_SECS.to_string())
            .process_group(group)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()
            .map_err(error)?;
        let input = child.stdin.take();
        let identity = match process_identity::read_identity(child.id()) {
            Ok(Some(identity)) => identity,
            failed => {
                // Still reaped: closing the pipe ends it at once.
                drop(input);
                let _ = child.wait();
                return Err(error(match failed {
                    Err(e) => format!("reading the survivor's identity: {e}"),
                    _ => "the survivor exited at once".into(),
                }));
            }
        };
        // From here on, Drop closes the pipe and reaps it.
        let survivor = Self {
            child,
            input,
            identity,
        };
        if survivor.identity.group != module.group {
            return Err(error("the survivor is not in the module's process group"));
        }
        Ok(survivor)
    }

    fn alive(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None))
            && process_identity::read_identity(self.child.id())
                .is_ok_and(|now| now.as_ref() == Some(&self.identity))
    }

    /// Close the pipe and reap the survivor, which must exit normally with status 0.
    fn release(mut self) -> Result<(), HarnessError> {
        self.input.take();
        let status = self.child.wait().map_err(error)?;
        if status.success() {
            Ok(())
        } else {
            Err(error(format!(
                "the survivor did not exit normally: {status:?} (signal {:?})",
                status.signal()
            )))
        }
    }
}

impl Drop for Survivor {
    fn drop(&mut self) {
        self.input.take();
        let _ = self.child.wait();
    }
}

fn stamp() -> RouteStamp {
    RouteStamp {
        principal: "reserved:conformance-owner".into(),
        scope: None,
    }
}

/// One `route.open` to the harness, answered once, with no retry.
async fn open_once(subject: &Subject, root: &Path) -> Result<Reply, HarnessError> {
    let consumer: Value =
        serde_json::from_slice(&std::fs::read(root.join("conformance-owner.json")).map_err(error)?)
            .map_err(error)?;
    let request = json!({"op":"route.open","target":{"kind":"management_surface","module_id":"thalamus-harness"},
        "identity":{"project_root":root.join("project"),"harness":subject.host.harness(),"session":super::native::bound_name("management")},
        "consumer_identity":consumer,"scope":{"owner":{"kind":"reserved","module_id":"conformance-owner"},"ref":"conformance","scope_epoch":1}});
    let mut stream = route::connect(&root.join("runtime/subc-connection.json")).await?;
    route::rpc(&mut stream, 0, 0, 1, request)
        .await
        .map_err(|failure| error(failure.message))
}

/// The module answers `role.describe` over a newly opened route.
async fn module_answers(subject: &Subject, root: &Path) -> Result<(), HarnessError> {
    let route = subject.bound_root(root, "management", &stamp()).await?;
    let mut stream = route.stream.lock().await;
    match route::rpc(
        &mut stream,
        route.channel,
        route.epoch,
        2,
        json!({"method":"role.describe","params":{}}),
    )
    .await
    .map_err(|failure| error(failure.message))?
    {
        Reply::Response(_) => Ok(()),
        refusal => Err(error(format!("role.describe: {refusal:?}"))),
    }
}

async fn wait_for<T>(
    what: &str,
    mut probe: impl FnMut() -> Result<Option<T>, HarnessError>,
) -> Result<T, HarnessError> {
    let deadline = Instant::now() + MODULE_BOUND;
    loop {
        if let Some(found) = probe()? {
            return Ok(found);
        }
        if Instant::now() >= deadline {
            return Err(error(format!("{what} within {MODULE_BOUND:?}")));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The identity of the instance's daemon, the rig's own unreaped child.
pub(super) fn daemon_identity(instance: &Instance) -> Result<ProcessIdentity, HarnessError> {
    let mut daemon = instance.state.daemon.lock().unwrap();
    let daemon = daemon
        .as_mut()
        .ok_or_else(|| error("the daemon is not running"))?;
    if daemon.try_wait().map_err(error)?.is_some() {
        return Err(error("the daemon has exited"));
    }
    process_identity::read_identity(daemon.id())
        .map_err(error)?
        .ok_or_else(|| error("the daemon has exited"))
}

/// Run the control on the fresh private `root`. Needs the restart-survival fixture
/// option (`KIT_RESTART_SURVIVAL=1`) on OpenCode 2, the configuration the runner-only
/// crash cases run under, so the harness module's process group is kept as a container
/// whose survivors the daemon records.
pub async fn survivor_control(subject: &Subject, root: &Path) -> Result<(), HarnessError> {
    if !subject.host_survives_restart() {
        return Err(error(
            "run the daemon-loss survivor control on OpenCode 2 with KIT_RESTART_SURVIVAL=1",
        ));
    }
    let first = subject.launch(root).await?;
    module_answers(subject, root).await?;
    let module = module_of(subject, root, &daemon_identity(&first)?)?;
    let mut survivor = Survivor::join(&module)?;
    eprintln!(
        "DAEMON_LOSS_CONTROL module pid={} start={} group={} survivor pid={} start={}",
        module.pid, module.start, module.group, survivor.identity.pid, survivor.identity.start
    );
    // The daemon's loss: SIGKILL to the rig's own unreaped daemon child, nothing else.
    first.state.stop(false);
    drop(first);
    // Without its daemon the module exits by itself; it is never signalled here.
    wait_for("the module did not exit after its daemon's loss", || {
        Ok(process_identity::proven_gone(&module).then_some(()))
    })
    .await?;
    if !survivor.alive() {
        return Err(error("the survivor ended before the daemon was replaced"));
    }

    let second = subject.launch(root).await?;
    // The replacement daemon must hold the module back while the survivor lives.
    let deadline = Instant::now() + MODULE_BOUND;
    let refusal = loop {
        match open_once(subject, root).await? {
            Reply::Error(refusal) if refusal.code == "module_warming" => break refusal,
            Reply::Error(other) if other.code == "target_unavailable" => {}
            other => {
                return Err(error(format!(
                    "the replacement daemon did not refuse the module while its process group held a survivor: {other:?}"
                )))
            }
        }
        if Instant::now() >= deadline {
            return Err(error(
                "the replacement daemon never answered module_warming",
            ));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let named = refusal
        .message
        .split(|c: char| !c.is_ascii_digit())
        .any(|number| number == survivor.identity.pid.to_string());
    if !named || !refusal.message.contains("survivors") {
        return Err(error(format!(
            "the refusal does not name the survivor {}: {refusal:?}",
            survivor.identity.pid
        )));
    }
    if !survivor.alive() {
        return Err(error("the survivor ended before the refusal was confirmed"));
    }
    eprintln!("DAEMON_LOSS_CONTROL refusal {refusal:?}");

    // The survivor exits normally; recovery must follow without any signal.
    survivor.release()?;
    module_answers(subject, root).await?;
    let replacement = module_of(subject, root, &daemon_identity(&second)?)?;
    if replacement == module {
        return Err(error(
            "the module answering is the one from before the daemon's loss",
        ));
    }
    eprintln!(
        "DAEMON_LOSS_CONTROL recovered module pid={} start={}",
        replacement.pid, replacement.start
    );
    drop(second);
    Ok(())
}

/// The survivor's script exits by itself once its pipe closes, and exits normally.
#[test]
fn a_survivor_exits_normally_when_its_pipe_closes() {
    use std::io::Read;
    let mut child = Command::new("python3")
        .args([
            "-c",
            "import select, sys\nselect.select([sys.stdin], [], [], float(sys.argv[1]))",
        ])
        .arg(SURVIVOR_LIFETIME_SECS.to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(200));
    assert!(
        child.try_wait().unwrap().is_none(),
        "the survivor did not wait for its pipe"
    );
    let started = Instant::now();
    drop(child.stdin.take());
    let status = child.wait().unwrap();
    assert!(status.success(), "{status:?}");
    assert!(started.elapsed() < Duration::from_secs(5));
    let mut output = String::new();
    child
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut output)
        .unwrap();
    assert!(output.is_empty());
}
