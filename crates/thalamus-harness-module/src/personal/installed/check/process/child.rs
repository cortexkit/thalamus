use super::App;
use std::{io, process::ExitStatus};
use thalamus_harness::process_identity::IdentityError;
use tokio::process::Command;

#[cfg(windows)]
use crate::claude_code::process::windows::{Child as Native, ChildStdin, ChildStdout};
#[cfg(unix)]
use thalamus_harness::process_identity::{HostEnvironment, OwnedAsyncChild as Native};
#[cfg(unix)]
use tokio::process::{ChildStdin, ChildStdout};

pub(super) struct Child {
    native: Native,
    pub(super) stdin: Option<ChildStdin>,
    pub(super) stdout: Option<ChildStdout>,
}

impl Child {
    #[cfg(unix)]
    pub(super) fn spawn(mut command: Command, _: App) -> Result<Self, IdentityError> {
        let mut native = Native::spawn_watched_private_group(&mut command, HostEnvironment::Clear)?;
        let stdin = native.stdin.take();
        let stdout = native.stdout.take();
        Ok(Self {
            native,
            stdin,
            stdout,
        })
    }

    #[cfg(windows)]
    pub(super) fn spawn(command: Command, app: App) -> Result<Self, IdentityError> {
        let command = command.as_std();
        let (native, stdin, stdout) = crate::claude_code::process::windows::spawn(
            std::path::Path::new(command.get_program()),
            command.get_args(),
            command
                .get_current_dir()
                .expect("check has a working directory"),
            command
                .get_envs()
                .filter_map(|(name, value)| Some((name, value?))),
            |_| Ok(()),
        )?;
        Ok(Self {
            native,
            stdin: (app == App::Pi).then_some(stdin),
            stdout: Some(stdout),
        })
    }

    pub(super) async fn wait_for_exit(&self) -> io::Result<ExitStatus> {
        self.native.wait_for_exit().await
    }

    #[cfg(unix)]
    pub(super) async fn stop(mut self) -> io::Result<()> {
        self.native.start_watched_stop()?;
        self.native.wait().await.map(|_| ())
    }

    #[cfg(windows)]
    pub(super) async fn stop(self) -> io::Result<()> {
        // A Setup process has no turn to finish. Stop the job even if its leader already exited.
        self.native.end_job().await
    }
}

/// The test runs itself as the program that Setup checks, which starts itself once more and ends.
/// That second process holds the same output, which reaches its end only when nobody does.
#[cfg(all(test, windows))]
#[tokio::test]
async fn personal_check_stop_ends_what_the_ended_program_started() {
    use std::time::Duration;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};

    const NAME: &str = "personal::installed::check::process::child::personal_check_stop_ends_what_the_ended_program_started";
    const ROLE: &str = "CORTEXKIT_TEST_ROLE";
    const UP: &str = "the second process is up";
    let itself = |role: &str| {
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", NAME, "--nocapture"])
            .env(ROLE, role);
        command
    };
    match std::env::var(ROLE).as_deref() {
        Ok("program") => {
            drop(itself("second").spawn().unwrap());
            return;
        }
        Ok(_) => {
            println!("{UP}");
            return std::thread::sleep(Duration::from_secs(120));
        }
        Err(_) => {}
    }
    let folder = tempfile::tempdir().unwrap();
    let mut command = itself("program");
    // The checks start a program with only the variables they name.
    command.envs(std::env::vars_os()).current_dir(folder.path());
    let mut child = Child::spawn(command.into(), App::Opencode2).unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let limit = Duration::from_secs(60);
    tokio::time::timeout(limit, async {
        while !lines.next_line().await.unwrap().unwrap().contains(UP) {}
        child.wait_for_exit().await.unwrap();
    })
    .await
    .expect("the program goes on");
    child.stop().await.unwrap();
    let mut rest = lines.into_inner();
    tokio::time::timeout(Duration::from_secs(20), rest.read_to_end(&mut Vec::new()))
        .await
        .expect("the second process outlived Setup")
        .unwrap();
}
