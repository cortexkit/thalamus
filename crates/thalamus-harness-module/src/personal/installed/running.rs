use super::service::{self, Service};
use crate::personal::profiles::App;
use serde::Serialize;
use std::path::{Path, PathBuf};

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
};

#[derive(Serialize)]
pub(super) struct Running {
    pid: u32,
    folder: Option<PathBuf>,
    /// `window`, `server` (one that the person started by hand) or `service` (OpenCode's own
    /// background server).
    kind: &'static str,
    #[serde(flatten)]
    service: Option<Service>,
}

pub(super) struct Snapshot {
    data: PathBuf,
    processes: BTreeMap<u32, Process>,
    managed: BTreeSet<u32>,
    /// Which background servers work now or rest.
    busy: BTreeMap<u32, bool>,
}

struct Process {
    parent: u32,
    #[cfg(unix)]
    command: String,
    #[cfg(windows)]
    program: PathBuf,
    #[cfg(windows)]
    arguments: Option<Vec<std::ffi::OsString>>,
}

impl Process {
    /// Whether the command line has one of `words` as an argument.
    fn has(&self, words: &[&str]) -> bool {
        #[cfg(unix)]
        {
            let arguments = self.command.split_whitespace().skip(1);
            arguments.into_iter().any(|arg| words.contains(&arg))
        }
        #[cfg(windows)]
        {
            let mut arguments = self.arguments.iter().flatten();
            arguments.any(|arg| words.iter().any(|word| arg == word))
        }
    }
}

impl Snapshot {
    /// `state` is the folder where OpenCode's background servers name themselves.
    pub(super) async fn read(data: &Path, state: &Path) -> Option<Self> {
        let mut found = Self::processes(data).await?;
        let servers: BTreeSet<_> = found
            .processes
            .iter()
            .filter(|(_, process)| process.has(&["--service"]))
            .map(|(&pid, _)| pid)
            .collect();
        if !servers.is_empty() {
            found.busy = service::busy(state, &servers).await;
        }
        Some(found)
    }

    /// What OpenCode's process `pid` is, and for its background server how it is ended. `program`
    /// is the OpenCode that the person's shell finds, and `resolved` the file behind it.
    fn opencode(
        &self,
        pid: u32,
        exe: &Path,
        program: &Path,
        resolved: &Path,
    ) -> (&'static str, Option<Service>) {
        let process = &self.processes[&pid];
        if !process.has(&["serve", "server"]) {
            return ("window", None);
        }
        if !process.has(&["--service"]) {
            return ("server", None);
        }
        // The person knows the command by the name in their shell, not by the file in a package
        // folder. An update can have removed the file that the server was started from.
        let program = if exe != resolved && exe.is_absolute() && exe.is_file() {
            exe
        } else {
            program
        };
        let service = Service::of(program, self.busy.get(&pid).copied());
        ("service", Some(service))
    }

    #[cfg(windows)]
    async fn processes(data: &Path) -> Option<Self> {
        use thalamus_harness::process_identity::processes_of_current_user;

        let data = data.to_owned();
        tokio::task::spawn_blocking(move || {
            let processes = processes_of_current_user(&[
                "opencode.exe",
                "opencode2.exe",
                "node.exe",
                "bun.exe",
            ])
            .ok()?
            .into_iter()
            .map(|record| {
                (
                    record.pid,
                    Process {
                        parent: record.parent,
                        program: record.program,
                        arguments: record.arguments,
                    },
                )
            })
            .collect();
            let managed = holders(&data);
            Some(Self {
                data: data.canonicalize().unwrap_or(data),
                processes,
                managed,
                busy: BTreeMap::new(),
            })
        })
        .await
        .ok()?
    }

    #[cfg(unix)]
    async fn processes(data: &Path) -> Option<Self> {
        let uid = thalamus_harness::process_identity::current_uid().ok()?;
        let mut ps = tokio::process::Command::new("/bin/ps");
        ps.args(["-ww", "-ax", "-o", "uid=,pid=,ppid=,command="])
            .kill_on_drop(true);
        let result = tokio::time::timeout(std::time::Duration::from_secs(2), ps.output())
            .await
            .ok()?
            .ok()?;
        if !result.status.success() {
            return None;
        }
        let processes = String::from_utf8_lossy(&result.stdout)
            .lines()
            .filter_map(|line| {
                let (owner, line) = first(line)?;
                if owner.parse::<u32>().ok()? != uid {
                    return None;
                }
                let (pid, line) = first(line)?;
                let (parent, command) = first(line)?;
                Some((
                    pid.parse().ok()?,
                    Process {
                        parent: parent.parse().ok()?,
                        command: command.to_owned(),
                    },
                ))
            })
            .collect();
        let managed = holders(data);
        Some(Self {
            data: data.to_owned(),
            processes,
            managed,
            busy: BTreeMap::new(),
        })
    }

    #[cfg(windows)]
    pub(super) fn app(&self, app: App, found: &Path) -> Vec<Running> {
        let selected = found.canonicalize().unwrap_or_else(|_| found.to_owned());
        self.processes
            .iter()
            .filter_map(|(&pid, process)| {
                if self.started_by_module(pid) {
                    return None;
                }
                let name = process.program.file_name()?.to_str()?.to_ascii_lowercase();
                let arguments = process.arguments.as_deref().unwrap_or_default();
                let exe = process
                    .program
                    .canonicalize()
                    .unwrap_or_else(|_| process.program.clone());
                let applies = match app {
                    App::Opencode2 => {
                        exe == selected || matches!(name.as_str(), "opencode.exe" | "opencode2.exe")
                    }
                    App::Pi => {
                        name == "pi.exe"
                            || (matches!(name.as_str(), "node.exe" | "bun.exe")
                                && windows_pi_entry(arguments))
                    }
                };
                if !applies || exe.starts_with(&self.data) {
                    return None;
                }
                let (kind, service) = match app {
                    App::Opencode2 => self.opencode(pid, &exe, found, &selected),
                    App::Pi => ("window", None),
                };
                // Obtaining a running process's current directory would require reading its memory.
                Some(Running {
                    pid,
                    folder: None,
                    kind,
                    service,
                })
            })
            .collect()
    }

    #[cfg(unix)]
    pub(super) fn app(&self, app: App, found: &Path) -> Vec<Running> {
        let program = found.canonicalize().unwrap_or_else(|_| found.to_owned());
        self.processes
            .iter()
            .filter_map(|(&pid, process)| {
                if self.started_by_module(pid) {
                    return None;
                }
                let (arg0, arguments) = first(&process.command)?;
                let exe = exe(pid).unwrap_or_else(|| PathBuf::from(arg0));
                let name = exe.file_name()?.to_str()?;
                let applies = match app {
                    App::Opencode2 => exe == program || matches!(name, "opencode" | "opencode2"),
                    App::Pi => {
                        name == "pi" || (matches!(name, "node" | "bun") && pi_entry(pid, arguments))
                    }
                };
                if !applies || exe.starts_with(&self.data) {
                    return None;
                }
                let (kind, service) = match app {
                    App::Opencode2 => self.opencode(pid, &exe, found, &program),
                    App::Pi => ("window", None),
                };
                Some(Running {
                    pid,
                    folder: cwd(pid),
                    kind,
                    service,
                })
            })
            .collect()
    }

    fn started_by_module(&self, mut pid: u32) -> bool {
        for _ in 0..128 {
            if pid == std::process::id() || self.managed.contains(&pid) {
                return true;
            }
            let Some(process) = self.processes.get(&pid) else {
                break;
            };
            if process.parent == pid || process.parent <= 1 {
                break;
            }
            pid = process.parent;
        }
        false
    }
}

#[cfg(unix)]
fn first(line: &str) -> Option<(&str, &str)> {
    let line = line.trim_start();
    let end = line.find(char::is_whitespace).unwrap_or(line.len());
    (end > 0).then(|| (&line[..end], line[end..].trim_start()))
}

fn holders(data: &Path) -> BTreeSet<u32> {
    use thalamus_harness::process_identity::read_identity;
    use thalamus_holder::record;
    let Ok(files) = fs::read_dir(thalamus_holder::holders_dir(data)) else {
        return BTreeSet::new();
    };
    files
        .flatten()
        .filter(|file| file.path().extension().is_some_and(|ext| ext == "json"))
        .filter_map(|file| record::read_record(&file.path()).ok().flatten())
        .flat_map(|record| {
            let host = record.host.map(|host| host.identity);
            #[cfg(unix)]
            {
                host
            }
            #[cfg(windows)]
            {
                [
                    host,
                    Some(record.holder.identity),
                    record.keeper.map(|keeper| keeper.identity),
                ]
                .into_iter()
                .flatten()
            }
        })
        .filter_map(|identity| {
            let pid = identity.pid;
            (read_identity(pid).ok().flatten().as_ref() == Some(&identity)).then_some(pid)
        })
        .collect()
}

#[cfg(windows)]
fn windows_pi_entry(arguments: &[std::ffi::OsString]) -> bool {
    arguments
        .iter()
        .filter_map(|arg| arg.to_str())
        .find(|arg| !arg.starts_with('-'))
        .is_some_and(|script| {
            let script = script.replace('\\', "/").to_ascii_lowercase();
            script.contains("/@earendil-works/pi-coding-agent/") || script.ends_with("/pi")
        })
}

#[cfg(all(test, unix))]
#[test]
fn the_background_server_of_opencode_is_told_apart_and_says_how_it_ends() {
    // Above every process number that a system gives, so that no real process is looked at.
    let pids = [4_000_000_001_u32, 4_000_000_002, 4_000_000_003];
    let commands = [
        "/nowhere/opencode serve --service",
        "/nowhere/opencode serve --port 4096",
        "/nowhere/opencode",
    ];
    let processes = pids.into_iter().zip(commands).map(|(pid, command)| {
        let command = command.to_owned();
        (pid, Process { parent: 1, command })
    });
    let snapshot = Snapshot {
        data: "/nowhere/module".into(),
        processes: processes.collect(),
        managed: BTreeSet::new(),
        busy: [(pids[0], true)].into(),
    };
    let running = snapshot.app(App::Opencode2, Path::new("/nowhere/installed/opencode"));
    assert_eq!(
        serde_json::to_value(running).unwrap(),
        serde_json::json!([
            {"pid": pids[0], "folder": null, "kind": "service", "busy": true,
             "stop": ["/nowhere/installed/opencode", "service", "stop"],
             "start": ["/nowhere/installed/opencode", "service", "start"]},
            {"pid": pids[1], "folder": null, "kind": "server"},
            {"pid": pids[2], "folder": null, "kind": "window"},
        ])
    );
}

#[cfg(all(test, unix))]
#[test]
fn the_background_server_is_ended_by_the_command_that_the_person_types() {
    let folder = tempfile::tempdir().unwrap();
    let root = folder.path().canonicalize().unwrap();
    let (package, other, typed) = (root.join("opencode"), root.join("old"), root.join("bin"));
    std::fs::write(&package, "").unwrap();
    std::fs::write(&other, "").unwrap();
    std::os::unix::fs::symlink(&package, &typed).unwrap();
    let pid = 4_000_000_001;
    let process = Process {
        parent: 1,
        command: "opencode serve --service".into(),
    };
    let snapshot = Snapshot {
        data: root.join("module"),
        processes: [(pid, process)].into(),
        managed: BTreeSet::new(),
        busy: BTreeMap::new(),
    };
    for (exe, ends) in [(&package, &typed), (&other, &other)] {
        let (_, service) = snapshot.opencode(pid, exe, &typed, &package);
        let service = serde_json::to_value(service).unwrap();
        assert_eq!(service["stop"][0], serde_json::json!(ends));
    }
}

#[cfg(all(test, windows))]
#[test]
fn personal_windows_running_leaves_out_the_modules_process_tree_and_non_pi_nodes() {
    fn process(parent: u32, program: &str, args: &[&str]) -> Process {
        Process {
            parent,
            program: program.into(),
            arguments: Some(args.iter().map(Into::into).collect()),
        }
    }
    let pids: Vec<_> = (10..)
        .filter(|pid| *pid != std::process::id())
        .take(6)
        .collect();
    let s = Snapshot {
        data: r"Q:\test\module".into(),
        processes: [
            (pids[0], process(0, r"Q:\test\bin\OpenCode.exe", &["serve"])),
            (
                pids[1],
                process(
                    0,
                    r"Q:\test\node.exe",
                    &[r"Q:\test\their Pi\node_modules\@earendil-works\pi-coding-agent\dist\cli.js"],
                ),
            ),
            (
                pids[2],
                process(0, r"Q:\test\node.exe", &[r"Q:\test\another.js"]),
            ),
            (
                pids[3],
                process(std::process::id(), r"Q:\test\opencode.exe", &[]),
            ),
            (pids[4], process(pids[5], r"Q:\test\opencode.exe", &[])),
            (pids[5], process(0, r"Q:\test\keeper.exe", &[])),
        ]
        .into(),
        managed: [pids[5]].into(),
        busy: BTreeMap::new(),
    };
    let rows =
        |app| serde_json::to_value(s.app(app, Path::new(r"Q:\test\not-the-same.exe"))).unwrap();
    assert_eq!(
        rows(App::Opencode2),
        serde_json::json!([{"pid":pids[0],"folder":null,"kind":"server"}])
    );
    assert_eq!(
        rows(App::Pi),
        serde_json::json!([{"pid":pids[1],"folder":null,"kind":"window"}])
    );
}

#[cfg(unix)]
fn exe(pid: u32) -> Option<PathBuf> {
    let file = fs::read_link(format!("/proc/{pid}/exe")).ok()?;
    // Linux's mark for a program whose file was removed or replaced while it runs.
    let path = file
        .to_str()
        .and_then(|file| file.strip_suffix(" (deleted)"));
    Some(path.map(PathBuf::from).unwrap_or(file))
}

/// An app that updated itself while a window was open still runs from the file it replaced.
#[cfg(all(test, target_os = "linux"))]
#[test]
fn a_program_replaced_while_it_runs_keeps_its_path() {
    let folder = tempfile::tempdir().unwrap();
    let program = folder.path().canonicalize().unwrap().join("opencode");
    // Another process writes it: a child that a test beside this one starts could otherwise
    // inherit the open file, and Linux refuses to run a program that is open for writing.
    let copied = std::process::Command::new("cp")
        .arg("/bin/sleep")
        .arg(&program)
        .status()
        .unwrap();
    assert!(copied.success());
    let mut running = std::process::Command::new(&program)
        .arg("60")
        .spawn()
        .unwrap();
    fs::remove_file(&program).unwrap();
    let found = exe(running.id());
    running.kill().unwrap();
    running.wait().unwrap();
    assert_eq!(found, Some(program));
}

#[cfg(unix)]
fn cwd(pid: u32) -> Option<PathBuf> {
    fs::read_link(format!("/proc/{pid}/cwd")).ok()
}

#[cfg(unix)]
fn pi_entry(pid: u32, arguments: &str) -> bool {
    let names_pi =
        |arg: &str| arg.contains("/@earendil-works/pi-coding-agent/") || arg.ends_with("/pi");
    if let Ok(args) = fs::read(format!("/proc/{pid}/cmdline")) {
        let args = String::from_utf8_lossy(&args);
        args.split('\0')
            .skip(1)
            .find(|arg| !arg.starts_with('-'))
            .is_some_and(names_pi)
    } else {
        arguments
            .split_whitespace()
            .find(|arg| !arg.starts_with('-'))
            .is_some_and(names_pi)
    }
}
