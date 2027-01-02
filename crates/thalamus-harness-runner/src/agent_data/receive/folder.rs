use super::{failed, stage, ErrorBody};
use crate::{
    agent_streams::{door::DoorError, live::SubcDoor},
    module_identity::PREFRONTAL_IDS,
};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

#[async_trait::async_trait]
pub trait Registry: Send + Sync {
    async fn call(&self, method: &str, params: Value) -> Result<Value, DoorError>;
}

#[async_trait::async_trait]
impl Registry for SubcDoor {
    async fn call(&self, method: &str, params: Value) -> Result<Value, DoorError> {
        self.entorhinal(method, params).await
    }
}

#[derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Folder {
    pub project: String,
    pub path: String,
}

/// The folder of `agent` in its project ([`of_project`]). In a project without folders the
/// agent works in the one that Prefrontal keeps for it, beside this module's data folder `data`.
pub(super) async fn find(
    registry: &dyn Registry,
    agent: &str,
    former: Option<&Path>,
    data: &Path,
) -> Result<Folder, ErrorBody> {
    let project = agent_project(registry, agent).await?.ok_or_else(|| {
        failed(
            "receiver_project_missing",
            format!("agent {agent} has no project on the receiver"),
        )
    })?;
    let known = project_folders(registry, &project, None).await?;
    if known.folders.is_empty() && known.without_folders {
        let own = own_folder(data, agent)?;
        return Ok(Folder {
            project,
            path: stage::blocking(move || provide(own)).await?,
        });
    }
    pick(project, known.folders, former)
}

/// Where Prefrontal keeps the files of `agent`: three levels in its data folder, which stands
/// beside this module's. It spells the path the same way when it starts the chat.
fn own_folder(data: &Path, agent: &str) -> Result<[PathBuf; 4], ErrorBody> {
    let plain = |byte: u8| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-');
    let beside = data
        .parent()
        .filter(|_| !agent.is_empty() && agent.bytes().all(plain));
    let module = beside.map(|beside| beside.join(PREFRONTAL_IDS[0]));
    let module = module.ok_or_else(|| {
        failed(
            "receiver_folder_missing",
            format!("agent {agent} has no folder of its own on the receiver"),
        )
    })?;
    let agents = module.join("agents");
    let own = agents.join(agent);
    let workspace = own.join("workspace");
    Ok([module, agents, own, workspace])
}

/// Prefrontal makes the folder when it starts the chat, or when the agent's files arrive, and
/// that can be later than this. An empty one doesn't stand in its way.
fn provide(levels: [PathBuf; 4]) -> Result<String, ErrorBody> {
    for level in &levels {
        stage::mkdir(level)?;
    }
    let [.., workspace] = levels;
    workspace
        .into_os_string()
        .into_string()
        .map_err(|_| malformed_path())
}

fn malformed_path() -> ErrorBody {
    failed(
        "receiver_folder_missing",
        "the agent's own folder on the receiver can't be written as text".to_owned(),
    )
}

pub(super) async fn agent_project(
    registry: &dyn Registry,
    agent: &str,
) -> Result<Option<String>, ErrorBody> {
    let fleet = query(registry, "agent.fleet_identity", json!({})).await?;
    let agents = fleet["agents"]
        .as_array()
        .ok_or_else(|| malformed("agent.fleet_identity"))?;
    let row = agents
        .iter()
        .find(|row| row["agentId"] == agent)
        .ok_or_else(|| {
            failed(
                "receiver_project_missing",
                format!("agent {agent} is not recorded on the receiver"),
            )
        })?;
    match row.get("project") {
        None | Some(Value::Null) => Ok(None),
        Some(project) => project["id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .map(|id| Some(id.to_owned()))
            .ok_or_else(|| malformed("agent.fleet_identity")),
    }
}

pub(super) async fn of_project(
    registry: &dyn Registry,
    project: &str,
    former: Option<&Path>,
) -> Result<Folder, ErrorBody> {
    let known = project_folders(registry, project, None).await?;
    pick(project.to_owned(), known.folders, former)
}

/// The name of the folder at `path`, which can be from a computer with another system: on a Mac
/// the standard library takes the whole of `C:\\work\\shop` for a name.
fn last_name(path: &str) -> Option<&str> {
    let of_windows = path.as_bytes().get(1) == Some(&b':') || path.starts_with("\\\\");
    path.rsplit(|c| c == '/' || (of_windows && c == '\\'))
        .find(|name| !name.is_empty())
}

/// Prefer the former path, then a unique matching name, then the registry's first folder.
fn pick(project: String, roots: Vec<String>, former: Option<&Path>) -> Result<Folder, ErrorBody> {
    let path = former
        .and_then(|former| {
            roots
                .iter()
                .find(|path| Path::new(path) == former)
                .or_else(|| {
                    let name = last_name(former.to_str()?)?;
                    let mut matching = roots.iter().filter(|path| last_name(path) == Some(name));
                    matching.next().filter(|_| matching.next().is_none())
                })
        })
        .or_else(|| roots.first())
        .ok_or_else(|| {
            failed(
                "receiver_folder_missing",
                format!("project {project} has no approved, bound folder on the receiver"),
            )
        })?;
    Ok(Folder {
        path: path.clone(),
        project,
    })
}

/// A project as the registry knows it on this computer.
#[derive(Default)]
pub(super) struct Known {
    /// Its approved folders that are there.
    pub folders: Vec<String>,
    /// It was made without folders. A project whose folders are only missing here wasn't.
    without_folders: bool,
}

pub(super) async fn project_folders(
    registry: &dyn Registry,
    project: &str,
    chosen: Option<&Path>,
) -> Result<Known, ErrorBody> {
    let inventory = query(registry, "enumerate", json!({})).await?;
    let projects = inventory["projects"]
        .as_array()
        .ok_or_else(|| malformed("enumerate"))?;
    let mut known = Known::default();
    for row in projects.iter().filter(|row| row["projectId"] == project) {
        known.without_folders |= row["rootless"] == true;
        let roots = row["rootRecords"]
            .as_array()
            .ok_or_else(|| malformed("enumerate"))?;
        for root in roots {
            if root["approval"]["state"] != "approved" || root["identity"] != "bound" {
                continue;
            }
            let path = root["root"]
                .as_str()
                .ok_or_else(|| malformed("enumerate"))?;
            if chosen.is_some_and(|chosen| Path::new(path) != chosen) {
                continue;
            }
            if !Path::new(path).is_absolute() || !is_directory(Path::new(path))? {
                continue;
            }
            if query(registry, "resolve", json!({"canonicalRoot": path})).await?["projectId"]
                != project
            {
                continue;
            }
            known.folders.push(path.to_owned());
        }
    }
    Ok(known)
}

pub(super) fn is_directory(path: &Path) -> Result<bool, ErrorBody> {
    match path.metadata() {
        Ok(metadata) => Ok(metadata.is_dir()),
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            ) =>
        {
            Ok(false)
        }
        Err(error) => Err(super::stage::io_error(error)),
    }
}

fn malformed(method: &str) -> ErrorBody {
    crate::agent_data::unavailable(format!("Entorhinal's {method} reply is malformed"))
}

async fn query(registry: &dyn Registry, method: &str, params: Value) -> Result<Value, ErrorBody> {
    registry.call(method, params).await.map_err(|error| {
        crate::agent_data::unavailable(format!(
            "Entorhinal {method}: {}: {}",
            error.code, error.message
        ))
    })
}

#[cfg(any(test, feature = "test-seams"))]
pub mod tests {
    use super::*;

    pub struct Inventory {
        pub roots: Vec<Value>,
        pub resolves: &'static str,
    }

    /// The registry of a computer where the agent's project was made without folders.
    pub struct WithoutFolders;

    #[async_trait::async_trait]
    impl Registry for WithoutFolders {
        async fn call(&self, method: &str, params: Value) -> Result<Value, DoorError> {
            let roots = Vec::new();
            let resolves = "";
            let mut answer = Inventory { roots, resolves }.call(method, params).await?;
            if method == "enumerate" {
                answer["projects"][1]["rootless"] = json!(true);
            }
            Ok(answer)
        }
    }

    #[async_trait::async_trait]
    impl Registry for Inventory {
        async fn call(&self, method: &str, params: Value) -> Result<Value, DoorError> {
            Ok(match method {
                "agent.fleet_identity" => {
                    assert_eq!(params, json!({}));
                    json!({"agents":[{"agentId":"other","project":{"id":"other-project"}},
                            {"agentId":"agent-1","project":{"id":"the-project"}}]})
                }
                "enumerate" => {
                    assert_eq!(params, json!({}));
                    json!({"projects":[{"projectId":"other-project","rootRecords":[root("/", "bound")]},
                            {"projectId":"the-project","rootRecords":self.roots}]})
                }
                "resolve" => {
                    assert!(self
                        .roots
                        .iter()
                        .any(|root| root["root"] == params["canonicalRoot"]));
                    json!({"projectId":self.resolves})
                }
                _ => panic!("unexpected method {method}"),
            })
        }
    }

    pub fn root(path: impl AsRef<Path>, identity: &str) -> Value {
        json!({"root":path.as_ref(), "approval":{"state":"approved"}, "identity":identity})
    }

    async fn result(roots: Vec<Value>, resolves: &'static str) -> Result<Folder, String> {
        let data = Path::new("/no/data/thalamus-harness");
        find(&Inventory { roots, resolves }, "agent-1", None, data)
            .await
            .map_err(|error| error.detail.unwrap()["reason"].as_str().unwrap().to_owned())
    }

    #[tokio::test]
    async fn one_approved_bound_existing_folder_matches_the_agents_project() {
        let dir = tempfile::tempdir().unwrap();
        let result = result(vec![root(dir.path(), "bound")], "the-project")
            .await
            .unwrap();
        assert_eq!(result.path, dir.path().to_str().unwrap());
        assert_eq!(result.project, "the-project");
    }

    /// Prefrontal keeps a folder for an agent whose project was made without any. It is made when
    /// it isn't there yet, and what lies in it stays as it is.
    #[tokio::test]
    async fn an_agent_whose_project_has_no_folders_gets_its_own() {
        let home = tempfile::tempdir().unwrap();
        let data = home.path().join("thalamus-harness");
        let own = home.path().join("prefrontal/agents/agent-1/workspace");
        let former = Path::new("/another/computer/prefrontal/agents/agent-1/workspace");
        for _ in 0..2 {
            let found = find(&WithoutFolders, "agent-1", Some(former), &data).await;
            let found = found.unwrap();
            assert_eq!(Path::new(&found.path), own);
            assert_eq!(found.project, "the-project");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = own.metadata().unwrap().permissions().mode();
                assert_eq!(mode & 0o777, 0o700);
            }
            std::fs::write(own.join("notes.md"), "kept").unwrap();
        }
        let kept = std::fs::read_to_string(own.join("notes.md")).unwrap();
        assert_eq!(kept, "kept");
    }

    /// Nothing is made behind a link that somebody put in the way.
    #[cfg(unix)]
    #[tokio::test]
    async fn an_agents_own_folder_is_never_a_link() {
        let home = tempfile::tempdir().unwrap();
        let elsewhere = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(home.path().join("prefrontal")).unwrap();
        let agents = home.path().join("prefrontal/agents");
        std::os::unix::fs::symlink(elsewhere.path(), &agents).unwrap();
        let data = home.path().join("thalamus-harness");
        assert!(find(&WithoutFolders, "agent-1", None, &data).await.is_err());
        assert_eq!(std::fs::read_dir(elsewhere.path()).unwrap().count(), 0);
    }

    #[test]
    fn an_agent_id_that_is_no_plain_name_has_no_folder() {
        for agent in ["", "..", "a/b", "agent 1"] {
            assert!(own_folder(Path::new("/data/thalamus-harness"), agent).is_err());
        }
    }

    #[tokio::test]
    async fn zero_roots_refuse() {
        assert_eq!(
            result(vec![], "the-project").await.unwrap_err(),
            "receiver_folder_missing"
        );
    }

    #[tokio::test]
    async fn several_approved_bound_folders_prefer_exact_then_unique_name_then_registry_order() {
        let home = tempfile::tempdir().unwrap();
        let first = home.path().join("z/checkout");
        let second = home.path().join("a/checkout");
        let third = home.path().join("a/work");
        for folder in [&first, &second, &third] {
            std::fs::create_dir_all(folder).unwrap();
        }
        let registry = Inventory {
            roots: [&first, &second, &third]
                .map(|folder| root(folder, "bound"))
                .into(),
            resolves: "the-project",
        };
        for (former, expected) in [
            (Some(second.as_path()), &second),
            (Some(Path::new("/old/work")), &third),
            (Some(Path::new("/old/work/")), &third),
            (Some(Path::new(r"C:\Users\old\work")), &third),
            (Some(Path::new(r"\\server\share\work")), &third),
            (Some(Path::new("/old/checkout")), &first),
            (None, &first),
        ] {
            let chosen = find(&registry, "agent-1", former, home.path());
            let chosen = chosen.await.unwrap();
            assert_eq!(Path::new(&chosen.path), expected);
        }
    }

    #[tokio::test]
    async fn approval_without_bound_identity_is_not_enough() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            result(vec![root(dir.path(), "unverifiable")], "the-project")
                .await
                .unwrap_err(),
            "receiver_folder_missing"
        );
    }

    #[tokio::test]
    async fn missing_folders_do_not_qualify() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            result(
                vec![root(dir.path().join("no-such-folder"), "bound")],
                "the-project"
            )
            .await
            .unwrap_err(),
            "receiver_folder_missing"
        );
    }

    #[tokio::test]
    async fn folder_that_resolves_to_another_project_does_not_qualify() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            result(vec![root(dir.path(), "bound")], "other-project")
                .await
                .unwrap_err(),
            "receiver_folder_missing"
        );
    }
}
