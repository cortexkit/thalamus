use super::{failed, ErrorBody};
use crate::agent_streams::{door::DoorError, live::SubcDoor};
use serde_json::{json, Value};
use std::path::Path;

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

pub(super) async fn find(registry: &dyn Registry, agent: &str) -> Result<Folder, ErrorBody> {
    let fleet = query(registry, "agent.fleet_identity", json!({})).await?;
    let agents = fleet["agents"]
        .as_array()
        .ok_or_else(|| malformed("agent.fleet_identity"))?;
    let project = agents
        .iter()
        .find(|row| row["agentId"] == agent)
        .and_then(|row| row["project"]["id"].as_str())
        .filter(|id| !id.is_empty())
        .ok_or_else(|| {
            failed(
                "receiver_project_missing",
                format!("agent {agent} has no project on the receiver"),
            )
        })?;
    of_project(registry, project).await
}

/// The one approved folder on this computer that belongs to `project`.
pub(super) async fn of_project(
    registry: &dyn Registry,
    project: &str,
) -> Result<Folder, ErrorBody> {
    let inventory = query(registry, "enumerate", json!({})).await?;
    let projects = inventory["projects"]
        .as_array()
        .ok_or_else(|| malformed("enumerate"))?;
    let mut found = None;
    for row in projects.iter().filter(|row| row["projectId"] == project) {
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
            if !Path::new(path).is_absolute() || !is_directory(Path::new(path))? {
                continue;
            }
            if query(registry, "resolve", json!({"canonicalRoot": path})).await?["projectId"]
                != project
            {
                continue;
            }
            if found.replace(path).is_some() {
                return Err(failed(
                    "receiver_folder_ambiguous",
                    format!(
                        "project {project} has several approved, bound folders on the receiver"
                    ),
                ));
            }
        }
    }
    let path = found.ok_or_else(|| {
        failed(
            "receiver_folder_missing",
            format!("project {project} has no approved, bound folder on the receiver"),
        )
    })?;
    Ok(Folder {
        project: project.to_owned(),
        path: path.to_owned(),
    })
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
        find(&Inventory { roots, resolves }, "agent-1")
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

    #[tokio::test]
    async fn zero_roots_refuse() {
        assert_eq!(
            result(vec![], "the-project").await.unwrap_err(),
            "receiver_folder_missing"
        );
    }

    #[tokio::test]
    async fn several_approved_bound_existing_folders_refuse() {
        let first = tempfile::tempdir().unwrap();
        let second = tempfile::tempdir().unwrap();
        assert_eq!(
            result(
                vec![root(first.path(), "bound"), root(second.path(), "bound")],
                "the-project"
            )
            .await
            .unwrap_err(),
            "receiver_folder_ambiguous"
        );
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
