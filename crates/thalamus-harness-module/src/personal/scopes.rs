//! This owner keeps one generation sequence per control connection, across all app routes.
use super::SCOPE_CAPABILITY;
use crate::{runner::Refusal, wire::registration::Claims, MODULE_ID};
use cortexkit_store::SqliteStore;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};
use subc_protocol::{Frame, FrameType, ModuleHelloAckBody, Principal};

const CONTROL_BUDGET: Duration = Duration::from_secs(3);

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Scope {
    #[serde(rename = "ref")]
    pub(super) session: String,
    #[serde(rename = "scope_epoch")]
    pub(super) epoch: u64,
    pub(super) workdir: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) project_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) parent: Option<Parent>,
    pub(super) magic_context: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub(super) housekeeping: bool,
}

fn is_false(value: &bool) -> bool {
    !value
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Parent {
    #[serde(rename = "ref")]
    pub(super) session: String,
    #[serde(rename = "scope_epoch")]
    pub(super) epoch: u64,
}

impl Scope {
    pub(super) fn catalog(epoch: u64, workdir: String, project_id: Option<String>) -> Self {
        Self {
            session: format!("own-catalog-{}", uuid::Uuid::new_v4().simple()),
            epoch,
            workdir,
            project_id,
            parent: None,
            magic_context: false,
            housekeeping: false,
        }
    }

    pub(super) fn housekeeping(harness: &str, epoch: u64) -> Self {
        Self {
            session: format!("own-housekeeping-{harness}"),
            epoch,
            workdir: String::new(),
            project_id: None,
            parent: None,
            magic_context: false,
            housekeeping: true,
        }
    }

    fn record(&self) -> Value {
        // Write the attribute here until the published subc_protocol::scope::ScopeAttributes exposes it.
        let mut record = json!({
            "ref": self.session,
            "scope_epoch": self.epoch,
            "kind": if self.parent.is_some() { "worker" } else { "head" },
            "workdir": self.workdir,
            "attributes": {"personal": true},
        });
        if self.housekeeping {
            record["kind"] = json!("ephemeral");
            record
                .as_object_mut()
                .expect("scope record")
                .remove("workdir");
        }
        if let Some(project_id) = &self.project_id {
            record["project_id"] = json!(project_id);
        }
        if let Some(parent) = &self.parent {
            record["parent"] =
                json!({"owner": principal(), "ref": parent.session, "scope_epoch": parent.epoch});
        }
        if !self.housekeeping {
            // Both send to the chat: Agent Foundational Toolkit that a command has ended, Magic Context its
            // summaries and notes.
            let carriers = [Some("aft"), self.magic_context.then_some("magic-context")];
            let carrier = |id| json!({"principal": reserved(id), "targets": [MODULE_ID]});
            record["carriers"] = carriers.into_iter().flatten().map(carrier).collect();
        }
        record
    }

    fn end(&self) -> Value {
        json!({"ref": self.session, "scope_epoch": self.epoch})
    }

    pub(super) fn parent(&self) -> Parent {
        Parent {
            session: self.session.clone(),
            epoch: self.epoch,
        }
    }

    pub(super) fn route_scope(&self) -> crate::management::SessionScope {
        crate::management::SessionScope {
            owner: principal(),
            scope_ref: self.session.clone(),
            epoch: self.epoch,
            project_id: self.project_id.clone(),
        }
    }
}

fn principal() -> Principal {
    reserved(MODULE_ID)
}

fn reserved(module_id: &str) -> Principal {
    Principal::Reserved {
        module_id: module_id.into(),
    }
}

pub(crate) struct Connection {
    claims: Arc<Claims>,
    pub(crate) supported: bool,
}

impl Connection {
    pub(crate) fn new(claims: Arc<Claims>, ack: &ModuleHelloAckBody) -> Self {
        Self {
            claims,
            supported: ack
                .subc_capabilities
                .iter()
                .any(|name| name == SCOPE_CAPABILITY),
        }
    }

    pub(crate) fn receive(&self, frame: &Frame) -> bool {
        self.claims.receive(frame)
    }

    async fn call(&self, request: Value) -> Result<Value, Refusal> {
        let frame = match tokio::time::timeout(CONTROL_BUDGET, self.claims.call(&request)).await {
            Ok(Ok(reply)) if reply.header.ty == FrameType::Response && reply.header.epoch == 0 => {
                reply
            }
            answer => {
                let why = match answer {
                    Err(_) => "no answer in time".into(),
                    Ok(Err(_)) => "the connection ended".into(),
                    Ok(Ok(reply)) => String::from_utf8_lossy(&reply.body)
                        .chars()
                        .take(300)
                        .collect::<String>(),
                };
                tracing::warn!(target: "personal", op = request["op"].as_str().unwrap_or_default(), %why,
                    "the service refused a change of a person's scopes");
                return Err(unavailable());
            }
        };
        serde_json::from_slice(&frame.body).map_err(|_| unavailable())
    }
}

#[derive(Default)]
pub(super) struct Owner {
    current: Option<Arc<Connection>>,
    generation: u64,
    synced: bool,
    sync_version: u64,
}

impl Owner {
    pub(super) fn version(&self) -> u64 {
        self.sync_version
    }

    pub(super) fn holds(&self, version: u64) -> bool {
        self.synced && self.sync_version == version
    }

    pub(super) async fn ensure_current(
        &mut self,
        from_route: Arc<Connection>,
        db: &SqliteStore,
    ) -> Result<(), Refusal> {
        self.connected(self.current.clone().unwrap_or(from_route), db)
            .await
    }

    pub(super) fn needs_sync(&mut self) {
        self.synced = false;
    }

    pub(super) async fn retry_sync(&mut self, db: &SqliteStore) {
        if let Some(connection) = self.current.clone() {
            let _ = self.connected(connection, db).await;
        }
    }

    pub(super) async fn connected(
        &mut self,
        next: Arc<Connection>,
        db: &SqliteStore,
    ) -> Result<(), Refusal> {
        if self
            .current
            .as_ref()
            .is_none_or(|current| !Arc::ptr_eq(current, &next))
        {
            self.current = Some(next);
            self.generation = 0;
            self.synced = false;
        }
        if self.synced
            || !self
                .current
                .as_ref()
                .is_some_and(|connection| connection.supported)
        {
            return Ok(());
        }
        let scopes = db
            .with_read(|db| {
                let mut query = db.prepare(
                    "SELECT scope FROM personal_app_chat WHERE scope IS NOT NULL ORDER BY session",
                )?;
                let records = query.query_map([], |row| row.get::<_, String>(0))?;
                records.collect::<rusqlite::Result<Vec<_>>>()
            })
            .map_err(|_| unavailable())?;
        let records = scopes
            .iter()
            .map(|record| serde_json::from_str::<Scope>(record).map(|scope| scope.record()))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| unavailable())?;
        self.generation += 1;
        let reply = self
            .current
            .as_ref()
            .expect("the connection was installed")
            .call(json!({"op":"scope.sync", "generation": self.generation, "scopes":records}))
            .await?;
        accepted(&reply, self.generation, records.len())?;
        self.sync_version += 1;
        self.synced = true;
        Ok(())
    }

    pub(super) async fn apply(&mut self, upsert: &[Scope], end: &[Scope]) -> Result<(), Refusal> {
        self.apply_records(
            upsert.iter().map(Scope::record).collect(),
            end.iter().map(Scope::end).collect(),
        )
        .await
    }

    pub(super) async fn apply_records(
        &mut self,
        upsert: Vec<Value>,
        end: Vec<Value>,
    ) -> Result<(), Refusal> {
        if !self.synced {
            return Err(unavailable());
        }
        self.generation += 1;
        let count = upsert.len();
        let reply = self
            .current
            .as_ref()
            .expect("a synced connection exists")
            .call(json!({"op":"scope.apply", "generation": self.generation,
                "upsert": upsert, "end": end }))
            .await;
        let outcome = reply.and_then(|reply| accepted(&reply, self.generation, count));
        if outcome.is_err() {
            self.synced = false;
        }
        outcome
    }
}

fn accepted(reply: &Value, generation: u64, count: usize) -> Result<(), Refusal> {
    if reply["generation"].as_u64() == Some(generation)
        && reply["results"].as_array().is_some_and(|results| {
            results.len() == count
                && results.iter().all(|result| {
                    matches!(
                        result["outcome"].as_str(),
                        Some("created" | "replaced" | "updated" | "unchanged")
                    )
                })
        })
    {
        return Ok(());
    }
    tracing::warn!(target: "personal", generation, asked = count, answer = %refusals(reply),
        "the service didn't take a person's scopes");
    Err(unavailable())
}

/// Each result's outcome and code, without the scope names.
fn refusals(reply: &Value) -> Value {
    let brief = |result: &Value| json!({"outcome": result["outcome"], "code": result["code"], "message": result["message"]});
    let results = reply["results"].as_array();
    json!({"generation": reply["generation"], "code": reply["code"], "message": reply["message"],
        "results": results.map(|results| results.iter().map(brief).collect::<Vec<_>>())})
}

/// The refusal for whatever the person can only try again. The app shows no more than this
/// sentence, so the log says which step gave up.
#[track_caller]
pub(super) fn unavailable() -> Refusal {
    tracing::warn!(target: "personal", at = %std::panic::Location::caller(),
        "a person's chat can't be opened yet");
    Refusal::new(
        "personal_chat_unavailable",
        "CortexKit could not open this chat yet.",
        None,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::mpsc;

    fn connection() -> (Arc<Connection>, mpsc::Receiver<Frame>) {
        let (tx, rx) = mpsc::channel(4);
        let ack = serde_json::from_value(json!({
            "negotiated_ver":subc_protocol::PROTOCOL_VERSION,"subc_ops":["scope.sync","scope.apply"],
            "subc_capabilities":[SCOPE_CAPABILITY],
        })).unwrap();
        (
            Arc::new(Connection::new(Arc::new(Claims::new_at(tx, 1 << 60)), &ack)),
            rx,
        )
    }

    async fn sync(owner: &mut Owner, db: &SqliteStore) -> Value {
        let (conn, mut rx) = connection();
        let daemon = async {
            let frame = rx.recv().await.unwrap();
            let request: Value = serde_json::from_slice(&frame.body).unwrap();
            let results = request["scopes"].as_array().unwrap().iter()
                .map(|scope| json!({"ref":scope["ref"],"scope_epoch":scope["scope_epoch"],"outcome":"created"})).collect::<Vec<_>>();
            let reply = Frame::build(
                FrameType::Response,
                subc_protocol::Flags::new(false, subc_protocol::Priority::Interactive, false),
                0,
                0,
                frame.header.corr,
                json!({"generation":request["generation"],"results":results})
                    .to_string()
                    .into_bytes(),
            )
            .unwrap();
            assert!(conn.receive(&reply));
            request
        };
        let (outcome, request) = tokio::join!(owner.connected(conn.clone(), db), daemon);
        outcome.unwrap();
        request
    }

    #[tokio::test]
    async fn a_reconnected_control_sends_every_open_scope_and_never_resurrects_an_ended_one() {
        let root = tempfile::tempdir().unwrap();
        let (db, _, clock) = crate::personal::store::open(root.path()).unwrap();
        db.with_conn_fenced(|tx| {
            for (name, epoch) in [("own-open", 1), ("own-ending", 2)] {
                let scope = Scope { session: name.into(), epoch, workdir: "/work".into(), project_id: Some("project".into()), parent: None, magic_context: true, housekeeping: false };
                tx.execute("INSERT INTO personal_app_chat(session,harness,scope,last_used_ms,temporary) VALUES(?1,'pi',?2,0,0)", rusqlite::params![name,serde_json::to_string(&scope).unwrap()])?;
            }
            Ok(())
        }).unwrap();
        let mut owner = Owner::default();
        let first = sync(&mut owner, &db).await;
        assert_eq!(first["op"], "scope.sync");
        assert_eq!(first["scopes"].as_array().unwrap().len(), 2);
        db.with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE personal_app_chat SET scope=NULL WHERE session='own-ending'",
                [],
            )
        })
        .unwrap();
        let second = sync(&mut owner, &db).await;
        assert_eq!(second["generation"], 1);
        assert_eq!(
            second["scopes"],
            json!([{
                "ref":"own-open","scope_epoch":1,"kind":"head","workdir":"/work","project_id":"project",
                "attributes":{"personal":true},
                "carriers":[
                    {"principal":{"kind":"reserved","module_id":"aft"},"targets":["thalamus-harness"]},
                    {"principal":{"kind":"reserved","module_id":"magic-context"},"targets":["thalamus-harness"]}
                ]
            }])
        );
        // The service refuses a whole change for one member that it can't read.
        for mut record in second["scopes"].as_array().unwrap().clone() {
            // The published crate doesn't know this attribute yet.
            record.as_object_mut().unwrap().remove("attributes");
            serde_json::from_value::<subc_protocol::scope::ScopeRecord>(record).unwrap();
        }
        clock.close().unwrap();
    }
}
