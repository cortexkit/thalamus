//! The user bridge lets a session in an OpenCode server the user runs himself, rather than
//! one this module launched, reach Magic Context through this module. The operator enrolls
//! the session with a management call. The module's store keeps the enrollment; two files
//! under the module data directory tell the user's plugin where the bridge listens and which
//! sessions are enrolled. The module never starts or stops that OpenCode server.
//!
//! Off by default. It needs the Magic Context lane configuration (for the binding the plugin
//! receives) and the relay (for the route each enrolled session's calls travel on).
use crate::{
    bridge::Bridge,
    management::{OpenHarness, SessionScope},
    Error,
};
use cortexkit_store::{Migration, SqliteStore};
use rusqlite::OptionalExtension;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
};

/// The store namespace for enrollments. A module build that predates the user bridge
/// does not know this namespace and leaves it alone, so it can still open the store.
pub const NAMESPACE: &str = "harness_user_bridge";
pub const MIGRATION_VERSION: u32 = 1;
pub const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "CREATE TABLE harness_user_session (
        session TEXT PRIMARY KEY NOT NULL,
        harness TEXT NOT NULL,
        project_root TEXT NOT NULL,
        scope TEXT NOT NULL,
        enrolled_at_ms INTEGER NOT NULL);",
}];
/// The folder under the module data directory that holds the plugin-facing files.
pub const DIRECTORY: &str = "user-bridge";
pub const ENDPOINT_FILE: &str = "endpoint.json";
pub const ENROLLED_FILE: &str = "enrolled.json";
/// The longest session id an enrollment accepts, matching the bridge's own id limit.
const MAX_SESSION_BYTES: usize = 512;

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub enabled: bool,
}

/// One enrolled session as the store keeps it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Enrollment {
    pub session: String,
    pub harness: OpenHarness,
    pub project_root: String,
    pub scope: SessionScope,
    pub enrolled_at_ms: u64,
}

pub struct Enrollments(Arc<SqliteStore>);

type Row = (String, String, String, String, u64);
fn decode(row: Row) -> Result<Enrollment, Error> {
    let (session, harness, project_root, scope, enrolled_at_ms) = row;
    Ok(Enrollment {
        session,
        harness: serde_json::from_value(Value::String(harness))?,
        project_root,
        scope: serde_json::from_str(&scope)?,
        enrolled_at_ms,
    })
}
fn read_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Row> {
    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
}
const COLUMNS: &str = "session,harness,project_root,scope,enrolled_at_ms";

/// What an enroll call found in the store.
#[derive(Debug, PartialEq, Eq)]
pub enum Enrolled {
    New(Enrollment),
    /// The same session was already enrolled with identical parameters.
    Existing(Enrollment),
    /// The session is enrolled with different parameters; nothing changed.
    Conflict,
}

impl Enrollments {
    pub fn open(store: Arc<SqliteStore>) -> Result<Self, Error> {
        if store.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
            return Err("harness_user_bridge_schema_ahead".into());
        }
        Ok(Self(store))
    }

    pub fn get(&self, session: &str) -> Result<Option<Enrollment>, Error> {
        let row = self.0.with_conn(|conn| {
            conn.query_row(
                &format!("SELECT {COLUMNS} FROM harness_user_session WHERE session=?1"),
                [session],
                read_row,
            )
            .optional()
        })?;
        row.map(decode).transpose()
    }

    pub fn list(&self) -> Result<Vec<Enrollment>, Error> {
        let rows = self.0.with_conn(|conn| {
            let mut statement = conn.prepare(&format!(
                "SELECT {COLUMNS} FROM harness_user_session ORDER BY session"
            ))?;
            let rows = statement.query_map([], read_row)?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })?;
        rows.into_iter().map(decode).collect()
    }

    /// Inserts the enrollment unless the session is already enrolled. The check and the
    /// insert share one write transaction, so two concurrent enrolls cannot both win.
    pub fn enroll(&self, enrollment: Enrollment) -> Result<Enrolled, Error> {
        let harness = serde_json::to_value(enrollment.harness)?;
        let harness = harness.as_str().ok_or("harness name")?.to_owned();
        let scope = serde_json::to_string(&enrollment.scope)?;
        let existing = self.0.with_conn_fenced(|tx| {
            let existing = tx
                .query_row(
                    &format!("SELECT {COLUMNS} FROM harness_user_session WHERE session=?1"),
                    [&enrollment.session],
                    read_row,
                )
                .optional()?;
            if existing.is_none() {
                tx.execute(
                    "INSERT INTO harness_user_session(session,harness,project_root,scope,enrolled_at_ms) VALUES (?1,?2,?3,?4,?5)",
                    rusqlite::params![enrollment.session, harness, enrollment.project_root, scope, enrollment.enrolled_at_ms],
                )?;
            }
            Ok(existing)
        })?;
        let Some(row) = existing else {
            return Ok(Enrolled::New(enrollment));
        };
        // Compare the stored text, not decoded values, so "identical" means the same bytes
        // this build would have written for the request.
        if row.1 == harness && row.2 == enrollment.project_root && row.3 == scope {
            return Ok(Enrolled::Existing(decode(row)?));
        }
        Ok(Enrolled::Conflict)
    }

    /// Returns whether the session was enrolled.
    pub fn unenroll(&self, session: &str) -> Result<bool, Error> {
        Ok(self.0.with_conn_fenced(|tx| {
            tx.execute(
                "DELETE FROM harness_user_session WHERE session=?1",
                [session],
            )
        })? > 0)
    }
}

/// The plugin-facing files. The folder is owner-only (0700) and every file is owner-only
/// (0600), written to a temporary file and renamed into place so a reader never sees a
/// partial file.
pub struct Files {
    dir: PathBuf,
}
impl Files {
    pub fn create(module_data: &Path) -> Result<Self, Error> {
        let dir = module_data.join(DIRECTORY);
        crate::claude_workers::private_dir(&dir)?;
        Ok(Self { dir })
    }
    pub fn dir(&self) -> &Path {
        &self.dir
    }
    pub fn write_endpoint(&self, url: &str, secret: &str, instance: &str) -> Result<(), Error> {
        write_atomic(
            &self.dir,
            ENDPOINT_FILE,
            &json!({"version":1,"url":url,"secret":secret,"module_instance":instance}),
        )
    }
    pub fn remove_endpoint(&self) {
        let _ = fs::remove_file(self.dir.join(ENDPOINT_FILE));
    }
    pub fn write_enrolled(&self, enrollments: &[Enrollment]) -> Result<(), Error> {
        let sessions: BTreeMap<&str, Value> = enrollments
            .iter()
            .map(|e| {
                (
                    e.session.as_str(),
                    json!({"project_root":e.project_root,"enrolled_at_ms":e.enrolled_at_ms}),
                )
            })
            .collect();
        write_atomic(
            &self.dir,
            ENROLLED_FILE,
            &json!({"version":1,"sessions":sessions}),
        )
    }
}

pub(crate) fn write_atomic(dir: &Path, name: &str, value: &Value) -> Result<(), Error> {
    use std::os::unix::fs::OpenOptionsExt;
    let path = dir.join(name);
    let tmp = dir.join(format!(".{name}-{}.tmp", uuid::Uuid::new_v4().simple()));
    let result = (|| -> Result<(), Error> {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp)?;
        let mut bytes = serde_json::to_vec(value)?;
        bytes.push(b'\n');
        file.write_all(&bytes)?;
        file.sync_all()?;
        fs::rename(&tmp, &path)?;
        fs::File::open(dir)?.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnrollParams {
    pub harness: OpenHarness,
    pub session: String,
    pub project_root: String,
    pub scope: SessionScope,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnenrollParams {
    pub session: String,
}
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListParams {}

/// The three user-session management operations.
#[derive(Debug)]
pub enum Op {
    Enroll(EnrollParams),
    Unenroll(UnenrollParams),
    List,
}

/// Only the daemon-stamped local operator and prefrontal-core may change or read
/// enrollments: an enrollment grants a user-run session Magic Context routes under a scope.
pub fn permitted(principal: Option<&subc_protocol::Principal>) -> bool {
    match principal {
        Some(subc_protocol::Principal::Direct) => true,
        Some(subc_protocol::Principal::Reserved { module_id }) => module_id == "prefrontal-core",
        _ => false,
    }
}

fn refusal(error: &str) -> Value {
    json!({"ok":false,"error":error})
}

/// The started user bridge as the management side sees it.
pub struct UserBridge {
    enrollments: Arc<Enrollments>,
    files: Files,
}

impl UserBridge {
    /// Opens the enrollment store, gives the bridge listener its admission secret, and
    /// writes both plugin-facing files. A fresh secret is made on every start.
    pub fn start(
        magic_context: &crate::opencode::MagicContextConfig,
        module_data: &Path,
        store: Arc<SqliteStore>,
        bridge: &Bridge,
        relay: Option<Arc<crate::mc_relay::Relay>>,
    ) -> Result<Self, Error> {
        let launch = magic_context
            .launch()?
            .ok_or("user_bridge_requires_mc_lane")?;
        let enrollments = Arc::new(Enrollments::open(store)?);
        let files = Files::create(module_data)?;
        files.write_enrolled(&enrollments.list()?)?;
        let secret = bridge.enable_user(enrollments.clone(), launch, relay)?;
        files.write_endpoint(
            &bridge.url,
            &secret,
            &uuid::Uuid::new_v4().hyphenated().to_string(),
        )?;
        Ok(Self { enrollments, files })
    }

    /// Removes the endpoint file so the plugin stops trying a listener that is gone.
    pub fn shutdown(&self) {
        self.files.remove_endpoint();
    }

    pub fn dispatch(
        &self,
        bridge: &Bridge,
        principal: Option<&subc_protocol::Principal>,
        op: Op,
    ) -> Value {
        if !permitted(principal) {
            return refusal("caller_not_permitted");
        }
        let result = match op {
            Op::Enroll(params) => self.enroll(params),
            Op::Unenroll(params) => self.unenroll(bridge, &params.session),
            Op::List => self
                .enrollments
                .list()
                .map(|sessions| json!({"ok":true,"sessions":sessions})),
        };
        result.unwrap_or_else(|_| {
            tracing::error!(target: "user_bridge", reason = "enrollment_store_failed", "user bridge enrollment store failed");
            refusal("enrollment_store_unavailable")
        })
    }

    fn enroll(&self, params: EnrollParams) -> Result<Value, Error> {
        if params.harness != OpenHarness::Opencode {
            return Ok(refusal("harness_unsupported"));
        }
        if params.session.trim().is_empty()
            || params.session.len() > MAX_SESSION_BYTES
            || params.session.chars().any(char::is_control)
        {
            return Ok(refusal("session_invalid"));
        }
        if !Path::new(&params.project_root).is_absolute() {
            return Ok(refusal("project_root_relative"));
        }
        let enrollment = Enrollment {
            session: params.session,
            harness: params.harness,
            project_root: params.project_root,
            scope: params.scope,
            enrolled_at_ms: crate::now().0,
        };
        let enrollment = match self.enrollments.enroll(enrollment)? {
            Enrolled::New(enrollment) | Enrolled::Existing(enrollment) => enrollment,
            Enrolled::Conflict => return Ok(refusal("enrollment_conflict")),
        };
        // The store is the truth; the file mirrors it. A failed mirror write is reported,
        // and repeating the identical enroll rewrites the file.
        if self.mirror().is_err() {
            return Ok(refusal("enrolled_file_write_failed"));
        }
        Ok(json!({"ok":true,"enrollment":enrollment}))
    }

    fn unenroll(&self, bridge: &Bridge, session: &str) -> Result<Value, Error> {
        let removed = self.enrollments.unenroll(session)?;
        // Revoke after the store delete: an admission that read the enrollment before the
        // delete holds the same token lock, so its token is either revoked here or never
        // issued.
        bridge.revoke_user(session);
        if self.mirror().is_err() {
            return Ok(refusal("enrolled_file_write_failed"));
        }
        Ok(json!({"ok":true,"removed":removed}))
    }

    fn mirror(&self) -> Result<(), Error> {
        self.files.write_enrolled(&self.enrollments.list()?)
    }
}

#[cfg(test)]
mod tests;
