use crate::{agent_data_files::NativeFiles, management::SharedLedger};
use cortexkit_role_agent_data::{self as role, errors::*, request::Request};
use serde::Deserialize;
use serde_json::Value;
use subc_protocol::Principal;
use thalamus_harness::agent_data::{Door, HostReader, UnwiredDoor};
pub(crate) mod container;
pub(crate) mod locks;
pub(crate) mod opencode;

pub(crate) struct Participant {
    opencode: Option<std::sync::Arc<opencode::Participant>>,
    backup: Option<crate::head_backup::Backup>,
}
impl Participant {
    #[cfg(test)]
    pub(crate) fn open(
        store: std::sync::Arc<cortexkit_store::SqliteStore>,
        rows: Option<crate::opencode_rows::Config>,
    ) -> crate::opencode_rows::Result<Option<Self>> {
        Self::open_configured(store, rows, None)
    }
    pub(crate) fn open_configured(
        store: std::sync::Arc<cortexkit_store::SqliteStore>,
        rows: Option<crate::opencode_rows::Config>,
        config: Option<crate::head_backup::Config>,
    ) -> crate::opencode_rows::Result<Option<Self>> {
        let opencode = opencode::Participant::open(store.clone(), rows)?.map(std::sync::Arc::new);
        let backup = config
            .filter(|c| c.enabled)
            .map(|c| crate::head_backup::Backup::open(store, c, opencode.clone()))
            .transpose()?;
        if opencode.is_none() && backup.is_none() {
            return Ok(None);
        }
        Ok(Some(Self { opencode, backup }))
    }
    pub(crate) fn activation_status(&self, request: &Request) -> Option<ErrorBody> {
        self.opencode
            .as_ref()
            .and_then(|p| p.activation_status(request))
    }
    pub(crate) fn set_head_source(
        &self,
        source: std::sync::Arc<dyn crate::head_backup::HeadSource>,
    ) {
        if let Some(backup) = &self.backup {
            backup.set_source(source);
        }
    }
    pub(crate) fn spawn_backup(
        self: &std::sync::Arc<Self>,
        door: std::sync::Arc<dyn Door + Send + Sync>,
    ) -> crate::opencode_rows::Result<Option<crate::head_backup::worker::Worker>> {
        if self.backup.is_none() {
            return Ok(None);
        }
        let participant = self.clone();
        crate::head_backup::worker::Worker::spawn(
            std::time::Duration::from_secs(crate::head_backup::CHECK_SECONDS),
            move || {
                participant
                    .backup
                    .as_ref()
                    .expect("enabled backup")
                    .tick(door.as_ref(), crate::now().0 / 1000)
            },
        )
        .map(Some)
    }
    fn dispatch(
        &self,
        ledger: &mut thalamus_harness::Ledger,
        request: &Request,
        door: &dyn Door,
        host: &dyn HostReader,
    ) -> Result<Value, ErrorBody> {
        let run = |ledger: &mut thalamus_harness::Ledger, door: &dyn Door| match &self.opencode {
            Some(p) => p.dispatch(ledger, request, door),
            None => ledger.agent_data(request, host, door),
        };
        match &self.backup {
            Some(backup) => backup.dispatch_locked(ledger, request, door, run),
            None => run(ledger, door),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    method: String,
    params: Value,
}

pub fn dispatch(
    ledger: Option<&SharedLedger>,
    principal: Option<&Principal>,
    bytes: &[u8],
) -> Result<Value, ErrorBody> {
    dispatch_with_door(ledger, principal, bytes, &UnwiredDoor)
}

pub fn dispatch_with_door(
    ledger: Option<&SharedLedger>,
    principal: Option<&Principal>,
    bytes: &[u8],
    door: &dyn Door,
) -> Result<Value, ErrorBody> {
    dispatch_with_participant(ledger, principal, bytes, door, None)
}

pub(crate) fn dispatch_with_participant(
    ledger: Option<&SharedLedger>,
    principal: Option<&Principal>,
    bytes: &[u8],
    door: &dyn Door,
    participant: Option<&Participant>,
) -> Result<Value, ErrorBody> {
    dispatch_with_host(
        ledger,
        principal,
        bytes,
        door,
        participant,
        &NativeFiles::from_home(),
    )
}

pub(crate) fn dispatch_with_host(
    ledger: Option<&SharedLedger>,
    principal: Option<&Principal>,
    bytes: &[u8],
    door: &dyn Door,
    participant: Option<&Participant>,
    host: &dyn HostReader,
) -> Result<Value, ErrorBody> {
    if !admitted(principal) {
        return Err(ErrorBody::new(
            RefusalCode::CallerForbidden,
            "only entorhinal may move agent data",
        ));
    }
    if bytes.len() > 3 * 1024 * 1024 {
        return Err(ErrorBody::new(
            RefusalCode::InvalidRequest,
            "agent-data request exceeds working frame",
        ));
    }
    let envelope: Envelope = serde_json::from_slice(bytes)
        .map_err(|e| ErrorBody::new(RefusalCode::InvalidRequest, e.to_string()))?;
    let request = Request::decode(&envelope.method, &envelope.params)?;
    let ledger =
        ledger.ok_or_else(|| ErrorBody::new(RefusalCode::Unavailable, "ledger unavailable"))?;
    if let Some(error) = participant.and_then(|p| p.activation_status(&request)) {
        return Err(error);
    }
    with_agent_data_handle(ledger, |ledger| {
        locks::request(ledger, &request, |ledger| match participant {
            Some(participant) => participant.dispatch(ledger, &request, door, host),
            None => ledger.agent_data(&request, host, door),
        })
    })
}
fn with_agent_data_handle<T>(
    shared: &SharedLedger,
    run: impl FnOnce(&mut thalamus_harness::Ledger) -> Result<T, ErrorBody>,
) -> Result<T, ErrorBody> {
    let mut handle = shared
        .lock()
        .map_err(|_| ErrorBody::new(RefusalCode::Unavailable, "ledger mutex poisoned"))?
        .agent_data_handle();
    run(&mut handle)
}
pub fn admitted(principal: Option<&Principal>) -> bool {
    matches!(principal, Some(Principal::Reserved { module_id }) if role::caller_admitted(&format!("reserved:{module_id}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn participant_io_does_not_hold_the_delivery_ledger_mutex() {
        // A file store in a temporary directory, not `:memory:`: the store takes its lease
        // beside the database, and for `:memory:` that is the working directory, which
        // under `cargo test` is this crate's source folder.
        let dir = tempfile::tempdir().unwrap();
        let store = std::sync::Arc::new(
            cortexkit_store::open_sqlite(&cortexkit_store_types::StorageDescriptor {
                module_id: "test".into(),
                storage_namespace: "test".into(),
                isolation: cortexkit_store_types::Isolation::Module,
                backend: cortexkit_store_types::StorageBackend::Sqlite {
                    path: dir.path().join("store.db").to_string_lossy().into_owned(),
                },
            })
            .unwrap(),
        );
        let shared = std::sync::Arc::new(std::sync::Mutex::new(
            thalamus_harness::Ledger::open(store, thalamus_harness::ledger::HoldLimit(60_000))
                .unwrap(),
        ));
        with_agent_data_handle(&shared, |_| {
            assert!(
                shared.try_lock().is_ok(),
                "participant I/O held the delivery ledger mutex"
            );
            Ok(())
        })
        .unwrap();
    }
    #[test]
    fn admission_precedes_decoding_and_storage() {
        for principal in [
            None,
            Some(Principal::Reserved {
                module_id: "broca".into(),
            }),
        ] {
            assert_eq!(
                dispatch(None, principal.as_ref(), b"not JSON")
                    .unwrap_err()
                    .code,
                RefusalCode::CallerForbidden
            );
        }
        let caller = Principal::Reserved {
            module_id: "entorhinal".into(),
        };
        assert_eq!(
            dispatch(None, Some(&caller), b"not JSON").unwrap_err().code,
            RefusalCode::InvalidRequest
        );
        assert_eq!(
            dispatch(
                None,
                Some(&caller),
                br#"{"method":"agent_data.status","params":{"refs":[],"cutId":"bad"}}"#
            )
            .unwrap_err()
            .code,
            RefusalCode::InvalidRequest
        );
    }
}
