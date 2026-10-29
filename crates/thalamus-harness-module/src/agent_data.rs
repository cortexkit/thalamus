use crate::{agent_data_files::NativeFiles, management::SharedLedger};
use cortexkit_role_agent_data::{self as role, errors::*, request::Request};
use serde::Deserialize;
use serde_json::Value;
use subc_protocol::Principal;
use thalamus_harness::agent_data::{Door, HostReader, UnwiredDoor};
pub(crate) mod container;
pub(crate) mod locks;
pub(crate) mod opencode;
pub(crate) mod resolve;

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
    #[cfg(test)]
    pub(crate) fn open_configured(
        store: std::sync::Arc<cortexkit_store::SqliteStore>,
        rows: Option<crate::opencode_rows::Config>,
        config: Option<crate::head_backup::Config>,
    ) -> crate::opencode_rows::Result<Option<Self>> {
        Self::open_configured_with(store, rows, config, false)
    }
    /// `defer` opens without waiting for the scan cache's one-time move; the
    /// caller starts it with [`Self::start_scan_move`] once the module serves.
    pub(crate) fn open_configured_with(
        store: std::sync::Arc<cortexkit_store::SqliteStore>,
        rows: Option<crate::opencode_rows::Config>,
        config: Option<crate::head_backup::Config>,
        defer: bool,
    ) -> crate::opencode_rows::Result<Option<Self>> {
        let opencode =
            opencode::Participant::open_with(store.clone(), rows, defer)?.map(std::sync::Arc::new);
        let backup = config
            .filter(|c| c.enabled)
            .map(|c| crate::head_backup::Backup::open(store, c, opencode.clone()))
            .transpose()?;
        if opencode.is_none() && backup.is_none() {
            return Ok(None);
        }
        Ok(Some(Self { opencode, backup }))
    }
    /// Finish the scan cache's one-time move in the background, if opening
    /// deferred it. Head backup and agent-data operations wait for it.
    pub(crate) fn start_scan_move(
        &self,
        report: impl Fn(Option<String>) + Send + 'static,
    ) -> crate::opencode_rows::Result<Option<std::thread::JoinHandle<()>>> {
        match &self.opencode {
            Some(p) => p.engine.start_scan_move(report),
            None => Ok(None),
        }
    }
    #[cfg(test)]
    pub(crate) fn scan_phase(&self) -> Option<crate::opencode_rows::scan_file::Phase> {
        self.opencode.as_ref().map(|p| p.engine.scan_phase())
    }
    #[cfg(test)]
    pub(crate) fn backup(&self) -> Option<&crate::head_backup::Backup> {
        self.backup.as_ref()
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
        // Until the scan cache's one-time move finishes, nothing that could read
        // or write the scan tables runs; a status read touches neither.
        if request.op() != cortexkit_role_agent_data::Op::Status {
            if let Some(Err(error)) = self.opencode.as_ref().map(|p| p.engine.require_scan()) {
                return Err(thalamus_harness::agent_data::constrain_refusal(
                    request.op(),
                    ErrorBody::new(RefusalCode::Busy, error.to_string()),
                ));
            }
        }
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
    dispatch_with_lookup(ledger, principal, bytes, door, participant, host, None)
}

pub(crate) fn dispatch_with_lookup(
    ledger: Option<&SharedLedger>,
    principal: Option<&Principal>,
    bytes: &[u8],
    door: &dyn Door,
    participant: Option<&Participant>,
    host: &dyn HostReader,
    lookup: Option<&dyn crate::app_reader::resolve::Entorhinal>,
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
        let (references, request) =
            resolve::References::resolve(ledger, participant, &request, lookup)
                .map_err(|e| thalamus_harness::agent_data::constrain_refusal(request.op(), e))?;
        let result = locks::request(ledger, &request, |ledger| match participant {
            Some(participant) => participant.dispatch(ledger, &request, door, host),
            None => ledger.agent_data(&request, host, door),
        });
        match result {
            Ok(mut value) => {
                references.echo(&mut value);
                Ok(value)
            }
            Err(mut error) => {
                if let Some(detail) = &mut error.detail {
                    references.echo(detail);
                }
                Err(error)
            }
        }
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
            crate::removals::open(&cortexkit_store_types::StorageDescriptor {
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
