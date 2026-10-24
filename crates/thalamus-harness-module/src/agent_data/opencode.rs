use super::container;
use crate::{
    agent_data_files::NativeFiles,
    opencode_rows::{Busy, Diverged, Engine, Prepared, Segment, Staged},
};
use cortexkit_role_agent_data::{self as role, errors::*, refs::*, request::Request, Op};
use cortexkit_store::{Migration, SqliteStore};
use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    fs::File,
    path::PathBuf,
    sync::{Arc, Mutex},
};
use thalamus_harness::{
    agent_data::{self as ledger_data, CutItem, Door, HostReader, HostView, SessionRecord},
    HarnessIdentity, Ledger, NativeSessionId, SessionId,
};

type Result<T> = std::result::Result<T, Failure>;
#[derive(Debug)]
pub(crate) struct Failure(ErrorBody);
impl From<ErrorBody> for Failure {
    fn from(e: ErrorBody) -> Self {
        Self(e)
    }
}
impl From<crate::Error> for Failure {
    fn from(e: crate::Error) -> Self {
        Self(classify(&e.to_string()))
    }
}
impl From<rusqlite::Error> for Failure {
    fn from(e: rusqlite::Error) -> Self {
        Self(unavailable(e.to_string()))
    }
}
impl From<cortexkit_store::StoreError> for Failure {
    fn from(e: cortexkit_store::StoreError) -> Self {
        Self(unavailable(e.to_string()))
    }
}
impl From<serde_json::Error> for Failure {
    fn from(e: serde_json::Error) -> Self {
        Self(unavailable(e.to_string()))
    }
}
impl From<std::io::Error> for Failure {
    fn from(e: std::io::Error) -> Self {
        Self(unavailable(e.to_string()))
    }
}
impl From<thalamus_harness::LedgerError> for Failure {
    fn from(e: thalamus_harness::LedgerError) -> Self {
        Self(unavailable(e.to_string()))
    }
}
fn unavailable(message: impl Into<String>) -> ErrorBody {
    ErrorBody::new(RefusalCode::Unavailable, message)
}
fn classify(message: &str) -> ErrorBody {
    if message == "opencode_read_busy" {
        return ErrorBody::new(RefusalCode::Busy, message);
    }
    if message == "local_advanced" || message == "stale_preparation" {
        return ErrorBody::new(RefusalCode::LocalAdvanced, message);
    }
    if message.starts_with("missing_project") {
        return ErrorBody::with_typed_detail(
            Detail::ExternalNotPresent(ExternalNotPresentDetail::new(message)),
            message,
        );
    }
    unavailable(message)
}
fn busy(reference: &Ref, reason: &str) -> ErrorBody {
    ErrorBody::with_typed_detail(
        Detail::Busy(BusyDetail::new(vec![BusyRef::new(
            &reference.ref_kind,
            &reference.r#ref,
            reason,
        )
        .with_reason_code(role::busy::reason_codes::TURN_IN_FLIGHT)])),
        reason,
    )
}
fn unknown(reference: &Ref) -> ErrorBody {
    ErrorBody::with_typed_detail(
        Detail::UnknownRef(UnknownRefDetail::new(&reference.ref_kind, &reference.r#ref)),
        "session is not in the configured OpenCode database",
    )
}
fn is_oc(reference: &Ref) -> bool {
    reference.ref_kind == "opencode-session"
}

#[derive(Serialize, Deserialize)]
struct Bundle {
    stream: Segment,
    prepared: Option<Prepared>,
    staged: Option<PathBuf>,
    ledger: Vec<u8>,
    #[serde(default)]
    aborted: bool,
    #[serde(default)]
    repaired: bool,
}

pub(crate) struct StreamRepair {
    pub(crate) stream: Option<Segment>,
    /// The returned stream was checked byte for byte against Engram's copy.
    /// After a `Coverage::Wait` repair Engram's cloud also holds it; after a
    /// `Coverage::Later` repair it may not yet.
    pub(crate) verified: bool,
}

/// Whether a repair waits for Engram's cloud to hold the repaired stream.
#[derive(Clone, Copy)]
pub(crate) enum Coverage {
    /// Moves: wait for `session.cover`, because a move must not complete
    /// before the cloud holds every byte.
    Wait,
    /// Background backup: return once Engram holds the bytes on this machine.
    /// A later pass reads `session.offsets` to see when the cloud has them.
    Later,
}

pub(crate) struct Participant {
    pub(crate) engine: Engine,
    pub(crate) continuous: std::sync::atomic::AtomicBool,
    activating: Mutex<Option<CutId>>,
    #[cfg(test)]
    activation_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

struct ActivationProgress<'a>(&'a Participant);
impl Drop for ActivationProgress<'_> {
    fn drop(&mut self) {
        self.0
            .activating
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
    }
}

impl Participant {
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn open(
        store: Arc<SqliteStore>,
        config: Option<crate::opencode_rows::Config>,
    ) -> crate::opencode_rows::Result<Option<Self>> {
        Self::open_with(store, config, false)
    }

    /// `defer` leaves the scan cache's one-time move to
    /// [`Engine::start_scan_move`], so opening does not wait for it.
    pub(crate) fn open_with(
        store: Arc<SqliteStore>,
        config: Option<crate::opencode_rows::Config>,
        defer: bool,
    ) -> crate::opencode_rows::Result<Option<Self>> {
        let engine = if defer {
            Engine::open_deferred(store.clone(), config)?
        } else {
            Engine::open(store.clone(), config)?
        };
        let Some(engine) = engine else {
            return Ok(None);
        };
        if store.migrate("harness_opencode_agent_data", &[Migration {version:1,statements:"
            CREATE TABLE oc_agent_bundle(cut TEXT NOT NULL,ref TEXT NOT NULL,bundle TEXT NOT NULL,PRIMARY KEY(cut,ref));
            CREATE TABLE oc_agent_stream(ref TEXT PRIMARY KEY,segment TEXT NOT NULL);
            CREATE TABLE oc_agent_reply(cut TEXT NOT NULL,op TEXT NOT NULL,reply TEXT NOT NULL,PRIMARY KEY(cut,op));
        "}])?.store_ahead() { return Err("opencode agent-data schema ahead".into()); }
        Ok(Some(Self {
            engine,
            continuous: std::sync::atomic::AtomicBool::new(false),
            activating: Mutex::new(None),
            #[cfg(test)]
            activation_hook: Mutex::new(None),
        }))
    }

    /// Refuse a second receiver activation before it queues on a reference lock.
    /// Status naming the cut being activated returns Unavailable until the
    /// installation finishes, instead of reporting its older durable step.
    pub(crate) fn activation_status(&self, request: &Request) -> Option<ErrorBody> {
        if !matches!(request.op(), Op::Status | Op::Activate) {
            return None;
        }
        match self.activating.lock() {
            Ok(active) if request.op() == Op::Activate && active.is_some() => {
                Some(ErrorBody::new(RefusalCode::Busy, "receiver_busy: activation in progress"))
            }
            Ok(active) if request.op() == Op::Status && active.as_ref().is_some_and(|cut| Some(cut) == request.cut_id()) => {
                Some(unavailable("activation in progress: don't start OpenCode on this database until it finishes"))
            }
            Ok(_) => None,
            Err(_) => Some(unavailable("activation progress mutex poisoned")),
        }
    }

    pub(crate) fn dispatch(
        &self,
        ledger: &mut Ledger,
        request: &Request,
        door: &dyn Door,
    ) -> std::result::Result<Value, ErrorBody> {
        self.execute(ledger, request, door)
            .map_err(|e| ledger_data::constrain_refusal(request.op(), e.0))
    }

    fn bundle(&self, cut: &CutId, reference: &Ref) -> Result<Option<Bundle>> {
        let data: Option<String> = self.engine.store.with_conn(|c| {
            c.query_row(
                "SELECT bundle FROM oc_agent_bundle WHERE cut=?1 AND ref=?2",
                params![cut.as_str(), reference.r#ref],
                |r| r.get(0),
            )
            .optional()
        })?;
        Ok(data.map(|s| serde_json::from_str(&s)).transpose()?)
    }
    fn save(&self, cut: &CutId, reference: &Ref, bundle: &Bundle) -> Result<()> {
        let data = serde_json::to_string(bundle)?;
        self.engine.store.with_conn(|c| {
            c.execute(
                "INSERT OR REPLACE INTO oc_agent_bundle VALUES (?1,?2,?3)",
                params![cut.as_str(), reference.r#ref, data],
            )?;
            Ok(())
        })?;
        Ok(())
    }
    pub(crate) fn baseline(&self, reference: &Ref) -> Result<Option<Segment>> {
        let data: Option<String> = self.engine.store.with_conn(|c| {
            c.query_row(
                "SELECT segment FROM oc_agent_stream WHERE ref=?1",
                [&reference.r#ref],
                |r| r.get(0),
            )
            .optional()
        })?;
        Ok(data.map(|s| serde_json::from_str(&s)).transpose()?)
    }
    pub(crate) fn confirm_stream(&self, reference: &Ref, segment: &Segment) -> Result<()> {
        self.engine.store.with_conn(|c| {
            c.execute(
                "INSERT OR REPLACE INTO oc_agent_stream VALUES (?1,?2)",
                params![
                    reference.r#ref,
                    serde_json::to_string(segment).map_err(|_| rusqlite::Error::InvalidQuery)?
                ],
            )?;
            Ok(())
        })?;
        Ok(())
    }
    pub(crate) fn repair_abandoned(
        &self,
        reference: &Ref,
        door: &dyn Door,
        coverage: Coverage,
    ) -> Result<StreamRepair> {
        let mut stream = self.baseline(reference)?;
        let mut verified = false;
        loop {
            let abandoned: Option<(String,String)> = self.engine.store.with_conn(|c| {
                c.query_row("SELECT cut,bundle FROM oc_agent_bundle WHERE ref=?1 AND json_extract(bundle,'$.aborted')=1 AND COALESCE(json_extract(bundle,'$.repaired'),0)=0 ORDER BY json_extract(bundle,'$.stream.length') DESC LIMIT 1",[&reference.r#ref],|r|Ok((r.get(0)?,r.get(1)?))).optional()
            })?;
            let Some((cut, data)) = abandoned else {
                return Ok(StreamRepair { stream, verified });
            };
            let mut bundle: Bundle = serde_json::from_str(&data)?;
            // A lost admission reply may leave only part of this frame stored
            // in Engram. Finish its exact bytes before another frame, without
            // advancing the aborted native-row cursor.
            if stream
                .as_ref()
                .is_none_or(|s| s.length < bundle.stream.length)
            {
                let source = self.source(reference, &bundle.stream)?;
                match coverage {
                    Coverage::Wait => {
                        door.admit_source(&reference.r#ref, ledger_data::STREAM, &source)?
                    }
                    Coverage::Later => {
                        door.append_source(&reference.r#ref, ledger_data::STREAM, &source)?
                    }
                }
                stream = Some(bundle.stream.clone());
                verified = false;
            }
            let baseline = stream
                .as_ref()
                .ok_or_else(|| Failure(unavailable("abandoned stream baseline missing")))?;
            if !verified {
                let source = self.source(reference, baseline)?;
                match coverage {
                    Coverage::Wait => {
                        door.cover_source(&reference.r#ref, ledger_data::STREAM, &source)?
                    }
                    Coverage::Later => {
                        door.verify_source(&reference.r#ref, ledger_data::STREAM, &source)?
                    }
                }
                verified = true;
            }
            bundle.repaired = true;
            let data = serde_json::to_string(&bundle)?;
            let baseline = serde_json::to_string(baseline)?;
            self.engine.store.with_conn(|c| {
                let tx = c.unchecked_transaction()?;
                tx.execute(
                    "UPDATE oc_agent_bundle SET bundle=?3 WHERE cut=?1 AND ref=?2",
                    params![cut, reference.r#ref, data],
                )?;
                tx.execute(
                    "INSERT OR REPLACE INTO oc_agent_stream VALUES (?1,?2)",
                    params![reference.r#ref, baseline],
                )?;
                tx.commit()
            })?;
        }
    }

    fn source(&self, reference: &Ref, segment: &Segment) -> Result<crate::spool_digest::Source> {
        let _ = reference;
        Ok(self.engine.digests.source(segment)?)
    }

    fn register(&self, ledger: &mut Ledger, reference: &Ref) -> Result<()> {
        let root = self.engine.lookup(&reference.r#ref).map_err(|e| {
            if e.to_string() == "unknown_ref" {
                Failure(unknown(reference))
            } else {
                Failure::from(e)
            }
        })?;
        if !ledger
            .agent_session_records()?
            .iter()
            .any(|r| r.reference().as_ref() == Some(reference))
        {
            ledger.register_agent_session(
                &SessionId(reference.r#ref.clone()),
                &SessionRecord {
                    harness: HarnessIdentity::Opencode,
                    native_id: NativeSessionId(root.id),
                    project_root: root.directory,
                    lane: "opencode".into(),
                },
                None,
            )?;
        }
        Ok(())
    }
    fn native_idle(&self, reference: &Ref, first_import: bool) -> Result<()> {
        if first_import {
            match self.engine.lookup(&reference.r#ref) {
                Ok(_) => {}
                Err(e) if e.to_string() == "unknown_ref" => return Ok(()),
                Err(e) => return Err(e.into()),
            }
        }
        let result =
            tokio::runtime::Handle::current().block_on(self.engine.busy(&reference.r#ref))?;
        if result.state == Busy::Unknown && first_import && self.engine.receiver_readable().is_ok()
        {
            return Ok(());
        }
        if result.state != Busy::Idle {
            return Err(busy(reference, "OpenCode status is busy or unknown").into());
        }
        Ok(())
    }
    fn divergence(&self, staged: &Staged) -> Result<Diverged> {
        self.engine.diverged(&staged.cut).map_err(|e| {
            if e.to_string() == "incompatible_version" {
                Failure(ErrorBody::with_typed_detail(
                    Detail::IncompatibleVersion(IncompatibleVersionDetail::new(
                        &staged.cut.format,
                        self.engine
                            .format()
                            .unwrap_or_else(|_| "unavailable receiver schema".into()),
                    )),
                    "OpenCode column schemas must match exactly",
                ))
            } else {
                Failure::from(e)
            }
        })
    }
    fn receive(&self, cut: &CutId, reference: &Ref, door: &dyn Door) -> Result<Bundle> {
        if let Some(bundle) = self.bundle(cut, reference)? {
            if bundle.staged.as_ref().is_some_and(|p| p.exists()) {
                return Ok(bundle);
            }
        }
        let path = self.engine.scratch("incoming");
        let mut sink = crate::stream_digest::Writer::new(File::create_new(&path)?);
        // A trimmed stream is read from its committed floor; the range then
        // carries the whole-stream hash state the door checked, which this
        // receiver keeps so it can carry on appending as the producer.
        let range = match door.read_cut_from_floor(&reference.r#ref, cut, &mut sink) {
            Ok(range) => range,
            Err(e) => {
                container::remove(&path);
                return Err(e.into());
            }
        };
        let (sink, written) = sink.finish();
        sink.sync_all()?;
        let digest_state = if range.floor == 0 {
            written
        } else {
            let state = range
                .hash_state
                .as_deref()
                .ok_or_else(|| unavailable("trimmed stream read without its hash state"))
                .and_then(|s| {
                    crate::stream_digest::State::load(s).map_err(|e| unavailable(e.to_string()))
                });
            match state {
                Ok(state) if written.len() == range.end_offset - range.floor => state,
                Ok(_) => {
                    container::remove(&path);
                    return Err(unavailable("trimmed stream read length mismatch").into());
                }
                Err(e) => {
                    container::remove(&path);
                    return Err(e.into());
                }
            }
        };
        if digest_state.hex() != range.digest || digest_state.len() != range.end_offset {
            container::remove(&path);
            return Err(unavailable("incoming stream digest mismatch").into());
        }
        let stream = Segment {
            path,
            length: range.end_offset - range.floor,
            sha256: range.digest,
        };
        let (staged, ledger) =
            match container::fold_from(&self.engine, &stream, range.floor, &reference.r#ref) {
                Ok(result) => result,
                Err(e) => {
                    container::remove(&stream.path);
                    if e.to_string() == "incompatible_version" {
                        return Err(ErrorBody::with_typed_detail(
                            Detail::IncompatibleVersion(IncompatibleVersionDetail::new(
                                "incoming row schema",
                                self.engine.format()?,
                            )),
                            "OpenCode column schemas must match exactly",
                        )
                        .into());
                    }
                    return Err(e.into());
                }
            };
        let incoming_path = stream.path.clone();
        let stream = self.engine.digests.imported(
            &self.engine.scratch("suffix"),
            range.end_offset,
            digest_state,
        )?;
        let bundle = Bundle {
            stream,
            prepared: None,
            staged: Some(staged.path),
            ledger,
            aborted: false,
            repaired: false,
        };
        self.save(cut, reference, &bundle)?;
        container::remove(&incoming_path);
        Ok(bundle)
    }

    fn execute(&self, ledger: &mut Ledger, request: &Request, door: &dyn Door) -> Result<Value> {
        let replay = ledger.agent_data_preflight(request)?;
        if let Some(cut) = request.cut_id() {
            if request.op().changes_state() {
                let cached: Option<String> = self.engine.store.with_conn(|c| {
                    c.query_row(
                        "SELECT reply FROM oc_agent_reply WHERE cut=?1 AND op=?2",
                        params![cut.as_str(), request.op().method()],
                        |r| r.get(0),
                    )
                    .optional()
                })?;
                if let Some(cached) = cached {
                    return Ok(serde_json::from_str(&cached)?);
                }
            }
        }
        let references: Vec<Ref> = request
            .refs()
            .map(|refs| refs.iter().filter(|r| is_oc(r)).cloned().collect())
            .unwrap_or_default();
        if request.op() == Op::Describe {
            let mut value = ledger.agent_data(request, &NativeFiles::from_home(), door)?;
            value["stores"]
                .as_array_mut()
                .ok_or_else(|| Failure(unavailable("invalid describe reply")))?
                .push(serde_json::to_value(role::describe::Store::new(
                    "opencode-sessions",
                    ledger_data::STORE_SYNC_CLASS,
                ))?);
            // describe.external stays true for Pi and Claude's native files.
            // prepare.external omits OpenCode because its native rows now move.
            return Ok(value);
        }
        if references.is_empty() {
            return Ok(ledger.agent_data(request, &NativeFiles::from_home(), door)?);
        }
        let cut = request.cut_id();
        let mut incoming = BTreeMap::new();
        match request.op() {
            Op::Busy | Op::Prepare | Op::Export | Op::Release => {
                for reference in &references {
                    self.register(ledger, reference)?;
                }
            }
            Op::Diverged | Op::Import => {
                let cut = cut.expect("cut op");
                for reference in &references {
                    let bundle = self.receive(cut, reference, door)?;
                    let staged = Staged::open(
                        bundle
                            .staged
                            .as_ref()
                            .ok_or("missing staged fold")
                            .map_err(crate::Error::from)?,
                    )?;
                    if request.op() == Op::Import {
                        self.native_idle(reference, true)?;
                        if self.divergence(&staged)? != Diverged::AtCut {
                            return Err(ErrorBody::new(
                                RefusalCode::LocalAdvanced,
                                "OpenCode rows no longer match the baseline",
                            )
                            .into());
                        }
                    }
                    incoming.insert(
                        reference.r#ref.clone(),
                        small_item(reference, &bundle.ledger),
                    );
                }
            }
            _ => {}
        }
        let virtual_door = LedgerDoor {
            door,
            incoming: &incoming,
            native: &references,
            participant: self,
        };
        let host = MetadataHost(NativeFiles::from_home());
        let _progress = if request.op() == Op::Activate {
            let mut active = self
                .activating
                .lock()
                .map_err(|_| Failure(unavailable("activation progress mutex poisoned")))?;
            if active.is_some() {
                return Err(Failure(ErrorBody::new(
                    RefusalCode::Busy,
                    "receiver_busy: activation in progress",
                )));
            }
            *active = cut.cloned();
            drop(active);
            Some(ActivationProgress(self))
        } else {
            None
        };
        if request.op() == Op::Prepare {
            for reference in &references {
                self.native_idle(reference, false)?;
                let repair = self.repair_abandoned(reference, door, Coverage::Wait)?;
                if !repair.verified {
                    if let Some(baseline) = repair.stream {
                        door.cover_source(
                            &reference.r#ref,
                            ledger_data::STREAM,
                            &self.source(reference, &baseline)?,
                        )?;
                    }
                }
            }
        }
        if request.op() == Op::Export {
            for reference in &references {
                let bundle = self
                    .bundle(cut.expect("cut op"), reference)?
                    .ok_or_else(|| Failure(unavailable("prepared row stream missing")))?;
                door.admit_source(
                    &reference.r#ref,
                    ledger_data::STREAM,
                    &self.source(reference, &bundle.stream)?,
                )?;
                if let Some(prepared) = &bundle.prepared {
                    if self
                        .engine
                        .index(&reference.r#ref)?
                        .is_none_or(|i| i.cut_id != prepared.cut.cut_id)
                    {
                        self.engine.commit(&prepared.token)?;
                    }
                    container::remove(&prepared.segment.path);
                }
                self.confirm_stream(reference, &bundle.stream)?;
            }
        }
        if request.op() == Op::Activate {
            ledger.agent_data_activation_ready(request, &host)?;
            #[cfg(test)]
            if let Some(hook) = self.activation_hook.lock().unwrap().take() {
                hook();
            }
            for reference in &references {
                let bundle = self
                    .bundle(cut.expect("cut op"), reference)?
                    .ok_or_else(|| Failure(unavailable("imported row stream missing")))?;
                let staged = Staged::open(
                    bundle
                        .staged
                        .as_ref()
                        .ok_or("missing staged fold")
                        .map_err(crate::Error::from)?,
                )?;
                if let Err(e) =
                    tokio::runtime::Handle::current().block_on(self.engine.activate(&staged))
                {
                    if e.to_string().starts_with("receiver_busy") {
                        return Err(busy(reference, &e.to_string()).into());
                    }
                    if e.to_string() == "incompatible_version" {
                        return Err(ErrorBody::with_typed_detail(Detail::ExternalNotPresent(ExternalNotPresentDetail::new("OpenCode column schema changed after import; restore the matching schema before retrying")),"OpenCode column schema changed after import").into());
                    }
                    return Err(e.into());
                }
                self.confirm_stream(reference, &bundle.stream)?;
                if let Some(path) = &bundle.staged {
                    container::remove(path);
                }
            }
        }
        if let Request::Release(r) = request {
            for reference in &references {
                tokio::runtime::Handle::current().block_on(self.engine.release(
                    &reference.r#ref,
                    &r.holder,
                    r.cut_id.as_str(),
                    crate::now().0,
                ))?;
            }
        }
        let mut value = match replay {
            Some(reply) => reply,
            None => ledger.agent_data(request, &host, &virtual_door)?,
        };
        match request.op() {
            Op::Busy => {
                for (index, reference) in request.refs().unwrap().iter().enumerate() {
                    if is_oc(reference) {
                        let result = tokio::runtime::Handle::current()
                            .block_on(self.engine.busy(&reference.r#ref))?;
                        let state = match result.state {
                            Busy::Idle => role::busy::BusyState::Idle,
                            Busy::Busy => role::busy::BusyState::Busy,
                            Busy::Unknown => role::busy::BusyState::Unknown,
                        };
                        if value["refs"][index]["state"] == "idle" {
                            let mut entry = role::busy::BusyEntry::new(state);
                            if state != role::busy::BusyState::Idle {
                                entry = entry
                                    .with_reason_code(role::busy::reason_codes::TURN_IN_FLIGHT)
                                    .with_reason("OpenCode status is busy or unknown");
                            }
                            if let Some(reason) = result.reason {
                                entry = entry.with_reason(reason);
                            }
                            value["refs"][index] = serde_json::to_value(entry)?;
                        }
                    }
                }
            }
            Op::Prepare => {
                let cut = cut.expect("cut op");
                let own = ledger.prepared_agent_items(cut)?;
                for reference in &references {
                    let bundle = if let Some(bundle) = self.bundle(cut, reference)? {
                        bundle
                    } else {
                        self.native_idle(reference, false)?;
                        let path = self.engine.scratch("rows");
                        let prepared =
                            if self.continuous.load(std::sync::atomic::Ordering::Relaxed)
                                && door.continuous_head(reference)
                            {
                                self.engine.prepare_short(&reference.r#ref, &path)
                            } else {
                                self.engine.prepare(&reference.r#ref, &path)
                            }
                            .map_err(|e| {
                                if e.to_string() == "incompatible_version" {
                                    Failure(ErrorBody::new(
                                        RefusalCode::NotExportable,
                                        "source column schema differs from its committed row log",
                                    ))
                                } else {
                                    Failure::from(e)
                                }
                            })?;
                        let bytes = own
                            .iter()
                            .find(|i| i.reference == *reference)
                            .ok_or_else(|| Failure(unavailable("ledger snapshot missing")))?
                            .bytes
                            .clone();
                        let stream = container::append(
                            &self.engine,
                            self.baseline(reference)?.as_ref(),
                            &prepared,
                            bytes.clone(),
                        )?;
                        let bundle = Bundle {
                            stream,
                            prepared: Some(prepared),
                            staged: None,
                            ledger: bytes,
                            aborted: false,
                            repaired: false,
                        };
                        self.save(cut, reference, &bundle)?;
                        bundle
                    };
                    for item in value["items"].as_array_mut().unwrap() {
                        if item["ref"] == reference.r#ref {
                            item["endOffset"] = json!(bundle.stream.length);
                            item["digest"] = json!(bundle.stream.sha256);
                            item["format"] = json!(bundle.prepared.as_ref().unwrap().cut.format);
                            item["frozen"] = json!(false);
                        }
                    }
                }
                value["external"]
                    .as_array_mut()
                    .unwrap()
                    .retain(|i| i["ref_kind"] != "opencode-session");
            }
            Op::Export | Op::Import => {
                for reference in &references {
                    let bundle = self
                        .bundle(cut.expect("cut op"), reference)?
                        .ok_or_else(|| Failure(unavailable("row stream missing")))?;
                    for item in value["items"].as_array_mut().unwrap() {
                        if item["sessionRef"] == reference.r#ref {
                            item["endOffset"] = json!(bundle.stream.length);
                            if request.op() == Op::Import {
                                item["digest"] = json!(bundle.stream.sha256);
                            }
                        }
                    }
                }
            }
            Op::Diverged => {
                for (index, reference) in request.refs().unwrap().iter().enumerate() {
                    if is_oc(reference) {
                        let bundle = self
                            .bundle(cut.expect("cut op"), reference)?
                            .ok_or_else(|| Failure(unavailable("row stream missing")))?;
                        let staged = Staged::open(bundle.staged.as_ref().unwrap())?;
                        let state = match self.divergence(&staged)? {
                            Diverged::AtCut => "at_cut",
                            Diverged::Advanced => "advanced",
                            Diverged::Unknown => "unknown",
                        };
                        if state != "at_cut" {
                            value["refs"][index] = json!({"state":state});
                        }
                    }
                }
            }
            Op::Abort => {
                for reference in &references {
                    if let Some(mut bundle) = self.bundle(cut.expect("cut op"), reference)? {
                        if let Some(prepared) = &bundle.prepared {
                            self.engine.abort(&prepared.token)?;
                            container::remove(&prepared.segment.path);
                        }
                        if let Some(path) = bundle.staged.take() {
                            container::remove(&path);
                        }
                        bundle.aborted = true;
                        self.save(cut.unwrap(), reference, &bundle)?;
                    }
                }
            }
            Op::Release => {
                value["enforced"] = json!(false);
            }
            _ => {}
        }
        let value = ledger_data::validate_reply(request.op(), value)?;
        if request.op().changes_state() {
            self.engine.store.with_conn(|c| {
                c.execute(
                    "INSERT OR REPLACE INTO oc_agent_reply VALUES (?1,?2,?3)",
                    params![
                        cut.unwrap().as_str(),
                        request.op().method(),
                        serde_json::to_string(&value).map_err(|_| rusqlite::Error::InvalidQuery)?
                    ],
                )?;
                Ok(())
            })?;
        }
        Ok(value)
    }
}

fn small_item(reference: &Ref, bytes: &[u8]) -> CutItem {
    CutItem {
        reference: reference.clone(),
        session_ref: reference.r#ref.clone(),
        stream: ledger_data::STREAM.into(),
        format: ledger_data::FORMAT.into(),
        end_offset: bytes.len() as u64,
        digest: ledger_data::digest(bytes),
        bytes: bytes.to_vec(),
    }
}
struct MetadataHost(NativeFiles);
impl HostReader for MetadataHost {
    fn read(&self, record: &SessionRecord, path: Option<&std::path::Path>) -> HostView {
        if record.harness == HarnessIdentity::Opencode {
            HostView {
                busy: role::busy::BusyState::Idle,
                messages: Some(vec![]),
            }
        } else {
            self.0.read(record, path)
        }
    }
}
struct LedgerDoor<'a> {
    door: &'a dyn Door,
    incoming: &'a BTreeMap<String, CutItem>,
    native: &'a [Ref],
    participant: &'a Participant,
}
impl Door for LedgerDoor<'_> {
    fn continuous_head(&self, reference: &Ref) -> bool {
        self.door.continuous_head(reference)
    }
    fn current_len(&self, reference: &str) -> std::result::Result<u64, ErrorBody> {
        self.door.current_len(reference)
    }
    fn read_current_to(
        &self,
        reference: &str,
        sink: &mut dyn std::io::Write,
    ) -> std::result::Result<ledger_data::CutRange, ErrorBody> {
        self.door.read_current_to(reference, sink)
    }
    fn cover(
        &self,
        reference: &str,
        stream: &str,
        bytes: &[u8],
    ) -> std::result::Result<(), ErrorBody> {
        if let Some(native) = self.native.iter().find(|r| r.r#ref == reference) {
            // A pre-existing ledger-only stream has different framing. Without
            // a row-stream baseline, trusting its append offset would splice
            // incompatible bytes and corrupt the next sealed stream prefix.
            if !bytes.is_empty()
                && self
                    .participant
                    .baseline(native)
                    .map_err(|e| e.0)?
                    .is_none()
            {
                return Err(ErrorBody::new(
                    RefusalCode::NotExportable,
                    "existing ledger-only stream cannot be extended as an OpenCode row stream",
                ));
            }
            Ok(())
        } else {
            self.door.cover(reference, stream, bytes)
        }
    }
    fn admit(&self, item: &CutItem) -> std::result::Result<(), ErrorBody> {
        if is_oc(&item.reference) {
            Ok(())
        } else {
            self.door.admit(item)
        }
    }
    fn read(&self, cut: &CutId, refs: &Refs) -> std::result::Result<Vec<CutItem>, ErrorBody> {
        let mut items = Vec::new();
        for reference in refs {
            if is_oc(reference) {
                items.push(
                    self.incoming
                        .get(&reference.r#ref)
                        .cloned()
                        .ok_or_else(|| unavailable("staged ledger snapshot missing"))?,
                );
            } else {
                items.extend(self.door.read(
                    cut,
                    &Refs::new(vec![reference.clone()]).map_err(|e| unavailable(e.to_string()))?,
                )?);
            }
        }
        Ok(items)
    }
}

#[cfg(test)]
mod tests;
