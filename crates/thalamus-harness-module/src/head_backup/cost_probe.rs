//! Operator-run measurement probe, excluded from production builds. It runs
//! the real scanner and spool writer but has no Engram client or upload path.
use super::*;
use crate::head_backup::source::{NativeEvidence, SessionEvidence};
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use serde_json::json;
use std::path::Path;

pub struct Probe {
    backup: Option<Backup>,
    roster: Value,
    evidence: NativeEvidence,
    heads: Vec<Head>,
    directory: PathBuf,
    snapshot: Option<PathBuf>,
    preserve: bool,
    pub admission: Value,
}

impl Probe {
    pub fn open(database: &Path, roster: &Path, pi_root: Option<PathBuf>) -> Result<Self> {
        let roster: Value = serde_json::from_slice(&std::fs::read(roster)?)?;
        let directory = std::env::current_dir()?
            .join("target")
            .join(format!("head-backup-cost-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&directory)?;
        let store = Arc::new(crate::removals::open(&StorageDescriptor {
            module_id: crate::MODULE_ID.into(),
            storage_namespace: "head-backup-cost".into(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: directory
                    .join("store.db")
                    .to_str()
                    .ok_or("probe_non_utf8_path")?
                    .into(),
            },
        })?);
        let ledger = Ledger::open(store.clone(), thalamus_harness::ledger::HoldLimit(60_000))?;
        drop(ledger);
        let config = crate::opencode_rows::Config {
            database: database.into(),
            server_url: "http://127.0.0.1:1".into(),
            busy_timeout_ms: 100,
        };
        let pi_sessions = pi_root.or_else(|| {
            std::env::var_os("HOME").map(|p| PathBuf::from(p).join(".pi/agent/sessions"))
        });
        let opencode = Participant::open(store.clone(), Some(config.clone()))?.map(Arc::new);
        let backup = Backup::open(
            store.clone(),
            Config {
                enabled: true,
                pi_sessions: pi_sessions.clone(),
            },
            opencode,
        )?;
        let mut probe = Self {
            backup: Some(backup),
            roster,
            evidence: NativeEvidence {
                store: Some(store),
                opencode: Some(config),
                pi_sessions,
            },
            heads: Vec::new(),
            directory,
            snapshot: None,
            preserve: false,
            admission: Value::Null,
        };
        probe.refresh()?;
        Ok(probe)
    }

    fn refresh(&mut self) -> Result<()> {
        let mut heads = Vec::new();
        let mut admitted = Vec::new();
        let mut skipped = Vec::new();
        for value in self.roster["heads"]
            .as_array()
            .ok_or("probe_roster_missing_heads")?
        {
            let name = value["name"].as_str().ok_or("probe_roster_missing_name")?;
            let result = (|| -> Result<Head> {
                if value["role"] != "head" || value["residence_state"] != "live" {
                    return Err("head_not_live".into());
                }
                let harness = value["harness"].as_str().ok_or("head_harness_missing")?;
                if !matches!(harness, "opencode" | "pi") {
                    return Err("head_harness_unknown".into());
                }
                let native_id = value["native_session"]
                    .as_str()
                    .ok_or("head_native_session_missing")?;
                let roots = value["bound_roots"]
                    .as_array()
                    .ok_or("head_project_missing")?;
                let mut matches = Vec::new();
                for root in roots {
                    let root = root.as_str().ok_or("head_project_invalid_root")?;
                    if Path::new(root).is_dir()
                        && self.evidence.matches(Path::new(root), harness, native_id)?
                    {
                        matches.push(root);
                    }
                }
                let root = match matches.as_slice() {
                    [root] => *root,
                    [] => return Err("head_project_no_session_root".into()),
                    _ => return Err("head_project_multiple_session_roots".into()),
                };
                Ok(Head {
                    name: name.into(),
                    harness: harness.into(),
                    native_id: native_id.into(),
                    project_root: root.into(),
                })
            })();
            match result {
                Ok(head) => {
                    admitted.push(
                        json!({"name":head.name,"harness":head.harness,"root":head.project_root}),
                    );
                    heads.push(head);
                }
                Err(error) => skipped.push(json!({"name":name,"reason":error.to_string()})),
            }
        }
        self.admission = json!({"captured_at_ms":self.roster["captured_at_ms"],"registry_generation":self.roster["registry_generation"],"admitted":admitted,"skipped":skipped});
        self.heads = heads;
        Ok(())
    }

    fn observed(&self) -> Vec<(String, String)> {
        self.heads
            .iter()
            .filter(|h| h.harness == "opencode")
            .map(|h| (h.reference(), h.native_id.clone()))
            .collect()
    }

    pub fn fast(&mut self) -> Result<()> {
        self.refresh()?;
        let backup = self.backup.as_ref().unwrap();
        let identities: HashMap<_, _> = self
            .heads
            .iter()
            .map(|h| (h.reference(), h.reference()))
            .collect();
        backup.retain_heads(
            &HeadListing {
                heads: self.heads.clone(),
                local_identities: identities.values().cloned().collect(),
                identities,
                skipped: Vec::new(),
            },
            crate::now().0 / 1000,
        )?;
        let target = backup
            .opencode
            .as_ref()
            .ok_or("probe_opencode_unconfigured")?
            .engine
            .reconciliation_target(&self.observed())?;
        for head in &self.heads {
            let lock = backup.head_lock(&head.reference());
            let _head = lock.lock().map_err(|_| "head_backup_head_poisoned")?;
            backup.tick_head(
                head,
                &SimulatedDoor,
                crate::now().0 / 1000,
                target.as_deref() == Some(&head.reference()),
            )?;
        }
        Ok(())
    }

    pub fn baseline(&mut self) -> Result<()> {
        self.fast()?;
        loop {
            self.settle()?;
            let backup = self.backup.as_ref().unwrap();
            let mut remaining = false;
            for head in &self.heads {
                if let Some(state) = backup.state(&head.reference())? {
                    if backup.remaining(head, &state)? {
                        remaining = true;
                        if head.harness == "opencode" {
                            backup.append_rows(
                                head,
                                Some(state),
                                &SimulatedDoor,
                                crate::now().0 / 1000,
                            )?;
                        } else {
                            backup.append_pi_bounded(
                                head,
                                Some(state),
                                Vec::new(),
                                crate::now().0 / 1000,
                                backup.batch_room()?,
                            )?;
                        }
                        self.settle()?;
                    }
                }
            }
            if !remaining {
                return Ok(());
            }
        }
    }

    pub fn todo_setup(&self) -> Result<()> {
        self.backup
            .as_ref()
            .unwrap()
            .opencode
            .as_ref()
            .ok_or("probe_opencode_unconfigured")?
            .engine
            .probe_owners(&self.observed())
    }

    pub fn todos(&self, indexed: bool) -> Result<()> {
        self.backup
            .as_ref()
            .unwrap()
            .opencode
            .as_ref()
            .ok_or("probe_opencode_unconfigured")?
            .engine
            .probe_todos(&self.observed(), indexed)
    }

    pub fn snapshot_inputs(&mut self) -> Result<Value> {
        let directory = std::env::current_dir()?
            .join("target")
            .join(format!("head-backup-idle-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&directory)?;
        self.snapshot = Some(directory.clone());
        let database = directory.join("opencode.db");
        let source = &self
            .evidence
            .opencode
            .as_ref()
            .ok_or("probe_opencode_unconfigured")?
            .database;
        let report = snapshot_database(source, &database)?;
        self.switch_database(&database)?;
        self.freeze_pi_inputs()?;
        Ok(report)
    }

    pub fn freeze_pi_inputs(&mut self) -> Result<()> {
        let directory = self.directory.join("native-pi");
        std::fs::create_dir_all(&directory)?;
        let pi_root = directory.join("pi");
        for head in self.heads.iter().filter(|h| h.harness == "pi") {
            let source = super::pi::find(
                self.evidence
                    .pi_sessions
                    .as_deref()
                    .ok_or("probe_pi_unconfigured")?,
                head,
            )?;
            let folder = super::pi::project_directory(&pi_root, &head.project_root);
            std::fs::create_dir_all(&folder)?;
            std::fs::copy(
                &source,
                folder.join(source.file_name().ok_or("probe_pi_filename")?),
            )?;
        }
        self.backup.as_mut().unwrap().config.pi_sessions = Some(pi_root.clone());
        self.evidence.pi_sessions = Some(pi_root);
        Ok(())
    }

    pub fn switch_database(&mut self, database: &Path) -> Result<()> {
        let backup = self.backup.as_mut().unwrap();
        Arc::get_mut(
            backup
                .opencode
                .as_mut()
                .ok_or("probe_opencode_unconfigured")?,
        )
        .ok_or("probe_engine_shared")?
        .engine
        .probe_database(database)?;
        self.evidence.opencode.as_mut().unwrap().database = database.into();
        Ok(())
    }

    pub fn reconcile(&self) -> Result<()> {
        let backup = self.backup.as_ref().unwrap();
        backup
            .opencode
            .as_ref()
            .ok_or("probe_opencode_unconfigured")?
            .engine
            .reconcile_budget(
                &self.observed(),
                crate::now().0 as i64,
                crate::opencode_rows::incremental::RECONCILE_ROWS,
            )?;
        self.flush()
    }

    fn flush(&self) -> Result<()> {
        let backup = self.backup.as_ref().unwrap();
        for head in &self.heads {
            let state = backup.state(&head.reference())?;
            if head.harness == "opencode" {
                backup.append_rows(
                    head,
                    state,
                    &thalamus_harness::agent_data::UnwiredDoor,
                    crate::now().0 / 1000,
                )?;
            } else {
                backup.append_pi(head, state, Vec::new(), crate::now().0 / 1000)?;
            }
        }
        Ok(())
    }

    pub fn settle(&self) -> Result<()> {
        use thalamus_harness::agent_data::CutSource;
        let backup = self.backup.as_ref().unwrap();
        let mut buffer = vec![0; crate::spool_digest::CHUNK as usize];
        for head in &self.heads {
            if let Some(mut state) = backup.state(&head.reference())? {
                let source = backup.digests.source(&state.stream)?;
                let mut offset = backup.digests.base(&state.stream.path)?;
                while offset < state.stream.length {
                    let n = source.read_at(offset, &mut buffer)?;
                    if n == 0 {
                        return Err("probe_spool_gap".into());
                    }
                    offset += n as u64;
                    source.confirmed(offset)?;
                    source.cloud_confirmed(offset)?;
                }
                state.uploaded = state.stream.length;
                backup.save(&head.reference(), &state)?;
            }
        }
        Ok(())
    }
    pub fn release_for_restart(&mut self) -> PathBuf {
        drop(self.backup.take());
        self.preserve = true;
        self.directory.clone()
    }

    pub fn statistics(&self) -> Result<Value> {
        let backup = self.backup.as_ref().unwrap();
        let p = backup
            .opencode
            .as_ref()
            .ok_or("probe_opencode_unconfigured")?;
        let mut value = p.engine.reads.snapshot();
        value["bytes_hashed"] =
            json!(p.engine.digests.bytes_hashed() + backup.digests.bytes_hashed());
        let a = p.engine.digests.guard_bytes();
        let b = backup.digests.guard_bytes();
        value["native_guard_bytes_read"] = json!(a.0 + b.0);
        value["native_guard_bytes_hashed"] = json!(a.1 + b.1);
        let mut spooled = 0u64;
        let mut local = 0u64;
        let mut per_head = Vec::new();
        for head in &self.heads {
            if let Some(state) = backup.state(&head.reference())? {
                spooled += state.stream.length;
                let base = backup.digests.base(&state.stream.path)?;
                let bytes = backup.digests.disk_bytes(&state.stream.path)?;
                local += bytes;
                per_head.push(json!({"name":head.name,"base":base,"end":state.stream.length,"pending_bytes":state.stream.length-base,"local_spool_bytes":bytes}));
            }
        }
        value["local_spool_bytes"] = json!(local);
        value["per_head_spools"] = json!(per_head);
        value["spool_bytes_read"] =
            json!(p.engine.digests.bytes_read() + backup.digests.bytes_read());
        value["tracked_rows"] = Value::Null;
        value["spool_bytes"] = json!(spooled);
        Ok(value)
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        drop(self.backup.take());
        if !self.preserve {
            let _ = std::fs::remove_dir_all(&self.directory);
        }
        if let Some(snapshot) = &self.snapshot {
            let _ = std::fs::remove_dir_all(snapshot);
        }
    }
}

/// Runs in a fresh process using the cost probe's persisted stream metadata,
/// not a production store. Appended bytes exercise storage, not a session format.
pub fn cold_spool_append(directory: &Path) -> Result<Value> {
    let allowed = std::env::current_dir()?.join("target").canonicalize()?;
    if directory
        .parent()
        .ok_or("probe_directory_missing")?
        .canonicalize()?
        != allowed
        || !directory
            .file_name()
            .and_then(|s| s.to_str())
            .is_some_and(|s| s.starts_with("head-backup-cost-"))
    {
        return Err("probe_directory_not_owned".into());
    }
    let store = Arc::new(crate::removals::open(&StorageDescriptor {
        module_id: crate::MODULE_ID.into(),
        storage_namespace: "head-backup-cost".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: directory
                .join("store.db")
                .to_str()
                .ok_or("probe_path_utf8")?
                .into(),
        },
    })?);
    let cache = crate::spool_digest::Cache::open(store.clone())?;
    let values: Vec<(String, String)> = store.with_conn(|c| {
        let mut q = c.prepare("SELECT ref,state FROM hb_state ORDER BY ref")?;
        let rows = q.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
        rows.collect()
    })?;
    let mut samples = Vec::new();
    let bytes = b"cold-start suffix verification bytes\n";
    let started = std::time::Instant::now();
    for (reference, value) in values {
        let previous: State = serde_json::from_str(&value)?;
        let mut writer = cache.writer(&previous.stream.path, Some(&previous.stream))?;
        std::io::Write::write_all(&mut writer, bytes)?;
        let stream = writer.finish()?;
        samples.push(json!({"ref":reference,"old_end":previous.stream.length,"new_end":stream.length,"appended_bytes":bytes.len(),"local_spool_bytes":cache.disk_bytes(&stream.path)?,"base":cache.base(&stream.path)?}));
    }
    Ok(
        json!({"method":"fresh OS process; persisted SHA state; fixed storage-only suffix","elapsed_ms":started.elapsed().as_secs_f64()*1000.0,"bytes_read":cache.bytes_read(),"bytes_hashed":cache.bytes_hashed(),"per_head":samples}),
    )
}

/// Stands in for an Engram whose cloud writer keeps up: every byte it holds
/// is reported as already in the cloud.
struct SimulatedDoor;
impl Door for SimulatedDoor {
    fn current_len(&self, _: &str) -> std::result::Result<u64, ErrorBody> {
        Ok(0)
    }
    fn validate_source(
        &self,
        _: &str,
        _: &str,
        source: &dyn thalamus_harness::agent_data::CutSource,
    ) -> std::result::Result<u64, ErrorBody> {
        let end = source
            .durable_prefix()
            .map_err(unavailable)?
            .map_or(0, |p| p.end_offset);
        source.cloud_confirmed(end).map_err(unavailable)?;
        Ok(end)
    }
    fn append_source(
        &self,
        _: &str,
        _: &str,
        source: &dyn thalamus_harness::agent_data::CutSource,
    ) -> std::result::Result<(), ErrorBody> {
        let base = source
            .durable_prefix()
            .map_err(unavailable)?
            .map_or(0, |p| p.end_offset);
        let mut offset = base;
        let mut buffer = vec![0; crate::spool_digest::CHUNK as usize];
        while offset < source.len() {
            let n = source.read_at(offset, &mut buffer).map_err(unavailable)?;
            if n == 0 {
                return Err(unavailable("probe_spool_gap"));
            }
            offset += n as u64;
            source.confirmed(offset).map_err(unavailable)?;
            source.cloud_confirmed(offset).map_err(unavailable)?;
        }
        Ok(())
    }
    fn cover(&self, _: &str, _: &str, _: &[u8]) -> std::result::Result<(), ErrorBody> {
        Err(unavailable("probe has no network door"))
    }
    fn admit(&self, _: &CutItem) -> std::result::Result<(), ErrorBody> {
        Err(unavailable("probe has no network door"))
    }
    fn read(&self, _: &CutId, _: &Refs) -> std::result::Result<Vec<CutItem>, ErrorBody> {
        Err(unavailable("probe has no network door"))
    }
}

/// Make one consistent snapshot copy with SQLite's backup API.
/// No explicit source transaction or permission mutation is used.
pub fn snapshot_database(source: &Path, destination: &Path) -> Result<Value> {
    snapshot_database_at(source, destination, None)
}
pub fn snapshot_database_at(
    source: &Path,
    destination: &Path,
    start_ns: Option<u64>,
) -> Result<Value> {
    let guard = crate::opencode_rows::native::ReadGuard::capture(source)?;
    let script = "import json,pathlib,sqlite3,sys,time\nclock=lambda:time.clock_gettime_ns(time.CLOCK_MONOTONIC)\nsrc=pathlib.Path(sys.argv[1]); wal=pathlib.Path(str(src)+'-wal')\ndef size():\n try:return wal.stat().st_size\n except FileNotFoundError:return 0\ns=sqlite3.connect(src.absolute().as_uri()+'?mode=ro'+sys.argv[3],uri=True,timeout=.1)\ns.execute('PRAGMA query_only=ON')\nd=sqlite3.connect(sys.argv[2])\ntarget=int(sys.argv[4]); time.sleep(max(0,(target-clock())/1e9))\nbefore=size(); start=clock(); s.backup(d,pages=-1); s.close(); d.close()\nprint(json.dumps(dict(start_ns=start,duration_ms=(clock()-start)/1e6,wal_before=before,wal_after=size())))\n";
    let output = std::process::Command::new("python3")
        .args(["-c", script])
        .arg(guard.path())
        .arg(destination)
        .arg(if guard.immutable() {
            "&immutable=1"
        } else {
            ""
        })
        .arg(start_ns.unwrap_or(0).to_string())
        .output()?;
    guard.validate()?;
    if !output.status.success() {
        return Err(format!(
            "probe_snapshot_failed: {}",
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    let mut report: Value = serde_json::from_slice(&output.stdout)?;
    report["bytes"] = json!(std::fs::metadata(destination)?.len());
    Ok(report)
}
