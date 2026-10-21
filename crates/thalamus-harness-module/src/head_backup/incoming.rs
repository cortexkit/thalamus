//! Verified Pi stream checkpoints remain staging until ledger activation succeeds.
//! Full-envelope scratch is discarded; activation promotes only prefix metadata.
use super::*;
use crate::stream_digest::State as DigestState;
use std::io::{Read, Write};

#[derive(Debug)]
struct DoorFailure(ErrorBody);
impl std::fmt::Display for DoorFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0.message)
    }
}
impl std::error::Error for DoorFailure {}
pub(super) fn refusal(error: crate::Error) -> ErrorBody {
    match error.downcast::<DoorFailure>() {
        Ok(failure) => failure.0,
        Err(error) => unavailable(error),
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct Incoming {
    #[serde(flatten)]
    pub state: State,
    incoming: bool,
    pub ledger: Vec<u8>,
}

struct Capture {
    file: File,
    hash: DigestState,
    length: u64,
}
impl Write for Capture {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let n = self.file.write(bytes)?;
        self.hash.update(&bytes[..n]);
        self.length += n as u64;
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

#[derive(Default)]
struct SizeSink(u64);
impl Write for SizeSink {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self
            .0
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| std::io::Error::other("pi_native_offset_overflow"))?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Backup {
    fn bind_native(&self, reference: &str, state: &mut State) -> Result<()> {
        if state.native_identity.is_some()
            && state.native_guards.is_some()
            && state.native_file.is_some()
        {
            return Ok(());
        }
        let records: Vec<String> = self.store.with_conn(|c| {
            let mut q = c.prepare("SELECT record FROM harness_agent_session")?;
            let rows = q.query_map([], |r| r.get(0))?;
            rows.collect()
        })?;
        let record = records
            .into_iter()
            .map(|s| serde_json::from_str::<SessionRecord>(&s))
            .collect::<std::result::Result<Vec<_>, _>>()?
            .into_iter()
            .find(|r| r.reference().is_some_and(|v| v.r#ref == reference))
            .ok_or("pi_native_record_missing")?;
        let head = Head {
            name: reference.into(),
            harness: "pi".into(),
            native_id: record.native_id.0,
            project_root: record.project_root,
        };
        let path = pi::find(
            self.config
                .pi_sessions
                .as_deref()
                .ok_or("head_backup_pi_unconfigured")?,
            &head,
        )?;
        state.native_identity = Some(
            self.digests.verify_native(
                &path,
                state
                    .native_checkpoint
                    .as_deref()
                    .ok_or("native_digest_checkpoint_missing")?,
            )?,
        );
        self.seed_pi_guards(&path, &head, state)?;
        let metadata = std::fs::metadata(path)?;
        if metadata.len() == state.native_offset {
            state.native_stamp = format!(
                "{}:{}",
                metadata.len(),
                metadata
                    .modified()?
                    .duration_since(std::time::UNIX_EPOCH)?
                    .as_nanos()
            );
        }
        Ok(())
    }

    pub(super) fn current_pi_len(&self, reference: &str, door: &dyn Door) -> Result<u64> {
        match door.current_len(reference) {
            Ok(length) => Ok(length),
            Err(error) if error.code == RefusalCode::CutNotReady => Ok(0),
            Err(error) => Err(Box::new(DoorFailure(error))),
        }
    }

    pub(super) fn source_pi_prefix(
        &self,
        reference: &Ref,
        door: &dyn Door,
    ) -> Result<Option<State>> {
        if self.current_pi_len(&reference.r#ref, door)? == 0 {
            return Ok(None);
        }
        let mut incoming = self
            .receive_pi(reference, None, door)?
            .ok_or("pi_backup_baseline_missing")?;
        let source = self.digests.source(&incoming.state.stream)?;
        if let Err(error) = door.cover_source(&reference.r#ref, STREAM, &source) {
            self.remove_unreferenced(&reference.r#ref, &incoming.state.stream.path)?;
            return Err(Box::new(DoorFailure(error)));
        }
        self.bind_native(reference.r#ref.as_str(), &mut incoming.state)?;
        Ok(Some(incoming.state))
    }

    pub(super) fn incoming(&self, cut: &CutId, reference: &str) -> Result<Option<Incoming>> {
        let data: Option<String> = self.store.with_conn(|c| c.query_row("SELECT state FROM hb_move WHERE cut=?1 AND ref=?2 AND json_extract(state,'$.incoming')=1",params![cut.as_str(),reference],|r|r.get(0)).optional())?;
        let incoming: Option<Incoming> = data
            .map(|s| serde_json::from_str(&s).map_err(|e| Box::new(e) as crate::Error))
            .transpose()?;
        if let Some(value) = &incoming {
            if value.state.stream.path.is_dir() && self.digests.source(&value.state.stream).is_ok()
            {
                return Ok(incoming);
            }
            self.store.with_conn(|c| { c.execute("DELETE FROM hb_move WHERE cut=?1 AND ref=?2 AND json_extract(state,'$.incoming')=1",params![cut.as_str(),reference])?; Ok(()) })?;
            self.digests.forget(&value.state.stream.path)?;
        }
        Ok(None)
    }

    pub(super) fn receive_pi(
        &self,
        reference: &Ref,
        cut: Option<&CutId>,
        door: &dyn Door,
    ) -> Result<Option<Incoming>> {
        if let Some(cut) = cut {
            if let Some(incoming) = self.incoming(cut, &reference.r#ref)? {
                return Ok(Some(incoming));
            }
        }
        let path = self.scratch();
        let mut managed = None;
        let result = (|| -> Result<Option<Incoming>> {
            let mut sink = Capture {
                file: File::create_new(&path)?,
                hash: DigestState::default(),
                length: 0,
            };
            let range = if let Some(cut) = cut {
                door.read_to(&reference.r#ref, cut, &mut sink)
            } else {
                door.read_current_to(&reference.r#ref, &mut sink)
            }
            .map_err(|e| Box::new(DoorFailure(e)) as crate::Error)?;
            sink.flush()?;
            sink.file.sync_all()?;
            File::open(&self.directory)?.sync_all()?;
            if sink.length != range.end_offset || sink.hash.hex() != range.digest {
                return Err("pi_envelope_digest_mismatch".into());
            }
            let mut prefix = [0; 8];
            let count = File::open(&path)?.read(&mut prefix)?;
            if count == 0 || count < 6 || &prefix[..6] != b"PIMOVE" {
                if cut.is_some() || count == 0 {
                    return Ok(None);
                }
                return Err("existing_pi_stream_incompatible".into());
            }
            let stream = Segment {
                path: path.clone(),
                length: range.end_offset,
                sha256: range.digest,
            };
            let mut native = crate::stream_digest::Writer::new(SizeSink::default());
            let ledger = pi::unwrap(&stream, &mut native)?;
            let (size, native_state) = native.finish();
            let stream = self
                .digests
                .imported(&self.scratch(), stream.length, sink.hash)?;
            managed = Some(stream.path.clone());
            let incoming = Incoming {
                state: State {
                    uploaded: stream.length,
                    stream,
                    pending_since: crate::now().0 / 1000,
                    native_offset: size.0,
                    native_digest: native_state.hex(),
                    native_checkpoint: Some(native_state.save()?),
                    native_identity: None,
                    native_file: None,
                    native_guards: None,
                    native_stamp: String::new(),
                    prepared: None,
                },
                incoming: true,
                ledger,
            };
            if let Some(cut) = cut {
                let data = serde_json::to_string(&incoming)?;
                self.store.with_conn(|c| {
                    c.execute(
                        "INSERT OR REPLACE INTO hb_move VALUES (?1,?2,?3)",
                        params![cut.as_str(), reference.r#ref, data],
                    )?;
                    Ok(())
                })?;
            }
            Ok(Some(incoming))
        })();
        self.remove_unreferenced(&reference.r#ref, &path)?;
        if result.is_err() {
            if let Some(path) = managed {
                self.remove_unreferenced(&reference.r#ref, &path)?;
            }
        }
        result
    }

    pub(super) fn remove_unreferenced(
        &self,
        reference: &str,
        path: &std::path::Path,
    ) -> Result<()> {
        if self.state(reference)?.is_none_or(|s| s.stream.path != path) {
            self.digests.forget(path)?;
            let removed = if path.is_dir() {
                std::fs::remove_dir_all(path)
            } else {
                std::fs::remove_file(path)
            };
            match removed {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    pub(super) fn discard_request_incoming(&self, request: &Request) -> Result<()> {
        if let (Some(cut), Some(refs)) = (request.cut_id(), request.refs()) {
            for reference in refs {
                if reference.ref_kind == "pi-session" {
                    self.discard_incoming(cut, &reference.r#ref)?;
                }
            }
        }
        Ok(())
    }

    pub(super) fn discard_incoming(&self, cut: &CutId, reference: &str) -> Result<()> {
        if let Some(incoming) = self.incoming(cut, reference)? {
            self.remove_unreferenced(reference, &incoming.state.stream.path)?;
            self.store.with_conn(|c| { c.execute("DELETE FROM hb_move WHERE cut=?1 AND ref=?2 AND json_extract(state,'$.incoming')=1",params![cut.as_str(),reference])?; Ok(()) })?;
        }
        Ok(())
    }

    pub(super) fn promote_incoming(&self, cut: &CutId, reference: &str) -> Result<()> {
        if let Some(mut incoming) = self.incoming(cut, reference)? {
            if let Some(current) = self.state(reference)? {
                if current.stream.length >= incoming.state.stream.length {
                    if current.stream.length == incoming.state.stream.length
                        && current.stream.sha256 != incoming.state.stream.sha256
                    {
                        return Err("pi_incoming_prefix_conflicts_with_current_baseline".into());
                    }
                    self.discard_incoming(cut, reference)?;
                    return Ok(());
                }
            }
            self.bind_native(reference, &mut incoming.state)?;
            let data = serde_json::to_string(&incoming.state)?;
            self.store.with_conn(|c| {
                let tx = c.unchecked_transaction()?;
                tx.execute("INSERT OR REPLACE INTO hb_state VALUES (?1,?2)",params![reference,data])?;
                tx.execute("DELETE FROM hb_move WHERE cut=?1 AND ref=?2 AND json_extract(state,'$.incoming')=1",params![cut.as_str(),reference])?;
                tx.commit()
            })?;
        }
        Ok(())
    }

    pub(super) fn recover_incoming(&self, startup: bool) -> Result<()> {
        self.recover_incoming_for(startup, None)
    }
    pub(super) fn recover_incoming_for(&self, startup: bool, only: Option<&str>) -> Result<()> {
        let rows: Vec<(String,String,String)> = self.store.with_conn(|c| {
            let mut q = c.prepare("SELECT m.cut,m.ref,COALESCE(a.step,'none') FROM hb_move m LEFT JOIN harness_agent_move a ON a.cut=m.cut WHERE json_extract(m.state,'$.incoming')=1")?;
            let rows = q.query_map([],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
            rows.collect()
        })?;
        for (cut, reference, step) in rows {
            if only.is_some_and(|r| r != reference) {
                continue;
            }
            let result = (|| -> Result<()> {
                let cut = CutId::new(cut).map_err(|_| "invalid incoming move cut")?;
                match step.as_str() {
                    "activated" => self.promote_incoming(&cut, &reference)?,
                    "imported" => {}
                    "none" if !startup => {}
                    _ => self.discard_incoming(&cut, &reference)?,
                }
                Ok(())
            })();
            if let Err(error) = result {
                self.notice_ref(
                    &reference,
                    &reference,
                    &format!("head_backup_incoming_recovery: {error}"),
                );
            }
        }
        Ok(())
    }
}
