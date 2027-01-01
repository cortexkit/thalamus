//! The kept parts belong to the session that wrote them, even after its chat moves.

#[cfg(test)]
mod tests;

use super::{groups, ops, Binding, Refusal, Runner, RunnerMode, SessionRecord};
use crate::agent_streams::{
    container_ref,
    door::{Door, DoorError, Fragment, FragmentCapability, SpawnIdentity, Transport},
    kept_parts::{self, HeldPart, KeptParts, SavedFile},
    producer::Head,
    sources::Source,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use cortexkit_role_llm_runner::{
    errors,
    kept_parts::{
        KeptPart, KeptPartDropReply, KeptPartFileReply, KeptPartReadReply, KeptPartReadRequest,
        KeptPartRequest, KeptPartsReply, KeptPartsRequest,
    },
};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, Weak},
};
use tokio::sync::{watch, Notify};

pub(super) const OPS: &[&str] = &[
    ops::SESSION_KEPT_PARTS,
    ops::SESSION_KEPT_PART_FILE,
    ops::SESSION_KEPT_PART_READ,
    ops::SESSION_KEPT_PART_DROP,
];
const RETRY_MS: u64 = 1000;
/// When the parts are listed again for the count after Backup and Restore gave no list. Nobody
/// asks for the parts of a chat whose head names none.
const LIST_AGAIN: std::time::Duration = std::time::Duration::from_secs(60);
const REFRESH_COUNTS: std::time::Duration = std::time::Duration::from_secs(600);

/// A native reader supplied by the module. `container` names the backup stream;
/// for an older stream that name can differ from `head.session_ref`.
#[async_trait::async_trait]
pub trait KeptPartFileService: Send + Sync {
    async fn save(
        &self,
        files: &KeptParts<dyn Transport>,
        head: Head,
        part: HeldPart<'_>,
        sealed_prefix: bool,
    ) -> Result<SavedFile, DoorError>;
}

type Containers = BTreeMap<String, BTreeMap<String, BTreeSet<String>>>;
type FileKey = (String, String, String);

#[derive(Default)]
struct CountCache {
    listed: Option<(FragmentCapability, Containers)>,
    drops: u64,
}

enum Work {
    InProgress,
    Failed(Refusal),
}

#[derive(Default)]
struct FileCache {
    opened: Option<Arc<KeptParts<dyn Transport>>>,
    reported: bool,
}

pub(super) struct Service {
    door: Door<dyn Transport>,
    root: PathBuf,
    files: Mutex<FileCache>,
    writer: Box<dyn KeptPartFileService>,
    counts: Mutex<CountCache>,
    refresh: Notify,
    work: Mutex<BTreeMap<FileKey, Work>>,
    slot: tokio::sync::Mutex<()>,
    stopped: watch::Sender<bool>,
}

impl Runner {
    pub(super) fn serves_kept_parts(&self, harness: &str) -> bool {
        self.mode == RunnerMode::Managed
            && self.kept_parts.get().is_some()
            && crate::agent_streams::streams_harness(harness)
    }

    pub fn start_kept_parts(
        &self,
        root: &Path,
        door: Door<dyn Transport>,
        writer: Box<dyn KeptPartFileService>,
    ) {
        assert!(self.mode == RunnerMode::Managed);
        let service = Arc::new(Service {
            door,
            root: root.to_owned(),
            files: Mutex::default(),
            writer,
            counts: Mutex::default(),
            refresh: Notify::new(),
            work: Mutex::default(),
            slot: tokio::sync::Mutex::new(()),
            stopped: watch::Sender::new(false),
        });
        assert!(self.kept_parts.set(service.clone()).is_ok());
        tokio::spawn(service.follow());
    }

    pub fn stop_kept_parts(&self) {
        if let Some(service) = self.kept_parts.get() {
            service.stopped.send_replace(true);
            if let Some(files) = &service.files.lock().unwrap().opened {
                files.stop();
            }
        }
    }

    pub(super) fn kept_part_count(&self, reference: &str, lifetime: &str) -> u64 {
        self.kept_parts
            .get()
            .map_or(0, |service| service.count(reference, lifetime))
    }

    pub(super) async fn kept_part_op(
        &self,
        binding: &Binding,
        method: &str,
        params: &Value,
    ) -> Result<String, Refusal> {
        let reference = binding.session_ref();
        // Capture the same lifetime that supplied the admission facts.
        let guard = match &reference {
            Ok(reference) => Some(self.lock(reference).await),
            Err(_) => None,
        };
        self.admit_session(binding, ops::SESSION_READ)?;
        let reference = reference?;
        let session = self.unobserved_readable_snapshot(&reference);
        drop(guard);
        let files = self
            .kept_parts
            .get()
            .expect("only a wired runner serves kept parts");
        let answer = match method {
            ops::SESSION_KEPT_PARTS => {
                let _: KeptPartsRequest = super::decode_strict(params, &[])?;
                let parts = if let Some(session) = session? {
                    let lifetime = session.incarnation();
                    let answer = files.parts(&reference, &lifetime).await;
                    self.check_kept_part_lifetime(&reference, &lifetime, None)?;
                    answer?
                } else {
                    Vec::new()
                };
                json!(KeptPartsReply::new(parts))
            }
            ops::SESSION_KEPT_PART_FILE => {
                let request: KeptPartRequest = super::decode_strict(params, &["part"])?;
                let session = file_session(session, &request.part)?;
                let part = &request.part;
                let reply = files.file(self, &reference, &session, part).await;
                self.check_kept_part_lifetime(&reference, &session.incarnation(), Some(part))?;
                json!(reply?)
            }
            ops::SESSION_KEPT_PART_READ => {
                let request: KeptPartReadRequest =
                    super::decode_strict(params, &["part", "sha256", "offset", "length"])?;
                request.check(u64::MAX).map_err(Refusal::invalid)?;
                let lifetime = file_session(session, &request.part)?.incarnation();
                let reply = files.read(&reference, &lifetime, &request).await;
                self.check_kept_part_lifetime(&reference, &lifetime, Some(&request.part))?;
                json!(reply?)
            }
            ops::SESSION_KEPT_PART_DROP => {
                let session = session?;
                if !binding.person_app && !session.as_ref().is_some_and(|s| s.owner.admits(binding))
                {
                    return Err(Refusal::not_owner(None));
                }
                let request: KeptPartRequest = super::decode_strict(params, &["part"])?;
                let dropped = if let Some(session) = session {
                    let lifetime = session.incarnation();
                    let answer = files
                        .drop_part(self, &reference, &lifetime, &request.part)
                        .await;
                    self.check_kept_part_lifetime(&reference, &lifetime, Some(&request.part))?;
                    answer?
                } else {
                    KeptPartDropReply::new(false)
                };
                json!(dropped)
            }
            _ => unreachable!("only kept-part operations dispatch here"),
        };
        Ok(answer.to_string())
    }

    fn check_kept_part_lifetime(
        &self,
        reference: &str,
        lifetime: &str,
        part: Option<&str>,
    ) -> Result<(), Refusal> {
        match self.unobserved_readable_snapshot(reference) {
            Ok(Some(session)) if session.incarnation() == lifetime => Ok(()),
            Err(why) if !session_gone(&why) => Err(why),
            _ => Err(part.map_or_else(
                || {
                    Refusal::new(
                        errors::KEPT_PART_GONE,
                        "the earlier parts are no longer available",
                        None,
                    )
                },
                gone,
            )),
        }
    }
}

fn file_session(
    session: Result<Option<SessionRecord>, Refusal>,
    part: &str,
) -> Result<SessionRecord, Refusal> {
    match session {
        Ok(Some(session)) => Ok(session),
        Err(why) if !session_gone(&why) => Err(why),
        _ => Err(gone(part)),
    }
}

fn session_gone(why: &Refusal) -> bool {
    matches!(why.code.as_str(), errors::EXPIRED | errors::UNKNOWN_SESSION)
}

pub(super) fn describe(description: &mut Value) {
    description["capabilities"]
        .as_array_mut()
        .expect("describe capabilities")
        .push(json!(groups::KEPT_PARTS));
    description["majors"][0]["ops"]
        .as_array_mut()
        .expect("describe operations")
        .extend(OPS.iter().map(|op| json!(op)));
}

impl Service {
    fn files(&self) -> Result<Arc<KeptParts<dyn Transport>>, Refusal> {
        let mut cache = self.files.lock().unwrap();
        if *self.stopped.borrow() {
            return Err(Refusal::transient("the earlier-part file service stopped"));
        }
        if let Some(files) = &cache.opened {
            return Ok(files.clone());
        }
        match KeptParts::open(&self.root, self.door.clone()) {
            Ok(files) => Ok(cache.opened.insert(Arc::new(files)).clone()),
            Err(error) => {
                if !cache.reported {
                    cache.reported = true;
                    let code = match error.kind() {
                        std::io::ErrorKind::PermissionDenied => "permission_denied",
                        _ => "unavailable",
                    };
                    tracing::warn!(target: "agent_streams", code, "earlier-part file cache unavailable");
                }
                Err(Refusal::transient(
                    "the earlier-part file cache is unavailable",
                ))
            }
        }
    }

    fn count(&self, reference: &str, lifetime: &str) -> u64 {
        let capability = self.door.fragment_capability();
        let counts = self.counts.lock().unwrap();
        let Some(by_container) = counts
            .listed
            .as_ref()
            .filter(|(seen, _)| *seen == capability)
            .and_then(|(_, by_lifetime)| by_lifetime.get(lifetime))
        else {
            return 0;
        };
        match (
            by_container.get(reference),
            by_container.get(&container_ref(reference)),
        ) {
            (Some(current), Some(legacy)) => current.union(legacy).count() as u64,
            (Some(parts), None) | (None, Some(parts)) => parts.len() as u64,
            (None, None) => 0,
        }
    }

    async fn follow(self: Arc<Self>) {
        let mut stop = self.stopped.subscribe();
        tokio::select! {
            _ = stop.wait_for(|stopped| *stopped) => {},
            () = self.follow_counts() => {},
        }
    }

    async fn follow_counts(&self) {
        loop {
            let capability = self.door.fragment_capability();
            let before = {
                let mut counts = self.counts.lock().unwrap();
                if counts
                    .listed
                    .as_ref()
                    .is_some_and(|(seen, _)| *seen != capability)
                {
                    counts.listed = None;
                }
                counts.drops
            };
            let mut next_scan = None;
            if let FragmentCapability::Provided(engram) = &capability {
                let mut counts = Containers::new();
                let listed = tokio::select! {
                    () = self.door.fragment_capability_changed(&capability) => continue,
                    result = self.scan(engram, |row| {
                        if let Some(lifetime) = row.lifetime {
                            counts.entry(lifetime).or_default().entry(row.session_ref).or_default().insert(row.part);
                        }
                    }) => result,
                };
                next_scan = Some(if listed.is_ok() {
                    REFRESH_COUNTS
                } else {
                    LIST_AGAIN
                });
                if listed.is_ok() {
                    let mut cache = self.counts.lock().unwrap();
                    // A scan started before a drop must not put the removed part back.
                    if before == cache.drops {
                        cache.listed = Some((capability.clone(), counts));
                    }
                }
            }
            tokio::select! {
                () = self.door.fragment_capability_changed(&capability) => {},
                () = self.refresh.notified() => {},
                () = tokio::time::sleep(next_scan.unwrap_or_default()), if next_scan.is_some() => {},
            }
        }
    }

    fn engram(&self) -> Result<Option<SpawnIdentity>, Refusal> {
        match self.door.fragment_capability() {
            FragmentCapability::Absent => Ok(None),
            FragmentCapability::Unknown => {
                Err(Refusal::transient("Backup and Restore is not ready"))
            }
            FragmentCapability::Provided(engram) => Ok(Some(engram)),
        }
    }

    async fn scan(
        &self,
        engram: &SpawnIdentity,
        mut visit: impl FnMut(Fragment),
    ) -> Result<(), Refusal> {
        let mut after = Value::Null;
        let mut seen = BTreeSet::new();
        loop {
            let page = self
                .door
                .fragments(engram, after)
                .await
                .map_err(|_| Refusal::transient("could not list the earlier parts"))?;
            for row in page.rows {
                visit(row);
            }
            after = page.next_after;
            if after.is_null() {
                return Ok(());
            }
            if !seen.insert(after.to_string()) {
                return Err(Refusal::transient(
                    "Backup and Restore repeated a listing cursor",
                ));
            }
        }
    }

    async fn list(
        &self,
        engram: &SpawnIdentity,
        reference: &str,
        lifetime: &str,
    ) -> Result<Vec<Fragment>, Refusal> {
        let legacy = container_ref(reference);
        let mut rows = Vec::new();
        self.scan(engram, |row| {
            if row.lifetime.as_deref() == Some(lifetime)
                && (row.session_ref == reference || row.session_ref == legacy)
            {
                rows.push(row);
            }
        })
        .await?;
        Ok(rows)
    }

    async fn parts(&self, reference: &str, lifetime: &str) -> Result<Vec<KeptPart>, Refusal> {
        let Some(engram) = self.engram()? else {
            return Ok(Vec::new());
        };
        let mut rows = self.list(&engram, reference, lifetime).await?;
        // Prefer the current container when a part is present under both names.
        rows.sort_by_key(|row| row.session_ref != reference);
        let mut seen = BTreeSet::new();
        let mut parts = Vec::new();
        for row in rows {
            if seen.insert(row.part.clone()) {
                let bytes = row.end - row.start;
                let since = row.held_since_ms.unwrap_or_default();
                let part = match row.readable.refusal() {
                    Some(code) => KeptPart::unreadable(row.part, bytes, since, code),
                    None => KeptPart::readable(row.part, bytes, since),
                };
                parts.push(part);
            }
        }
        parts.sort_by(|a, b| (a.kept_since_ms, &a.part).cmp(&(b.kept_since_ms, &b.part)));
        if parts.len() as u64 != self.count(reference, lifetime) {
            self.refresh.notify_one();
        }
        Ok(parts)
    }

    async fn part(
        &self,
        engram: &SpawnIdentity,
        reference: &str,
        lifetime: &str,
        part: &str,
    ) -> Result<Fragment, Refusal> {
        let row = self
            .list(engram, reference, lifetime)
            .await?
            .into_iter()
            .filter(|row| row.part == part)
            .min_by_key(|row| row.session_ref != reference);
        if let Some(row) = row {
            return Ok(row);
        }
        self.invalidate_files(reference, part, lifetime)?;
        Err(gone(part))
    }

    fn existing_work(&self, key: &FileKey) -> Option<Result<KeptPartFileReply, Refusal>> {
        existing_work(&mut self.work.lock().unwrap(), key)
    }

    async fn file(
        self: &Arc<Self>,
        runner: &Runner,
        reference: &str,
        session: &SessionRecord,
        part: &str,
    ) -> Result<KeptPartFileReply, Refusal> {
        let lifetime = session.incarnation();
        let key = (reference.to_owned(), part.to_owned(), lifetime.clone());
        if let Some(result) = self.existing_work(&key) {
            return result;
        }
        let engram = self.engram()?.ok_or_else(|| gone(part))?;
        let row = self.part(&engram, reference, &lifetime, part).await?;
        if let Some(code) = row.readable.refusal() {
            return Err(refusal(kept_parts::unreadable(code), &key.1));
        }
        let mut work = self.work.lock().unwrap();
        if let Some(result) = existing_work(&mut work, &key) {
            return result;
        }
        if let Some(saved) = self
            .files()?
            .prepared(&row)
            .map_err(|why| refusal(why, &key.1))?
        {
            return Ok(KeptPartFileReply::Ready {
                size: saved.size,
                sha256: saved.sha256,
                name: saved.name,
            });
        }
        let sealed_prefix = runner.depends_on_sealed(reference)?;
        let (source, native) = session
            .content
            .as_ref()
            .and_then(Source::of)
            .ok_or_else(|| Refusal::transient("the part's native session is not available"))?;
        let head = Head {
            session_ref: reference.into(),
            harness: session.harness.clone(),
            native,
            source,
            project_root: session.project_root.clone(),
            last_activity: session.last_activity,
        };
        work.insert(key.clone(), Work::InProgress);
        let service = self.clone();
        tokio::spawn(service.make(
            runner.self_ref.clone(),
            key,
            head,
            row.session_ref,
            sealed_prefix,
            engram,
        ));
        Ok(preparing())
    }

    async fn make(
        self: Arc<Self>,
        runner: Weak<Runner>,
        key: FileKey,
        head: Head,
        container: String,
        sealed_prefix: bool,
        engram: SpawnIdentity,
    ) {
        let mut stop = self.stopped.subscribe();
        let save = async {
            let _slot = self.slot.lock().await;
            if !matches!(self.work.lock().unwrap().get(&key), Some(Work::InProgress)) {
                return Ok(());
            }
            // Engram may not have received this computer's deletion yet.
            let runner = runner.upgrade().ok_or_else(|| gone(&key.1))?;
            runner.check_kept_part_lifetime(&key.0, &key.2, Some(&key.1))?;
            let files = self.files()?;
            let part = HeldPart {
                engram: &engram,
                container: &container,
                part: &key.1,
                lifetime: &key.2,
            };
            let result = self.writer.save(&files, head, part, sealed_prefix).await;
            let still_exists = runner.check_kept_part_lifetime(&key.0, &key.2, Some(&key.1));
            if still_exists.is_err() {
                self.invalidate_files(&key.0, &key.1, &key.2)?;
            }
            still_exists?;
            result.map(|_| ()).map_err(|why| refusal(why, &key.1))
        };
        let result = tokio::select! {
            biased;
            _ = stop.wait_for(|stopped| *stopped) => return,
            result = save => result,
        };
        let mut work = self.work.lock().unwrap();
        if matches!(work.get(&key), Some(Work::InProgress)) {
            match result {
                Ok(()) => {
                    work.remove(&key);
                }
                Err(refusal) => {
                    work.insert(key, Work::Failed(refusal));
                }
            }
        }
    }

    async fn read(
        &self,
        reference: &str,
        lifetime: &str,
        request: &KeptPartReadRequest,
    ) -> Result<KeptPartReadReply, Refusal> {
        let engram = self.engram()?.ok_or_else(|| gone(&request.part))?;
        let row = self
            .part(&engram, reference, lifetime, &request.part)
            .await?;
        let mut bytes = vec![0; request.length as usize];
        let (count, size) =
            match self
                .files()?
                .read_page(&row, &request.sha256, request.offset, &mut bytes)
            {
                Ok(page) => page,
                Err(why) if why.code == errors::KEPT_PART_NOT_READY => {
                    // A drop can invalidate the file between the listing and the read.
                    self.part(&engram, reference, lifetime, &request.part)
                        .await?;
                    return Err(refusal(why, &request.part));
                }
                Err(why) => return Err(refusal(why, &request.part)),
            };
        Ok(KeptPartReadReply::new(
            STANDARD.encode(&bytes[..count]),
            size,
        ))
    }

    async fn drop_part(
        &self,
        runner: &Runner,
        reference: &str,
        lifetime: &str,
        part: &str,
    ) -> Result<KeptPartDropReply, Refusal> {
        let Some(engram) = self.engram()? else {
            return Ok(KeptPartDropReply::new(false));
        };
        let rows = self.list(&engram, reference, lifetime).await?;
        let containers: BTreeSet<_> = rows
            .into_iter()
            .filter(|row| row.part == part)
            .map(|row| row.session_ref)
            .collect();
        let mut dropped = false;
        for container in containers {
            runner.check_kept_part_lifetime(reference, lifetime, Some(part))?;
            let files = self.files.lock().unwrap().opened.clone();
            let result = if let Some(files) = files {
                files
                    .drop_part(HeldPart {
                        engram: &engram,
                        container: &container,
                        part,
                        lifetime,
                    })
                    .await
            } else {
                self.door.fragment_drop(&engram, &container, part).await
            };
            match result {
                Ok(answer) => dropped |= answer,
                Err(why) if why.code == "fragment_gone" => {}
                Err(why) => return Err(refusal(why, part)),
            }
        }
        self.invalidate_files(reference, part, lifetime)?;
        let key = (reference.into(), part.into(), lifetime.into());
        let mut work = self.work.lock().unwrap();
        if let Some(state) = work.get_mut(&key) {
            *state = Work::Failed(gone(part));
        }
        let mut counts = self.counts.lock().unwrap();
        counts.drops = counts.drops.wrapping_add(1);
        if let Some(containers) = counts
            .listed
            .as_mut()
            .and_then(|(_, by_lifetime)| by_lifetime.get_mut(lifetime))
        {
            for container in [reference, container_ref(reference).as_str()] {
                if let Some(parts) = containers.get_mut(container) {
                    parts.remove(part);
                }
            }
        }
        self.refresh.notify_one();
        Ok(KeptPartDropReply::new(dropped))
    }

    fn invalidate_files(&self, reference: &str, part: &str, lifetime: &str) -> Result<(), Refusal> {
        if let Some(files) = &self.files.lock().unwrap().opened {
            for container in [reference, container_ref(reference).as_str()] {
                files
                    .invalidate(container, part, lifetime)
                    .map_err(|why| refusal(why, part))?;
            }
        }
        Ok(())
    }
}

fn existing_work(
    work: &mut BTreeMap<FileKey, Work>,
    key: &FileKey,
) -> Option<Result<KeptPartFileReply, Refusal>> {
    match work.get(key)? {
        Work::InProgress => Some(Ok(preparing())),
        Work::Failed(_) => match work.remove(key) {
            Some(Work::Failed(why)) => Some(Err(why)),
            _ => unreachable!("removed the failure while holding the work lock"),
        },
    }
}

fn preparing() -> KeptPartFileReply {
    KeptPartFileReply::Preparing {
        retry_after_ms: RETRY_MS,
    }
}

fn gone(part: &str) -> Refusal {
    Refusal::new(
        errors::KEPT_PART_GONE,
        "the earlier part is no longer available",
        Some(json!({"part":part})),
    )
}

fn refusal(why: DoorError, part: &str) -> Refusal {
    match why.code.as_str() {
        "fragment_gone" => gone(part),
        errors::KEPT_PART_UNREADABLE => {
            Refusal::new(errors::KEPT_PART_UNREADABLE, &why.message, why.detail)
        }
        errors::KEPT_PART_NOT_READY => Refusal::new(
            errors::KEPT_PART_NOT_READY,
            &why.message,
            Some(json!({"retry_after_ms": RETRY_MS})),
        ),
        errors::KEPT_PART_CHANGED => Refusal::new(
            errors::KEPT_PART_CHANGED,
            &why.message,
            Some(json!({"part": part})),
        ),
        "offset_out_of_range" => Refusal::invalid("offset"),
        "storage_full" => {
            let detail = why.detail.unwrap_or_default();
            Refusal::new(
                errors::KEPT_PART_NO_SPACE,
                &why.message,
                Some(json!({
                    "needed_bytes": detail["needed_bytes"].as_u64().unwrap_or_default(),
                    "free_bytes": detail["available_bytes"].as_u64().unwrap_or_default(),
                })),
            )
        }
        _ => Refusal::transient("could not read or save the earlier part"),
    }
}
