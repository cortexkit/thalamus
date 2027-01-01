//! Session-bound uploads and digest reads. Upload ownership is independent of
//! content hashes: bytes become readable only through the bound session's history.
use super::*;
use crate::management::OpenModel;
use base64::{engine::general_purpose::STANDARD, Engine};
use cortexkit_role_llm_runner::attachments as wire;
use cortexkit_role_llm_runner::read::HeadInput;
use thalamus_harness_archive::MediumBytes;

pub(super) mod harness_copy;
use super::store::uploads::Place;

/// How long a host's answer about which attachments a model accepts is used before the host is
/// asked again. A model list changes while a chat lives.
const MODEL_INPUT_MS: u64 = 300_000;

/// How often one `session.media_read` tries to answer while the session keeps changing
/// during its reads of the host. After the last try the caller is told to ask again.
const MEDIA_PASSES: usize = 3;

fn input_key(session: &SessionRecord, host: &SessionHandle, model: &OpenModel) -> String {
    format!(
        "{}\n{:?}\n{}\n{}",
        session.key, host.id, model.provider, model.id
    )
}

fn refused(code: &str) -> Refusal {
    Refusal::new(code, code, None)
}

pub(super) fn upload_ids(object: &Map<String, Value>) -> Result<Vec<String>, Refusal> {
    let parts: Vec<wire::ContentPart> = match object.get("content") {
        None => return Ok(Vec::new()),
        Some(value) => {
            serde_json::from_value(value.clone()).map_err(|_| Refusal::invalid("content"))?
        }
    };
    Ok(parts
        .iter()
        .map(|part| part.upload_id().to_owned())
        .collect())
}

impl Runner {
    /// The files the send behind delivery `delivery_id` attached, in order: each upload's
    /// type and bytes. A host that posts the files itself (OpenCode 2) reads them here.
    pub fn delivery_uploads(
        &self,
        delivery_id: &str,
    ) -> Result<Vec<(String, Vec<u8>)>, crate::Error> {
        self.store.delivery_uploads(delivery_id)
    }

    /// The type of each file the send behind delivery `delivery_id` attached, in order,
    /// without their bytes: what a host that finds a delivery by the files it carried
    /// (Claude Code, for a send of files alone) looks for.
    pub fn delivery_upload_types(&self, delivery_id: &str) -> Result<Vec<String>, crate::Error> {
        self.store.delivery_upload_types(delivery_id)
    }
}

impl Runner {
    fn upload_session(&self, binding: &Binding) -> Result<SessionRecord, Refusal> {
        let key = binding.session_ref()?;
        let session = self
            .session(&key)?
            .ok_or_else(|| refused(errors::UNKNOWN_SESSION))?;
        if let Some(at) = session.expired_at.or_else(|| self.expiry(&key, &session)) {
            return Err(Refusal::expired(at));
        }
        let sender = delivery::sender(binding)?;
        if !session.owner.admits(binding)
            && delivery::sender_grant(&session.senders, &sender).is_none()
        {
            return Err(Refusal::not_owner(Some(&session.owner)));
        }
        Ok(session)
    }

    pub(super) async fn upload(
        &self,
        binding: &Binding,
        method: &str,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let key = binding.session_ref()?;
        let mut _guard = Some(self.lock(&key).await);
        let session = self.upload_session(binding)?;
        if method == ops::SESSION_UPLOAD_BEGIN {
            let request: wire::UploadBeginRequest =
                decode_strict(params, &["mime", "bytes", "sha256"])?;
            request.check().map_err(Refusal::invalid)?;
            if !self.host_for(&session)?.accepts_upload(&request.mime) {
                return Err(refused(errors::MEDIA_UNSUPPORTED));
            }
            let id = uuid::Uuid::new_v4().to_string();
            if !self
                .store
                .write(&key, |tx| tx.reserve_upload(&id, &request, self.now()))?
            {
                let mut error = refused("upload_quota_exceeded");
                error.message =
                    "This session is limited to 2,000 uploads and 1 GiB of upload data in 30 days."
                        .into();
                return Err(error);
            }
            return Ok(json!(wire::UploadBeginReply::new(id)));
        }
        let id = params
            .get("upload_id")
            .and_then(Value::as_str)
            .ok_or_else(|| Refusal::invalid("upload_id"))?;
        let upload = self.store.snapshot(&key, |tx| tx.upload(id))?;
        if method == ops::SESSION_UPLOAD_STATUS {
            let _: wire::UploadStatusRequest = decode_strict(params, &["upload_id"])?;
            return Ok(json!(match upload {
                Some(u) if u.place == Place::Lost => wire::UploadStatusReply::new("gone", 0),
                Some(u) => wire::UploadStatusReply::new(
                    if u.committed_at.is_some() {
                        "committed"
                    } else {
                        "open"
                    },
                    u.received
                ),
                None => wire::UploadStatusReply::new("gone", 0),
            }));
        }
        let upload = upload.ok_or_else(|| refused(errors::UNKNOWN_UPLOAD))?;
        if upload.place == Place::Lost {
            return Err(refused(errors::UPLOAD_GONE));
        }
        if method == ops::SESSION_UPLOAD_APPEND {
            let request: wire::UploadAppendRequest =
                decode_strict(params, &["upload_id", "offset", "data"])?;
            if upload.committed_at.is_some() {
                return Err(Refusal::invalid("upload_id"));
            }
            let bytes = STANDARD
                .decode(request.data)
                .map_err(|_| Refusal::invalid("data"))?;
            wire::check_append(upload.received, upload.size, request.offset, bytes.len()).map_err(
                |code| {
                    let mut error = refused(code);
                    if code == errors::UPLOAD_OFFSET_MISMATCH {
                        error.detail = Some(json!({"received":upload.received}));
                    }
                    error
                },
            )?;
            let mut digest = digest_state(&upload)?;
            digest.update(&bytes);
            let digest = digest
                .save()
                .map_err(|_| Refusal::transient("the upload's digest state is unreadable"))?;
            self.store.write(&key, |tx| {
                tx.append_upload_chunk(id, request.offset, &bytes, &digest)
            })?;
            return Ok(json!(wire::UploadAppendReply::new(
                upload.received + bytes.len() as u64
            )));
        }
        let _: wire::UploadCommitRequest = decode_strict(params, &["upload_id"])?;
        if upload.committed_at.is_none() {
            // The accepted bytes were hashed as they arrived, so commit checks the
            // declared size and digest without reading the bytes back.
            if upload.received != upload.size {
                return Err(refused(errors::UPLOAD_SIZE_MISMATCH));
            }
            if digest_state(&upload)?.hex() != upload.sha256 {
                return Err(refused(errors::UPLOAD_SHA256_MISMATCH));
            }
            self.store
                .write(&key, |tx| tx.commit_upload(id, self.now()))?;
        }
        Ok(json!(wire::UploadCommitReply::new(
            "committed",
            &upload.sha256,
            &upload.mime,
            upload.size
        )))
    }

    pub(super) async fn model_input_cached(
        &self,
        session: &SessionRecord,
        model: Option<&OpenModel>,
    ) -> Result<HeadInput, Refusal> {
        let (Some(host), Some(model)) = (&session.host, model) else {
            return Ok(HeadInput::new("unknown"));
        };
        let key = input_key(session, host, model);
        if let Some(input) = self.lookup_model_input(&key) {
            return Ok(input);
        }
        if super::recovery_reads::local_only() {
            return Ok(HeadInput::new("unknown"));
        }
        match self
            .host_for(session)?
            .model_input(&session.key, &host.id, model)
            .await
        {
            Ok(input) => {
                self.remember_model_input(key, &input);
                Ok(input)
            }
            Err(_) => Ok(HeadInput::new("unknown")),
        }
    }

    /// Keep what a host says about a model for [`MODEL_INPUT_MS`]. An `unknown` is asked for
    /// again: the host didn't have its model list yet.
    fn remember_model_input(&self, key: String, input: &HeadInput) {
        let now = self.now();
        let mut kept = self.model_inputs.lock().unwrap_or_else(|p| p.into_inner());
        kept.retain(|_, (_, until)| now < *until);
        if input.attachments != "unknown" {
            kept.insert(key, (input.clone(), now.saturating_add(MODEL_INPUT_MS)));
        }
    }

    fn lookup_model_input(&self, key: &str) -> Option<HeadInput> {
        let kept = self.model_inputs.lock().unwrap_or_else(|p| p.into_inner());
        let (input, until) = kept.get(key)?;
        (self.now() < *until).then(|| input.clone())
    }

    pub(super) fn local_model_input(&self, session: &SessionRecord) -> HeadInput {
        session
            .host
            .as_ref()
            .zip(session.host_model.as_ref())
            .and_then(|(host, model)| self.lookup_model_input(&input_key(session, host, model)))
            .unwrap_or_else(|| HeadInput::new("unknown"))
    }

    /// Check references in the runner's store without waking a host for a send
    /// whose upload is unknown, gone, or still being written. Answers each upload's MIME
    /// type and size, for the model and host size checks made once the send is prepared.
    pub(super) fn send_uploads(
        &self,
        key: &str,
        has_session: bool,
        object: &Map<String, Value>,
    ) -> Result<Vec<(String, u64)>, Refusal> {
        let ids = upload_ids(object)?;
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        if !has_session {
            return Err(refused(errors::UNKNOWN_UPLOAD));
        }
        self.upload_facts(key, &ids)
    }

    pub(super) fn upload_facts(
        &self,
        key: &str,
        ids: &[String],
    ) -> Result<Vec<(String, u64)>, Refusal> {
        let mut uploads = Vec::with_capacity(ids.len());
        for id in ids {
            let upload = self
                .store
                .snapshot(key, |tx| tx.upload(id))?
                .ok_or_else(|| refused(errors::UNKNOWN_UPLOAD))?;
            if upload.place == Place::Lost {
                return Err(refused(errors::UPLOAD_GONE));
            }
            if upload.committed_at.is_none() {
                return Err(refused(errors::UPLOAD_NOT_COMMITTED));
            }
            uploads.push((upload.mime, upload.size));
        }
        Ok(uploads)
    }

    pub async fn media_read(&self, binding: &Binding, params: &Value) -> Result<Value, Refusal> {
        let request: wire::MediaReadRequest =
            decode_strict(params, &["sha256", "offset", "length"])?;
        request.check(u64::MAX).map_err(Refusal::invalid)?;
        let key = binding.session_ref()?;
        let mut guard = Some(self.lock(&key).await);
        self.observe_locked(&key, &mut guard).await;
        let mut passes = 1;
        loop {
            match self.media_read_pass(&key, &request, &mut guard).await {
                // The picture's message may have been cut or replaced while the host was
                // read without the lock. A pass writes nothing, so it can start again from
                // the history as it is now.
                Err(refusal)
                    if super::io_phase::stale_refusal(&refusal) && passes < MEDIA_PASSES =>
                {
                    passes += 1;
                }
                answer => return answer,
            }
        }
    }

    /// One try of [`Self::media_read`] under the session's lock in `guard`, which
    /// [`Self::harness_media`] releases while the host is read.
    async fn media_read_pass(
        &self,
        key: &str,
        request: &wire::MediaReadRequest,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<Value, Refusal> {
        let session = self
            .readable_snapshot(key)
            .map_err(|refusal| {
                if refusal.code == errors::UNKNOWN_SESSION {
                    refused(errors::UNKNOWN_MEDIA)
                } else {
                    refusal
                }
            })?
            .ok_or_else(|| refused(errors::UNKNOWN_MEDIA))?;
        // Message media digests are in the media index, recorded with each message's
        // descriptor record (at intake, or for an older entry when a read backfills its
        // record); upload digests were accumulated as the bytes arrived. A read looks
        // the digest up, then reads one stored data URL or the upload chunks that
        // overlap the requested range, and hashes nothing.
        let (source, mime, size) = match self.media_source(key, &session, &request.sha256) {
            Err(unknown) if unknown.code == errors::UNKNOWN_MEDIA => {
                drop(guard.take());
                return self
                    .closed_media_read(key, &session, request, unknown)
                    .await;
            }
            source => source?,
        };
        request.check(size).map_err(Refusal::invalid)?;
        let mut reply = wire::MediaReadReply::new(size, mime);
        if request.length > 0 {
            let start = request.offset;
            let end = start.saturating_add(request.length).min(size);
            let bytes = self
                .media_bytes(key, &session, &request.sha256, source, start..end, guard)
                .await?;
            reply = reply.with_data(STANDARD.encode(bytes));
        }
        Ok(json!(reply))
    }

    /// [`Self::media_read`] of a picture or file that only a sealed message shows; `unknown`
    /// when none does.
    async fn closed_media_read(
        &self,
        key: &str,
        session: &SessionRecord,
        request: &wire::MediaReadRequest,
        unknown: Refusal,
    ) -> Result<Value, Refusal> {
        let first = self
            .store
            .snapshot(key, |tx| tx.window_first(&session.lineage))?;
        let Some(border) = self.border_of(key, first)? else {
            return Err(unknown);
        };
        let (mime, bytes) = self
            .closed_medium(key, &border, &request.sha256)
            .await?
            .ok_or(unknown)?;
        let size = bytes.len() as u64;
        request.check(size).map_err(Refusal::invalid)?;
        let mut reply = wire::MediaReadReply::new(size, mime);
        if request.length > 0 {
            let end = request.offset.saturating_add(request.length).min(size);
            let range = request.offset.min(end) as usize..end as usize;
            reply = reply.with_data(STANDARD.encode(&bytes[range]));
        }
        Ok(json!(reply))
    }

    fn media_source(
        &self,
        key: &str,
        session: &SessionRecord,
        sha256: &str,
    ) -> Result<(Source, String, u64), Refusal> {
        if let Some((mid, path, mime, size)) = self
            .store
            .snapshot(key, |tx| tx.indexed_media(&session.lineage, sha256))?
        {
            return Ok((Source::Stored { mid, path }, mime, size));
        }
        if let Some((mid, place, mime, size)) = self
            .store
            .snapshot(key, |tx| tx.step_picture_with(&session.lineage, sha256))?
        {
            return Ok((Source::Step { mid, place }, mime, size));
        }
        if let Some(original) = self.sent_upload(key, session, sha256)? {
            return Ok(original);
        }
        self.store
            .snapshot(key, |tx| tx.imported_media(&session.lineage, sha256))?
            .map(|(mime, size)| (Source::Imported, mime, size))
            .ok_or_else(|| refused(errors::UNKNOWN_MEDIA))
    }

    /// Resolve a byte-addressed attachment using the same index and original-upload
    /// sources as `session.media_read`, without taking the session's management lock. The
    /// bytes are [`MediumBytes::gone`] when the chat is known to have shown this medium and
    /// nobody has its bytes any more. A digest that the chat doesn't know, and bytes that
    /// can't be read at the moment, are refused.
    pub(super) async fn closed_media_bytes(
        &self,
        key: &str,
        session: &SessionRecord,
        sha256: &str,
    ) -> Result<(String, MediumBytes), Refusal> {
        let (source, mime, size) = self.media_source(key, session, sha256)?;
        let read = self
            .media_bytes(key, session, sha256, source, 0..size, &mut None)
            .await;
        let bytes = match read {
            Ok(bytes) => bytes,
            Err(unknown) if unknown.code == errors::UNKNOWN_MEDIA => {
                return Ok((mime, MediumBytes::gone(sha256, size)));
            }
            Err(refusal) => return Err(refusal),
        };
        if cortexkit_role_llm_runner::content_digest::sha256_hex(&bytes) != sha256 {
            return Err(Refusal::transient(
                "the stored media no longer matches its digest",
            ));
        }
        Ok((mime, bytes.into()))
    }

    /// The bytes `range` of the media at `source`. `guard` holds the session's lock, or
    /// nothing when the caller reads without it.
    async fn media_bytes(
        &self,
        key: &str,
        session: &SessionRecord,
        sha256: &str,
        source: Source,
        range: std::ops::Range<u64>,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<Vec<u8>, Refusal> {
        let (start, end) = (range.start, range.end);
        Ok(match source {
            Source::Stored { mid, path } => {
                let held = self
                    .store
                    .snapshot(key, |tx| tx.held_entry_value(&session.lineage, &mid, &path))?;
                let url = match held {
                    Some(value) => value,
                    None => {
                        self.harness_media(key, session, sha256, &mid, &path, guard)
                            .await?
                    }
                }
                .ok_or_else(|| refused(errors::UNKNOWN_MEDIA))?;
                data_url_range(&url, start, end)
                    .ok_or_else(|| Refusal::transient("stored media is not base64 data"))?
            }
            Source::Step { mid, place } => {
                let reader = self.store.snapshot(key, |tx| tx.content_reader())?;
                let digest = sha256.to_owned();
                let bytes = tokio::task::spawn_blocking(move || {
                    step_picture(reader.as_ref(), &mid, place, &digest)
                })
                .await
                .map_err(|error| Refusal::transient(&error.to_string()))?;
                match bytes.map_err(|error| Refusal::transient(&error))? {
                    Some(bytes) => bytes
                        .get(start.min(end) as usize..end as usize)
                        .map(<[u8]>::to_vec)
                        .ok_or_else(|| Refusal::invalid("offset"))?,
                    // The agent's copy of a person's picture is gone. The upload it was sent
                    // from lives as long as the message.
                    None => match self.sent_upload(key, session, sha256)? {
                        Some((Source::Upload { id }, ..)) => self
                            .store
                            .snapshot(key, |tx| tx.upload_range(&id, start, end))?,
                        _ => return Err(refused(errors::UNKNOWN_MEDIA)),
                    },
                }
            }
            Source::Upload { id } => self
                .store
                .snapshot(key, |tx| tx.upload_range(&id, start, end))?,
            Source::Imported => self.store.snapshot(key, |tx| {
                tx.imported_media_range(sha256, start, end.saturating_sub(start))
            })?,
        })
    }

    /// The value at `path` of message `mid`, whose body the harness holds: the body is read
    /// back with no store connection held, checked against its intake digest, and the one
    /// value is taken from it.
    ///
    /// The harness can take long to answer, so a session's lock in `guard` is released for
    /// the read. Unless the same message still holds the same media afterwards, the read is
    /// refused as stale ([`super::io_phase::stale_refusal`]): a picture that was cut from
    /// the history meanwhile must not be served. Other changes, such as the words a running
    /// reply adds, don't touch the picture and don't stop the read.
    async fn harness_media(
        &self,
        key: &str,
        session: &SessionRecord,
        sha256: &str,
        mid: &str,
        path: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<Option<String>, Refusal> {
        let body = self.store.entry_later(key, false, |tx| {
            tx.entry_index_by_mid(&session.lineage, mid)
        });
        let entry = if guard.is_some() {
            let place = || {
                self.store.snapshot(key, |tx| {
                    Ok((
                        tx.indexed_media(&session.lineage, sha256)?,
                        tx.line_digest(&session.lineage, mid)?,
                    ))
                })
            };
            let before = place()?;
            let read = self.session_io_host(key, guard, body).await?;
            // Compared before the read's own error is looked at: a message replaced
            // meanwhile also fails its digest check, and the next pass can find the new one.
            if place()? != before {
                return Err((Box::new(super::io_phase::Stale) as crate::Error).into());
            }
            read?
        } else {
            body.await?
        };
        let Some(entry) = entry else {
            return Ok(None);
        };
        Ok(self
            .store
            .snapshot(key, |tx| tx.json_value(&entry.raw, path))?)
    }

    /// An upload with digest `sha256` that a send named, while the message that send
    /// delivered is in the current lineage.
    ///
    /// The stored message can hold other bytes than the upload: a host may re-encode an
    /// image it finds too large before saving it. The message still
    /// references the upload its send named, so the upload's own digest stays readable
    /// exactly as long as that message is in this session's history.
    fn sent_upload(
        &self,
        key: &str,
        session: &SessionRecord,
        sha256: &str,
    ) -> Result<Option<(Source, String, u64)>, Refusal> {
        let candidates = self
            .store
            .snapshot(key, |tx| tx.sent_uploads_with_digest(sha256))?;
        for (id, delivery_id) in candidates {
            let message = self
                .receipts
                .record(&DeliveryId(delivery_id))
                .ok()
                .flatten()
                .and_then(|receipt| receipt.host_metadata)
                .map(|ids| ids.message_id.0);
            let Some(message) = message else {
                continue;
            };
            let held = self
                .store
                .snapshot(key, |tx| tx.entry_ordinal(&session.lineage, &message))?
                .is_some();
            if !held {
                continue;
            }
            if let Some(upload) = self.store.snapshot(key, |tx| tx.upload(&id))? {
                if upload.committed_at.is_some() && upload.place == Place::Here {
                    return Ok(Some((Source::Upload { id }, upload.mime, upload.size)));
                }
            }
        }
        Ok(None)
    }
}

/// Where a media read's bytes are kept.
enum Source {
    /// A payload of a stored message, by message id and JSON path.
    Stored { mid: String, path: String },
    /// A picture that Antigravity's agent keeps with step `mid`, at `place` among them.
    Step { mid: String, place: usize },
    /// The chunks of a committed upload.
    Upload { id: String },
    /// An original upload retained with the moved history, not a local send upload.
    Imported,
}

/// The bytes of the picture at `place` of step `mid`, if they are still the ones the runner
/// took in. The agent keeps some in files of its own, which can go or change: `None` then. An
/// error means that they can't be read at the moment.
pub fn step_picture(
    reader: &dyn super::store::harness_content::HarnessContent,
    mid: &str,
    place: usize,
    sha256: &str,
) -> Result<Option<Vec<u8>>, String> {
    let lost = |why: &str| {
        tracing::warn!(target: "runner", mid, place, why, "a picture of the chat can't be read any more");
    };
    match reader.step_picture(mid, place) {
        Ok(Some(bytes)) => {
            if cortexkit_role_llm_runner::content_digest::sha256_hex(&bytes) == sha256 {
                return Ok(Some(bytes));
            }
            lost("its bytes changed");
        }
        Ok(None) => lost("its bytes are gone"),
        Err(error) => {
            lost(&error);
            return Err(error);
        }
    }
    Ok(None)
}

/// The decoded bytes `[start, end)` of a `data:<mime>;base64,<data>` URL, decoding only
/// the base64 groups that hold them: each full four-character group encodes three
/// bytes, and only a padded final group encodes fewer.
/// The bytes `[start, end)` of stored media: a base64 data URL (OpenCode 1), or bare
/// base64 (OpenCode 2's inline file `data`).
pub fn data_url_range(url: &str, start: u64, end: u64) -> Option<Vec<u8>> {
    let data = match url.strip_prefix("data:") {
        Some(rest) => rest.split_once(";base64,")?.1,
        None => url,
    };
    if end <= start {
        return Some(Vec::new());
    }
    let first = (start / 3 * 4) as usize;
    let last = (end.div_ceil(3) * 4).min(data.len() as u64) as usize;
    let decoded = STANDARD.decode(data.get(first..last)?).ok()?;
    let skip = (start % 3) as usize;
    let take = (end - start) as usize;
    decoded.get(skip..skip + take).map(<[u8]>::to_vec)
}

/// The SHA-256 state over an open upload's accepted bytes. Every upload this runner
/// begins stores one, and open uploads are dropped at startup, so an upload with no
/// state is refused as gone.
fn digest_state(
    upload: &super::store::uploads::Upload,
) -> Result<crate::stream_digest::State, Refusal> {
    upload
        .digest_state
        .as_deref()
        .ok_or_else(|| refused(errors::UPLOAD_GONE))
        .and_then(|state| {
            crate::stream_digest::State::load(state)
                .map_err(|_| Refusal::transient("the upload's digest state is unreadable"))
        })
}

/// The one file type OpenCode 2 sends to a model as text: a line naming the file, then the
/// file's own text, as a text part of the user's message (`textAttachment` in OpenCode
/// 2.2.3's `to-llm-message.ts`). Every model reads text, whatever other input kinds it
/// lists, so such a file needs none of them. Any other `text/*` type is sent as a file.
const OPENCODE2_TEXT_FILE: &str = "text/plain";

/// Whether the selected model, as `input` describes it, can be sent an upload of type
/// `mime` on `harness`. Refused `media_unsupported` when it can't.
pub fn check_model(input: &HeadInput, mime: &str, harness: &str) -> Result<(), Refusal> {
    if harness == crate::runner::host::OPENCODE2 && mime == OPENCODE2_TEXT_FILE {
        return Ok(());
    }
    let modality = if mime.starts_with("image/") {
        "image"
    } else if mime == "application/pdf" {
        "pdf"
    } else {
        "file"
    };
    if input.carries_attachments() == Some(false)
        || input
            .modalities
            .as_ref()
            .is_some_and(|m| !m.iter().any(|m| m == modality))
        || input
            .mime_types
            .as_ref()
            .is_some_and(|m| !m.iter().any(|m| m == mime))
    {
        return Err(refused(errors::MEDIA_UNSUPPORTED));
    }
    Ok(())
}

fn file(file: &Value) -> Option<(String, Vec<u8>)> {
    let (mime, bytes) = crate::runner::descriptor::data_url(file["url"].as_str()?)?;
    Some((file["mime"].as_str().unwrap_or(mime).to_owned(), bytes))
}
pub fn has_media_refs(message: &Value) -> bool {
    let opencode2_ref =
        |block: &Value| block["data"]["type"] == "media_ref" || block["uri"]["type"] == "media_ref";
    fn items(value: &Value) -> &[Value] {
        value.as_array().map_or(&[], Vec::as_slice)
    }
    if super::step_pictures::names_pictures(message) {
        return true;
    }
    // OpenCode 2 rows keep media in user files and tool result blocks.
    items(&message["files"]).iter().any(opencode2_ref)
        || items(&message["content"]).iter().any(|item| {
            item["type"] == "tool" && items(&item["state"]["content"]).iter().any(opencode2_ref)
        })
}

fn marker(attachment: &Value) -> Option<String> {
    let (mime, bytes) = file(attachment)?;
    Some(wire::marker(
        crate::runner::descriptor::media_kind(&mime),
        &mime,
        bytes.len() as u64,
        &cortexkit_role_llm_runner::content_digest::sha256_hex(&bytes),
        "not_requested",
    ))
}

/// Preserve the host's legacy message shape, replacing byte-backed files with
/// text rather than adding block kinds to readers that did not request media.
/// `harness` is the session's: an OpenCode 2 row keeps its media elsewhere than an
/// OpenCode 1 message ([`inline_opencode2`]).
pub fn inline(message: &Value, harness: &str) -> Option<Value> {
    if harness == crate::runner::host::OPENCODE2 {
        return inline_opencode2(message);
    }
    if harness == crate::runner::host::CLAUDE_CODE {
        return inline_anthropic(message);
    }
    if harness == crate::runner::host::ANTIGRAVITY {
        return super::step_pictures::without_pictures(message);
    }
    let mut result = message.clone();
    let mut changed = false;
    for part in items_mut(&mut result, "parts") {
        if part["type"] == "file" {
            if let Some(text) = marker(part) {
                let id = part.get("id").cloned();
                *part = json!({"type":"text","text":text});
                if let Some(id) = id {
                    part["id"] = id;
                }
                changed = true;
            }
        } else if part["type"] == "tool" {
            let mut texts = Vec::new();
            if let Some(output) = part["state"]["output"].as_str().filter(|s| !s.is_empty()) {
                texts.push(output.to_owned());
            }
            let markers: Vec<_> = part["state"]["attachments"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(marker)
                .collect();
            if !markers.is_empty() {
                if let Some(order) = part["state"]["metadata"]["media_order"].as_array() {
                    texts = order
                        .iter()
                        .filter_map(|value| {
                            value["text"].as_str().map(str::to_owned).or_else(|| {
                                value["attachment"]
                                    .as_u64()
                                    .and_then(|index| markers.get(index as usize).cloned())
                            })
                        })
                        .collect();
                } else {
                    texts.extend(markers);
                }
                part["state"]["output"] = json!(wire::join_tool_result(&texts));
                part["state"].as_object_mut().unwrap().remove("attachments");
                changed = true;
            }
        }
    }
    changed.then_some(result)
}

/// The items of `message`'s array member `key`, none when it has no such member. Indexing
/// a JSON object mutably with a missing key would add it as `null`, and the served row
/// must keep exactly the stored row's members.
fn items_mut<'a>(message: &'a mut Value, key: &str) -> impl Iterator<Item = &'a mut Value> {
    message
        .get_mut(key)
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
}

/// [`inline`] for an OpenCode 2 row. A user row's attached file that carries its bytes
/// becomes a text item holding its marker, in its place among the row's `files`. A tool
/// result with a byte-backed block becomes the one text block a text-only result is
/// stored as: its text blocks and its media blocks' markers, in stored order, joined.
/// The bytes are found where the OpenCode 2 entry codec finds them for descriptors.
fn inline_opencode2(message: &Value) -> Option<Value> {
    let marker = |block: &Value| {
        let (_, mime, bytes) = super::store::entry_codec::opencode2::inline_media(block)?;
        Some(wire::marker(
            crate::runner::descriptor::media_kind(&mime),
            &mime,
            bytes.len() as u64,
            &cortexkit_role_llm_runner::content_digest::sha256_hex(&bytes),
            "not_requested",
        ))
    };
    let mut result = message.clone();
    let mut changed = false;
    for file in items_mut(&mut result, "files") {
        if let Some(text) = marker(file) {
            *file = json!({"type":"text","text":text});
            changed = true;
        }
    }
    for item in items_mut(&mut result, "content") {
        if item["type"] != "tool" {
            continue;
        }
        let Some(blocks) = item["state"]["content"].as_array() else {
            continue;
        };
        let markers: Vec<Option<String>> = blocks.iter().map(marker).collect();
        if markers.iter().all(Option::is_none) {
            continue;
        }
        let texts: Vec<String> = blocks
            .iter()
            .zip(markers)
            .filter_map(|(block, marker)| {
                marker.or_else(|| {
                    (block["type"] == "text")
                        .then(|| block["text"].as_str().map(str::to_owned))
                        .flatten()
                })
            })
            .collect();
        item["state"]["content"] = json!([{"type":"text","text":wire::join_tool_result(&texts)}]);
        changed = true;
    }
    changed.then_some(result)
}

/// [`inline`] for a Claude Code message, a Messages API body: each image or document block
/// carrying its bytes among the message's blocks becomes a text block holding its marker,
/// in its place. A tool result holding such a block becomes the one text block a text-only
/// result is stored as: its text blocks and its media blocks' markers, in stored order,
/// joined, as OpenCode 2's tool results are ([`inline_opencode2`]). A block naming its file
/// by URL stays as stored, as does every other block.
fn inline_anthropic(message: &Value) -> Option<Value> {
    fn marker(block: &Value) -> Option<String> {
        if !matches!(block["type"].as_str(), Some("image" | "document"))
            || block["source"]["type"] != "base64"
        {
            return None;
        }
        let bytes = crate::runner::descriptor::base64_bytes(block["source"]["data"].as_str()?)?;
        let mime = block["source"]["media_type"]
            .as_str()
            .unwrap_or("application/octet-stream");
        Some(wire::marker(
            crate::runner::descriptor::media_kind(mime),
            mime,
            bytes.len() as u64,
            &cortexkit_role_llm_runner::content_digest::sha256_hex(&bytes),
            "not_requested",
        ))
    }
    fn replace(blocks: &mut [Value]) -> bool {
        let mut changed = false;
        for block in blocks {
            if let Some(text) = marker(block) {
                *block = json!({"type": "text", "text": text});
                changed = true;
            } else if block["type"] == "tool_result" {
                let Some(nested) = block["content"].as_array() else {
                    continue;
                };
                let markers: Vec<Option<String>> = nested.iter().map(marker).collect();
                if markers.iter().all(Option::is_none) {
                    continue;
                }
                let texts: Vec<String> = nested
                    .iter()
                    .zip(markers)
                    .filter_map(|(block, marker)| {
                        marker.or_else(|| {
                            (block["type"] == "text")
                                .then(|| block["text"].as_str().map(str::to_owned))
                                .flatten()
                        })
                    })
                    .collect();
                block["content"] =
                    json!([{"type": "text", "text": wire::join_tool_result(&texts)}]);
                changed = true;
            }
        }
        changed
    }
    let mut result = message.clone();
    let changed = result
        .get_mut("content")
        .and_then(Value::as_array_mut)
        .is_some_and(|blocks| replace(blocks));
    changed.then_some(result)
}

/// A `media: "media_refs"` read of `message`: exactly the stored message an inline read
/// would start from, with each byte-backed media payload replaced in place by the
/// `media_ref` the entry's descriptor record holds for it. `forced` is that record's
/// always-replaced payloads (`Described::forced`), so each reference is byte for byte
/// the one a descriptors read serves, hashed when the message was stored. Large text,
/// tool arguments and reasoning stay as stored, and a file named only by URL stays too.
pub fn media_refs(
    message: &Value,
    harness: &str,
    forced: &[crate::runner::descriptor::Payload],
) -> Result<Value, String> {
    let mut served = cortexkit_role_llm_runner::read::descriptors::media_refs(message, forced)?;
    if harness == crate::runner::host::OPENCODE2 {
        unrecorded_opencode2_media(message, forced, &mut served)?;
    }
    Ok(served)
}

/// OpenCode 2 media whose bytes the entry's descriptor record doesn't name as media: a
/// tool-result image stored before the OpenCode 2 codec took a data URL in `uri` as
/// media. Its record kept the URL as text, so a descriptors read serves it as text: a
/// `text_ref` when the URL is over `PART_INLINE_MAX`, else the URL itself. A media_refs
/// read serves it the same way rather than hashing the bytes here, so both reads give
/// the same answer, and both give the `media_ref` once the record names the media.
fn unrecorded_opencode2_media(
    message: &Value,
    forced: &[crate::runner::descriptor::Payload],
    served: &mut Value,
) -> Result<(), String> {
    use crate::runner::descriptor::{pointer, Reference};
    let recorded = |at: &str| {
        forced
            .iter()
            .any(|p| p.pointer == at && matches!(p.reference, Reference::MediaRef { .. }))
    };
    let mut blocks: Vec<(String, &Value)> = Vec::new();
    for (index, file) in message["files"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
    {
        blocks.push((pointer("/files", &index.to_string()), file));
    }
    for (index, item) in message["content"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
    {
        if item["type"] != "tool" {
            continue;
        }
        let at = pointer(&pointer("/content", &index.to_string()), "state");
        for (block_index, block) in item["state"]["content"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
        {
            blocks.push((
                pointer(&pointer(&at, "content"), &block_index.to_string()),
                block,
            ));
        }
    }
    for (at, block) in blocks {
        for member in ["data", "uri"] {
            let at = pointer(&at, member);
            if recorded(&at) {
                continue;
            }
            let Some(payload) = forced.iter().find(|p| p.pointer == at) else {
                continue;
            };
            // Only bytes the block carries are media; any other string the record
            // replaced is large text, which stays as stored.
            let held = super::store::entry_codec::opencode2::inline_media(block)
                .is_some_and(|(held, _, _)| held == member);
            if held {
                *served
                    .pointer_mut(&at)
                    .ok_or_else(|| format!("unknown payload pointer {at}"))? =
                    serde_json::to_value(&payload.reference).map_err(|e| e.to_string())?;
            }
        }
    }
    Ok(())
}
