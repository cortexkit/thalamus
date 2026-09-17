//! Durable local authorization binds an immutable body, not physical delivery.

use crate::d5_protocol::ReserveAccounting;
use crate::{
    d5_local_transfer::{self, CustodyRequirements, PreparedPass},
    d5_protocol::*,
    ingress::IngressAllocator,
    mid::{d5_store::*, store::MidStore},
};
use bytes::Bytes;
use cortexkit_store::SqliteStore;
use hyper as http;
use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::{
    sync::{Arc, OnceLock},
    time::Instant,
};

/// Validated immutable producer output. Transport authentication remains the caller's job.
pub struct CheckedBody {
    bytes: Bytes,
    estimate: CapacityEstimateV1,
    envelope: EnvelopeRecordV1,
}

impl CheckedBody {
    pub fn new(
        bytes: Bytes,
        estimate: CapacityEstimateV1,
        envelope: EnvelopeRecordV1,
    ) -> Result<Self, D5StoreError> {
        validate_body(&bytes, &estimate, &envelope)?;
        Ok(Self {
            bytes,
            estimate,
            envelope,
        })
    }

    /// Capture the already validated transport request and the original operation bounds.
    /// `max_body_bytes` is the caller's existing ingress limit, not a new configuration knob.
    pub fn prepare(
        self,
        request: http::Request<()>,
        generation: u64,
        deadline: Instant,
        max_body_bytes: usize,
    ) -> Result<PreparedOrdinaryRequest, D5StoreError> {
        if self.bytes.len() > max_body_bytes || max_body_bytes == 0 {
            return Err(D5StoreError::InvalidInput(
                "original request byte bound exceeded".to_owned(),
            ));
        }
        validate_metadata(&request, self.bytes.len())?;
        let metadata_digest = metadata_digest(&request);
        Ok(PreparedOrdinaryRequest {
            body: self,
            request,
            generation,
            deadline,
            metadata_digest,
            max_body_bytes,
        })
    }
}

pub struct PreparedOrdinaryRequest {
    body: CheckedBody,
    request: http::Request<()>,
    generation: u64,
    deadline: Instant,
    metadata_digest: Digest,
    max_body_bytes: usize,
}

fn validate_metadata(request: &http::Request<()>, bytes: usize) -> Result<(), D5StoreError> {
    if !matches!(request.uri().scheme_str(), Some("http" | "https"))
        || request.uri().authority().is_none()
        || request
            .headers()
            .contains_key(http::header::TRANSFER_ENCODING)
        || request
            .headers()
            .get_all(http::header::CONTENT_ENCODING)
            .iter()
            .any(|value| value != "identity")
        || request
            .headers()
            .get_all(http::header::CONTENT_LENGTH)
            .iter()
            .count()
            > 1
    {
        return Err(D5StoreError::InvalidInput(
            "invalid prepared transport metadata".to_owned(),
        ));
    }
    for value in request.headers().get_all(http::header::CONTENT_LENGTH) {
        if value
            .to_str()
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            != Some(bytes)
        {
            return Err(D5StoreError::SealMaterialMismatch);
        }
    }
    Ok(())
}

fn metadata_digest(request: &http::Request<()>) -> Digest {
    let mut hash = Sha256::new();
    hash.update(b"thalamus.d5.request-metadata.v1");
    for bytes in [
        request.method().as_str().as_bytes(),
        request.uri().to_string().as_bytes(),
        format!("{:?}", request.version()).as_bytes(),
    ] {
        hash.update((bytes.len() as u64).to_be_bytes());
        hash.update(bytes);
    }
    let mut names = request.headers().keys().collect::<Vec<_>>();
    names.sort_by_key(|name| name.as_str());
    for name in names {
        for value in request.headers().get_all(name) {
            hash.update((name.as_str().len() as u64).to_be_bytes());
            hash.update(name.as_str().as_bytes());
            hash.update((value.as_bytes().len() as u64).to_be_bytes());
            hash.update(value.as_bytes());
        }
    }
    Digest::from_hash(&hash.finalize())
}

/// Pure binding checks shared with the authenticated capacity producer.
pub fn validate_body(
    bytes: &[u8],
    estimate: &CapacityEstimateV1,
    envelope: &EnvelopeRecordV1,
) -> Result<(), D5StoreError> {
    let mismatch = D5StoreError::SealMaterialMismatch;
    let body_digest = Digest::from_hash(&Sha256::digest(bytes));
    let mut envelope_hash = Sha256::new();
    let tag = "mc.d5.envelope-request.v1";
    envelope_hash.update((tag.len() as u32).to_be_bytes());
    envelope_hash.update(tag.as_bytes());
    envelope_hash.update(1_u32.to_be_bytes());
    envelope_hash.update((bytes.len() as u64).to_be_bytes());
    envelope_hash.update(bytes);
    let envelope_digest = Digest::from_hash(&envelope_hash.finalize());
    if estimate.schema_version != 1
        || envelope.schema_version != 1
        || estimate.body_sha256 != body_digest
        || estimate.body_bytes != bytes.len() as u64
        || envelope.request_sha256 != envelope_digest
        || estimate.model != envelope.model
        || estimate.geometry_wire != envelope.geometry
        || estimate.reserve_accounting != envelope.reserve_accounting
        || estimate.reserve_accounting != estimate.geometry_wire.reserve_accounting
        || estimate.estimator.identity != "mc-tokenizer"
        || estimate.estimator.version.is_empty()
        || estimate.soft_bounded
            != estimate
                .geometry_wire
                .usable_soft
                .min(estimate.geometry_wire.usable_hard)
    {
        return Err(mismatch);
    }
    envelope
        .system_bytes
        .fingerprint_checked()
        .map_err(|_| mismatch.clone())?;
    envelope
        .tools_bytes
        .fingerprint_checked()
        .map_err(|_| mismatch.clone())?;
    let Known::Known { value: reserve } = &estimate.reserve else {
        return Err(mismatch);
    };
    if reserve.model != estimate.model || reserve.source != ReserveSource::Config {
        return Err(mismatch);
    }
    let hard = estimate
        .x
        .checked_add(reserve.tokens)
        .ok_or(mismatch.clone())?;
    let soft = match estimate.reserve_accounting {
        ReserveAccounting::OnceCarved => estimate.x,
        ReserveAccounting::NoneDeclared => hard,
    };
    if reserve.tokens > estimate.soft_bounded
        || hard > estimate.geometry_wire.usable_hard
        || soft > estimate.soft_bounded
        || estimate.fit != CapacityFit::Fits
    {
        return Err(mismatch);
    }
    Ok(())
}

/// Setup-only lease/allocator capability. Request jobs use captured bindings, never registration.
pub struct LeaseBootRegistration {
    store: Arc<SqliteStore>,
    allocator: Arc<IngressAllocator>,
    process_id: &'static str,
}

impl LeaseBootRegistration {
    pub fn new(store: &MidStore, allocator: Arc<IngressAllocator>) -> Result<Self, D5StoreError> {
        // One allocator survives attachment changes for the lifetime of this process.
        // Request timestamps and durable boot labels cannot activate another allocator.
        static PROCESS_ALLOCATOR: OnceLock<Arc<IngressAllocator>> = OnceLock::new();
        let active = PROCESS_ALLOCATOR.get_or_init(|| Arc::clone(&allocator));
        if !Arc::ptr_eq(active, &allocator) {
            return Err(D5StoreError::NewerUnusable);
        }
        Ok(Self {
            store: store.shared_store(),
            allocator,
            process_id: process_identity(),
        })
    }
}

pub struct OwnerBootBinding {
    store: Arc<SqliteStore>,
    allocator: Arc<IngressAllocator>,
    scope: AttemptScope,
    owner_epoch: u64,
    envelope_epoch: u64,
    ingress_causal_base: u64,
    process_id: &'static str,
}

/// Trusted attachment registers the process allocator. Never invoke from a request stamp.
pub fn register_owner_boot(
    store: &MidStore,
    scope: AttemptScope,
    registration: &LeaseBootRegistration,
) -> Result<OwnerBootBinding, D5StoreError> {
    if !Arc::ptr_eq(&store.shared_store(), &registration.store) {
        return Err(D5StoreError::Unknown);
    }
    let boot = registration.allocator.boot_id();
    let (owner_epoch, envelope_epoch, ingress_causal_base) = with_domain_txn(store, |conn| {
        let old: Option<(String, String, u64)> = conn.query_row("SELECT active_boot_id,active_process_id,owner_boot_epoch FROM d5_ordinary_heads WHERE predecessor_key=?1 AND agent=?2", params![scope.predecessor_key, scope.agent], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?))).optional()?;
        let epoch = match old {
            Some((old, process, epoch))
                if process == registration.process_id && old == boot.as_ref() =>
            {
                epoch
            }
            Some((old, process, _))
                if process == registration.process_id || old == boot.as_ref() =>
            {
                return Err(D5StoreError::NewerUnusable)
            }
            Some((_, _, epoch)) => epoch
                .checked_add(1)
                .filter(|epoch| *epoch <= i64::MAX as u64)
                .ok_or(D5StoreError::Unknown)?,
            None => 0,
        };
        conn.execute("INSERT INTO d5_ordinary_heads(predecessor_key,agent,active_boot_id,owner_boot_epoch,retired_uncertainty,active_process_id) VALUES(?1,?2,?3,?4,1,?5) ON CONFLICT(predecessor_key,agent) DO UPDATE SET active_boot_id=excluded.active_boot_id,owner_boot_epoch=excluded.owner_boot_epoch,active_process_id=excluded.active_process_id", params![scope.predecessor_key,scope.agent,boot.as_ref(),epoch,registration.process_id])?;
        let envelope = register_ingress_boot_on(conn, &scope, &boot)?;
        Ok((epoch, envelope.boot_epoch, envelope.durable_watermark))
    })?;
    Ok(OwnerBootBinding {
        store: store.shared_store(),
        allocator: Arc::clone(&registration.allocator),
        scope,
        owner_epoch,
        envelope_epoch,
        ingress_causal_base,
        process_id: registration.process_id,
    })
}

impl OwnerBootBinding {
    pub fn envelope_epoch(&self) -> u64 {
        self.envelope_epoch
    }

    /// Captured setup watermark for the existing per-request ingress ownership record.
    pub fn ingress_causal_base(&self) -> u64 {
        self.ingress_causal_base
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExactAuthorization {
    pub envelope_id: EnvelopeId,
    pub request_id: RequestId,
    pub envelope_digest: Digest,
    pub envelope_record_digest: Digest,
    pub metadata_digest: Digest,
    pub predecessor_key: SessionKey,
    pub agent: AgentId,
    pub lineage_id: LineageId,
    pub incarnation: u64,
    pub boot_id: BootId,
    pub request_sequence: u64,
    pub estimate: CapacityEstimateV1,
    pub owner_epoch: u64,
    pub generation: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthorizationAttribution {
    Current(Box<ExactAuthorization>),
    RetiredOrUnknown,
}

/// Attribution is evidence of uncertainty; it cannot be converted into send permission.
pub fn authorization_attribution(
    store: &MidStore,
    predecessor: &SessionKey,
    agent: &AgentId,
) -> Result<AuthorizationAttribution, D5StoreError> {
    with_domain_txn(store, |conn| {
        let row: Option<(Option<String>, Option<u64>, Option<u64>)> = conn.query_row(
            "SELECT current_binding,last_epoch,last_sequence FROM d5_ordinary_heads WHERE predecessor_key=?1 AND agent=?2",
            params![predecessor,agent], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?))).optional()?;
        match row {
            Some((Some(json), Some(epoch), Some(sequence))) => {
                let binding: ExactAuthorization = serde_json::from_str(&json)?;
                if &binding.predecessor_key != predecessor
                    || &binding.agent != agent
                    || binding.owner_epoch != epoch
                    || binding.request_sequence != sequence
                {
                    return Err(D5StoreError::Unknown);
                }
                Ok(AuthorizationAttribution::Current(Box::new(binding)))
            }
            None | Some((None, _, _)) => Ok(AuthorizationAttribution::RetiredOrUnknown),
            _ => Err(D5StoreError::Unknown),
        }
    })
}

/// No clone, mutable body accessor, or durable-row constructor exists.
pub struct AuthorizedOrdinaryRequest {
    body: CheckedBody,
    request: http::Request<()>,
    metadata_digest: Digest,
}

impl AuthorizedOrdinaryRequest {
    /// Consume the capability in the sole transport call. Neither body nor a replacement
    /// request is exposed. An error leaves durable authorization delivery-uncertain.
    pub async fn send<C>(
        self,
        client: &hyper_util::client::legacy::Client<C, http_body_util::Full<Bytes>>,
    ) -> Result<http::Response<hyper::body::Incoming>, Box<dyn std::error::Error + Send + Sync>>
    where
        C: hyper_util::client::legacy::connect::Connect + Clone + Send + Sync + 'static,
    {
        validate_body(&self.body.bytes, &self.body.estimate, &self.body.envelope)?;
        validate_metadata(&self.request, self.body.bytes.len())?;
        if metadata_digest(&self.request) != self.metadata_digest {
            return Err(Box::new(D5StoreError::SealMaterialMismatch));
        }
        let (parts, ()) = self.request.into_parts();
        Ok(client
            .request(http::Request::from_parts(
                parts,
                http_body_util::Full::new(self.body.bytes),
            ))
            .await?)
    }
}

pub enum AuthorizationResult {
    Authorized(Box<AuthorizedOrdinaryRequest>),
    AlreadyAuthorized,
}

/// Recheck and publish everything through the existing lease, returning authority only after commit.
pub fn authorize_normal_send(
    store: &MidStore,
    boot: &OwnerBootBinding,
    prepared: PreparedOrdinaryRequest,
    pass: Option<PreparedPass>,
) -> Result<AuthorizationResult, D5StoreError> {
    let PreparedOrdinaryRequest {
        body,
        request,
        generation,
        deadline,
        metadata_digest,
        max_body_bytes,
    } = prepared;
    if !Arc::ptr_eq(&store.shared_store(), &boot.store) || Instant::now() >= deadline {
        return Err(D5StoreError::Unknown);
    }
    validate_body(&body.bytes, &body.estimate, &body.envelope)?;
    let record = &body.envelope;
    if record.predecessor_key.as_str() != boot.scope.predecessor_key
        || record.agent.as_str() != boot.scope.agent
        || record.incarnation != boot.scope.incarnation
        || record.gateway_boot_id.as_str() != boot.allocator.boot_id().as_ref()
        || record.ingress_sequence == 0
        || boot
            .allocator
            .next_sequence()
            .is_some_and(|next| record.ingress_sequence >= next)
    {
        return Err(D5StoreError::CausalConflict);
    }
    let exact = ExactAuthorization {
        envelope_id: record.envelope_id.clone(),
        request_id: record.request_id.clone(),
        envelope_digest: record.request_sha256.clone(),
        envelope_record_digest: Digest::from_hash(&Sha256::digest(serde_json::to_vec(record)?)),
        metadata_digest: metadata_digest.clone(),
        predecessor_key: record.predecessor_key.clone(),
        agent: record.agent.clone(),
        lineage_id: record.lineage_id.clone(),
        incarnation: record.incarnation,
        boot_id: record.gateway_boot_id.clone(),
        request_sequence: record.ingress_sequence,
        estimate: body.estimate.clone(),
        owner_epoch: boot.owner_epoch,
        generation,
    };
    let json = serde_json::to_string(&exact)?;
    let fresh = with_domain_txn(store, |conn| {
        if Instant::now() >= deadline {
            return Err(D5StoreError::Unknown);
        }
        let (active, process, epoch, last_epoch, last_sequence, prior): (String,String,u64,Option<u64>,Option<u64>,Option<String>) = conn.query_row("SELECT active_boot_id,active_process_id,owner_boot_epoch,last_epoch,last_sequence,current_binding FROM d5_ordinary_heads WHERE predecessor_key=?1 AND agent=?2", params![boot.scope.predecessor_key,boot.scope.agent], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?,row.get(5)?)))?;
        if active != record.gateway_boot_id.as_str()
            || process != boot.process_id
            || epoch != boot.owner_epoch
        {
            return Err(D5StoreError::NewerUnusable);
        }
        match (&prior, last_epoch, last_sequence) {
            (Some(json), Some(e), Some(s)) => {
                let stored: ExactAuthorization = serde_json::from_str(json)?;
                if stored.owner_epoch != e
                    || stored.request_sequence != s
                    || stored.predecessor_key != record.predecessor_key
                    || stored.agent != record.agent
                {
                    return Err(D5StoreError::Unknown);
                }
            }
            (None, None, None) => {}
            _ => return Err(D5StoreError::Unknown),
        }
        let q = (epoch, record.ingress_sequence);
        match (last_epoch, last_sequence) {
            (Some(e), Some(s)) if (e, s) > q => return Err(D5StoreError::NewerUnusable),
            (Some(e), Some(s)) if (e, s) == q => {
                return if prior.as_deref() == Some(&json) {
                    Ok(false)
                } else {
                    Err(D5StoreError::CausalConflict)
                }
            }
            (None, None) | (Some(_), Some(_)) => {}
            _ => return Err(D5StoreError::Unknown),
        }
        require_fence(conn, &boot.scope, generation)?;
        let owns_job: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM d5_ingress_ownership WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND boot_id=?4 AND watermark=?5 AND sequence_seen=?6 AND ownership_id=?7 AND fence_generation=?8)", params![boot.scope.predecessor_key, boot.scope.agent, boot.scope.incarnation, record.gateway_boot_id, boot.ingress_causal_base, record.ingress_sequence, record.request_id, generation], |row| row.get(0))?;
        if !owns_job {
            return Err(D5StoreError::NewerUnusable);
        }
        let fence_json: String = conn.query_row("SELECT fence_json FROM d5_fences WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3", params![boot.scope.predecessor_key, boot.scope.agent, boot.scope.incarnation], |row| row.get(0))?;
        if serde_json::from_str::<PFence>(&fence_json)? != PFence::None {
            return Err(D5StoreError::NewerUnusable);
        }
        validate_envelope_epoch(
            conn,
            &EnvelopeScope::from_record(record),
            record,
            boot.envelope_epoch,
        )?;
        let requirements =
            d5_local_transfer::requirements_on(conn, &record.predecessor_key, &record.agent)
                .map_err(|error| D5StoreError::PreservationUnavailable(error.to_string()))?;
        match requirements {
            CustodyRequirements::None => {}
            CustodyRequirements::Unavailable { reason } => {
                return Err(D5StoreError::PreservationUnavailable(reason))
            }
            CustodyRequirements::CurrentProof { target, .. } => {
                let target_record = load_attempt_on(conn, &target)?.ok_or(D5StoreError::Unknown)?;
                if target_record
                    .sealed_receipt
                    .as_ref()
                    .is_none_or(|receipt| receipt.lineage_id != record.lineage_id)
                {
                    return Err(D5StoreError::PreservationUnavailable(
                        "current target lineage differs from the captured scope".to_owned(),
                    ));
                }
                let pass = pass.as_ref().ok_or(D5StoreError::CarryProofMissing)?;
                if allocation_for_key(conn, &pass.key)?.0 != allocation_for_key(conn, &target)?.0
                    || pass.body_digest != body.estimate.body_sha256
                {
                    return Err(D5StoreError::SealMaterialMismatch);
                }
                pass.check_bound(max_body_bytes)?;
                d5_local_transfer::complete_on(conn, pass)?;
            }
        }
        envelope_record_on(conn, record, boot.envelope_epoch)?;
        envelope_clear_on(conn, record, boot.envelope_epoch)?;
        conn.execute("UPDATE d5_ordinary_heads SET last_epoch=?3,last_sequence=?4,current_binding=?5,retired_uncertainty=CASE WHEN current_binding IS NOT NULL THEN 1 ELSE retired_uncertainty END WHERE predecessor_key=?1 AND agent=?2", params![boot.scope.predecessor_key,boot.scope.agent,epoch,record.ingress_sequence,json])?;
        if Instant::now() >= deadline {
            return Err(D5StoreError::Unknown);
        }
        Ok(true)
    })?;
    if Instant::now() >= deadline {
        return Err(D5StoreError::Unknown);
    }
    Ok(if fresh {
        AuthorizationResult::Authorized(Box::new(AuthorizedOrdinaryRequest {
            body,
            request,
            metadata_digest,
        }))
    } else {
        AuthorizationResult::AlreadyAuthorized
    })
}

/// Exact attribution is available only for the current causal head. A retired or
/// unobserved sequence is unknown, never evidence that a request was not sent.
pub fn authorization_attribution_at(
    store: &MidStore,
    predecessor: &SessionKey,
    agent: &AgentId,
    owner_epoch: u64,
    request_sequence: u64,
) -> Result<AuthorizationAttribution, D5StoreError> {
    Ok(
        match authorization_attribution(store, predecessor, agent)? {
            AuthorizationAttribution::Current(binding)
                if (binding.owner_epoch, binding.request_sequence)
                    == (owner_epoch, request_sequence) =>
            {
                AuthorizationAttribution::Current(binding)
            }
            _ => AuthorizationAttribution::RetiredOrUnknown,
        },
    )
}

fn process_identity() -> &'static str {
    // This nonce is minted inside the running process, never from request metadata.
    // It prevents a newly constructed allocator with a historical boot label from
    // impersonating the process that registered that label before a restart.
    static PROCESS_ID: OnceLock<String> = OnceLock::new();
    PROCESS_ID.get_or_init(|| {
        use rand::RngCore;
        let mut nonce = [0; 16];
        rand::rngs::OsRng.fill_bytes(&mut nonce);
        crate::d5_protocol::hex(&nonce)
    })
}
