//! Local transfer evidence is independent of MC's accepted carry proof and discharge.

use crate::d5_protocol::*;
use crate::d5_returned::ReturnedMessageViewV1;
use crate::mid::{d5_store::*, store::MidStore};
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CustodyRequirements {
    None,
    CurrentProof { target: AttemptKey, pending: bool },
    Unavailable { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Reference {
    allocation: String,
    key: AttemptKey,
    receipt: ReceiptV1,
    edge: LineageEdge,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PassEvidence {
    proof: CarryProjectionV1,
    returned: Vec<ReturnedMessageViewV1>,
    #[serde(deserialize_with = "required_option")]
    folded_frontier: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Journal {
    version: u64,
    target: Reference,
    origins: Vec<Reference>,
    required_allocations: Vec<String>,
    #[serde(deserialize_with = "required_option")]
    completion: Option<Completion>,
    #[serde(deserialize_with = "required_option")]
    blocked: Option<String>,
}

/// Persist the actual request before remote dispatch. This is replay input, not an edge.
pub fn record_redeem_request(
    store: &MidStore,
    key: &AttemptKey,
    request: &RedeemRequest,
) -> Result<(), D5StoreError> {
    with_domain_txn(store, |conn| {
        let attempt = load_attempt_on(conn, key)?.ok_or(D5StoreError::Unknown)?;
        if attempt.send_state != SendState::Open {
            return Err(D5StoreError::SendRevoked);
        }
        let receipt = attempt
            .sealed_receipt
            .as_ref()
            .ok_or(D5StoreError::Unknown)?;
        validate_request(key, receipt, request)?;
        let (allocation, _, _) = allocation_for_key(conn, key)?;
        validate_sealed_custody(conn, key, &allocation, receipt)?;
        if let Some(edge) = &attempt.redeemed_edge {
            if request.candidate.as_ref().is_none_or(|candidate| {
                candidate.successor_key != edge.successor_key
                    || candidate.continuation_identity != edge.continuation_identity
                    || candidate.native_continuation_identity != edge.native_continuation_identity
            }) {
                return Err(D5StoreError::SealMaterialMismatch);
            }
        }
        let mut winner = key.clone();
        winner.attempt_id = receipt.attempt_id.clone();
        if allocation_for_key(conn, &winner)?.0 != allocation {
            return Err(D5StoreError::SealMaterialMismatch);
        }
        let saved = SavedRedeem {
            version: 1,
            winner,
            request: request.clone(),
        };
        let json = serde_json::to_string(&saved)?;
        let previous: Option<String> = conn.query_row(
            "SELECT redeem_request_json FROM d5_allocations WHERE allocation_id=?1",
            [&allocation],
            |row| row.get(0),
        )?;
        if let Some(previous) = previous {
            let previous: SavedRedeem = serde_json::from_str(&previous)?;
            return if previous == saved {
                Ok(())
            } else {
                Err(D5StoreError::CausalConflict)
            };
        }
        conn.execute(
            "UPDATE d5_allocations SET redeem_request_json=?2 WHERE allocation_id=?1",
            params![allocation, json],
        )?;
        Ok(())
    })
}

pub fn load_redeem_request(
    store: &MidStore,
    key: &AttemptKey,
) -> Result<Option<(AttemptKey, RedeemRequest)>, D5StoreError> {
    with_domain_txn(store, |conn| {
        let (allocation, _, _) = allocation_for_key(conn, key)?;
        let json: Option<String> = conn.query_row(
            "SELECT redeem_request_json FROM d5_allocations WHERE allocation_id=?1",
            [&allocation],
            |row| row.get(0),
        )?;
        let Some(json) = json else {
            return Ok(None);
        };
        let saved: SavedRedeem = serde_json::from_str(&json)?;
        if saved.version != 1 || allocation_for_key(conn, &saved.winner)?.0 != allocation {
            return Err(D5StoreError::Unknown);
        }
        let current = load_attempt_on(conn, &saved.winner)?.ok_or(D5StoreError::Unknown)?;
        if current
            .sealed_receipt
            .as_ref()
            .is_none_or(|receipt| receipt.attempt_id != saved.winner.attempt_id)
        {
            return Err(D5StoreError::SealMaterialMismatch);
        }
        validate_request(
            &saved.winner,
            current
                .sealed_receipt
                .as_ref()
                .ok_or(D5StoreError::Unknown)?,
            &saved.request,
        )?;
        if let Some(edge) = &current.redeemed_edge {
            require_redeem_request_on(conn, &saved.winner, edge)?;
        }
        Ok(Some((saved.winner, saved.request)))
    })
}

fn reference_on(conn: &Connection, allocation: &str) -> Result<Reference, D5StoreError> {
    let (p, agent, incarnation, attempt, material, receipt, edge): (String, String, u64, String, String, String, String) = conn.query_row(
        "SELECT predecessor_key,agent,incarnation,canonical_attempt_id,material_json,sealed_receipt_json,redeemed_edge_json FROM d5_allocations WHERE allocation_id=?1", [allocation],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?)))?;
    let identity = |error: D5IdentityError| D5StoreError::InvalidInput(error.to_string());
    let reference = Reference {
        allocation: allocation.to_owned(),
        key: AttemptKey {
            predecessor_key: SessionKey::new(p).map_err(identity)?,
            agent: AgentId::new(agent).map_err(identity)?,
            incarnation,
            attempt_id: AttemptId::new(attempt).map_err(identity)?,
            material_fingerprint: serde_json::from_str(&material)
                .map_err(|_| D5StoreError::Unknown)?,
        },
        receipt: serde_json::from_str(&receipt).map_err(|_| D5StoreError::Unknown)?,
        edge: serde_json::from_str(&edge).map_err(|_| D5StoreError::Unknown)?,
    };
    validate_sealed_custody(conn, &reference.key, allocation, &reference.receipt)?;
    let stored_id: String = conn.query_row(
        "SELECT receipt_id FROM d5_allocations WHERE allocation_id=?1",
        [allocation],
        |row| row.get(0),
    )?;
    if stored_id != reference.receipt.receipt_id.as_str()
        || reference.edge.material_fingerprint != reference.key.material_fingerprint
    {
        return Err(D5StoreError::SealMaterialMismatch);
    }
    let record = load_attempt_on(conn, &reference.key)?.ok_or(D5StoreError::Unknown)?;
    let carry = record
        .outstanding_carry
        .as_ref()
        .ok_or(D5StoreError::Unknown)?;
    if record.lineage_id != reference.receipt.lineage_id.as_str()
        || record.sealed_receipt.as_ref() != Some(&reference.receipt)
        || record.redeemed_edge.as_ref() != Some(&reference.edge)
        || reference.receipt.predecessor_key != reference.key.predecessor_key
        || reference.receipt.agent != reference.key.agent
        || reference.receipt.incarnation != reference.key.incarnation
        || reference.edge.predecessor_key != reference.key.predecessor_key
        || reference.edge.agent != reference.key.agent
        || reference.edge.lineage_id != reference.receipt.lineage_id
        || reference.edge.continuation_identity.receipt_id != reference.receipt.receipt_id
        || reference.edge.continuation_identity.recognition_token
            != reference.receipt.recognition_token
        || carry.edge != reference.edge
        || carry.receipt_id != reference.receipt.receipt_id
        || reference
            .receipt
            .refs
            .as_ref()
            .is_none_or(|refs| refs.manifest_digest != carry.manifest_digest)
        || reference
            .receipt
            .manifest
            .as_ref()
            .is_none_or(|manifest| manifest_digest(manifest) != carry.manifest_digest)
    {
        return Err(D5StoreError::SealMaterialMismatch);
    }
    if carry.discharged {
        validate_discharge_record_on(conn, &reference)?;
    }
    Ok(reference)
}

fn incoming_ids_on(
    conn: &Connection,
    successor: &SessionKey,
    agent: &AgentId,
) -> Result<Vec<String>, D5StoreError> {
    let mut statement = conn.prepare("SELECT allocation_id FROM d5_allocations WHERE agent=?1 AND redeemed_edge_json IS NOT NULL AND json_extract(redeemed_edge_json,'$.successor_key')=?2 ORDER BY receipt_id,allocation_id")?;
    let ids = statement
        .query_map(params![agent, successor], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(ids)
}

fn incoming_on(
    conn: &Connection,
    successor: &SessionKey,
    agent: &AgentId,
) -> Result<Vec<Reference>, D5StoreError> {
    incoming_ids_on(conn, successor, agent)?
        .iter()
        .map(|id| reference_on(conn, id))
        .collect()
}

fn journal_on(conn: &Connection, allocation: &str) -> Result<Option<Journal>, D5StoreError> {
    let json: Option<String> = conn.query_row(
        "SELECT local_transfer_json FROM d5_allocations WHERE allocation_id=?1",
        [allocation],
        |row| row.get(0),
    )?;
    let journal: Option<Journal> = json.map(|json| serde_json::from_str(&json)).transpose()?;
    if journal.as_ref().is_some_and(|journal| journal.version != 1) {
        return Err(D5StoreError::Unknown);
    }
    Ok(journal)
}

fn save_on(conn: &Connection, journal: &Journal) -> Result<(), D5StoreError> {
    conn.execute(
        "UPDATE d5_allocations SET local_transfer_json=?2 WHERE allocation_id=?1",
        params![journal.target.allocation, serde_json::to_string(journal)?],
    )?;
    Ok(())
}

/// Called only by authenticated redemption publication, including exact replay.
pub(crate) fn ensure_redeemed_on(conn: &Connection, allocation: &str) -> Result<(), D5StoreError> {
    let target = reference_on(conn, allocation)?;
    let incoming_allocations =
        incoming_ids_on(conn, &target.key.predecessor_key, &target.key.agent)?;
    let mut origins = Vec::new();
    let mut conflict = None;
    for id in &incoming_allocations {
        match reference_on(conn, id) {
            Ok(reference) => origins.push(reference),
            Err(error @ D5StoreError::PersistenceFailed(_)) => return Err(error),
            Err(_) => conflict = Some("incoming custody reference is unavailable".to_owned()),
        }
    }
    let mut required_allocations = Vec::new();
    for origin in &origins {
        let current = load_attempt_on(conn, &origin.key)?.ok_or(D5StoreError::Unknown)?;
        if !current
            .outstanding_carry
            .as_ref()
            .ok_or(D5StoreError::Unknown)?
            .discharged
        {
            required_allocations.push(origin.allocation.clone());
        }
    }
    let mut journal = journal_on(conn, allocation)?.unwrap_or(Journal {
        version: 1,
        target: target.clone(),
        origins: origins.clone(),
        required_allocations: required_allocations.clone(),
        completion: None,
        blocked: None,
    });
    if journal.target != target
        || journal.origins != origins
        || required_allocations
            .iter()
            .any(|allocation| !journal.required_allocations.contains(allocation))
    {
        conflict = Some("authenticated incoming roster changed".to_owned());
    }
    if origins.iter().any(|origin| {
        origin.receipt.lineage_id != target.receipt.lineage_id || origin.allocation == allocation
    }) {
        conflict = Some("incoming scope or lineage conflict".to_owned());
    }
    if origins
        .iter()
        .filter(|origin| journal.required_allocations.contains(&origin.allocation))
        .any(|origin| validate_mapping(origin, &target, None).is_err())
    {
        conflict = Some("original manifest member mapping conflicts".to_owned());
    }
    if target.receipt.manifest.as_ref().ok_or(D5StoreError::Unknown)?.messages.iter().flat_map(|message| &message.blocks).any(|block|
        matches!(&block.provenance, ManifestProvenance::InheritedFrom { receipt_id, .. } if !origins.iter().any(|origin| &origin.receipt.receipt_id == receipt_id))) {
        conflict = Some("inherited provenance has no held incoming receipt".to_owned());
    }
    if conflict.is_some() {
        journal.blocked = conflict;
    }
    save_on(conn, &journal)
}

const STATIC_CONFLICT_REASON: &str = "recorded static custody conflict";

fn validate_roster_on(conn: &Connection, journal: &Journal) -> Result<(), D5StoreError> {
    require_redeem_request_on(conn, &journal.target.key, &journal.target.edge)?;
    for origin in &journal.origins {
        require_redeem_request_on(conn, &origin.key, &origin.edge)?;
        let current = load_attempt_on(conn, &origin.key)?.ok_or(D5StoreError::Unknown)?;
        if !current
            .outstanding_carry
            .as_ref()
            .ok_or(D5StoreError::Unknown)?
            .discharged
            && !journal.required_allocations.contains(&origin.allocation)
        {
            return Err(D5StoreError::Unknown);
        }
    }
    if journal.blocked.is_some() {
        // A stored block reason may include private imported payloads. Return a
        // fixed conflict description rather than echoing that text to callers.
        return Err(D5StoreError::PreservationUnavailable(
            STATIC_CONFLICT_REASON.to_owned(),
        ));
    }
    if journal
        .required_allocations
        .iter()
        .enumerate()
        .any(|(index, allocation)| {
            !journal
                .origins
                .iter()
                .any(|origin| &origin.allocation == allocation)
                || journal.required_allocations[..index].contains(allocation)
        })
        || reference_on(conn, &journal.target.allocation)? != journal.target
        || incoming_on(
            conn,
            &journal.target.key.predecessor_key,
            &journal.target.key.agent,
        )? != journal.origins
    {
        return Err(D5StoreError::Unknown);
    }
    Ok(())
}

/// Independent address joins preserve source identity; serving MIDs need not be equal.
fn validate_mapping(
    origin: &Reference,
    target: &Reference,
    completion: Option<&PassEvidence>,
) -> Result<(), D5StoreError> {
    let mismatch = D5StoreError::SealMaterialMismatch;
    let original = origin.receipt.manifest.as_ref().ok_or(mismatch.clone())?;
    let current = target.receipt.manifest.as_ref().ok_or(mismatch.clone())?;
    let inherited = current.messages.iter().flat_map(|message| message.blocks.iter().map(move |block| (message, block)))
        .filter(|(_, block)| matches!(&block.provenance, ManifestProvenance::InheritedFrom { receipt_id, .. } if receipt_id == &origin.receipt.receipt_id)).collect::<Vec<_>>();
    let source = original
        .messages
        .iter()
        .flat_map(|message| message.blocks.iter().map(move |block| (message, block)))
        .collect::<Vec<_>>();
    if inherited.len() != source.len() {
        return Err(mismatch);
    }
    let mut mapping = Vec::new();
    for ((before_message, before), (after_message, after)) in source.iter().zip(&inherited) {
        let address = BlockIdentity {
            mid: before_message.native_mid.clone(),
            index: before.index,
            ordinal: before_message.ordinal,
        };
        if !matches!(&after.provenance, ManifestProvenance::InheritedFrom { origin_identity, .. } if origin_identity == &address)
            || before.predecessor_identity != after.predecessor_identity
            || before.kind != after.kind
            || before.source != after.source
            || before_message.ordinal != after_message.ordinal
            || before_message.role != after_message.role
            || (before.applied_unit.is_some() && after.applied_unit.is_none())
        {
            return Err(mismatch);
        }
        mapping.push((
            address,
            BlockIdentity {
                mid: after_message.native_mid.clone(),
                index: after.index,
                ordinal: after_message.ordinal,
            },
        ));
        if let Some(key) = &after.applied_unit {
            let Some(completion) = completion else {
                continue;
            };
            let unit = completion
                .proof
                .projection_digest
                .units
                .iter()
                .find(|unit| &unit.unit == key)
                .ok_or(mismatch.clone())?;
            let present = completion
                .returned
                .iter()
                .find(|message| message.harness_id.as_ref() == Some(&after_message.native_mid))
                .and_then(|message| message.blocks.get(after.index as usize))
                .is_some();
            if present
                && (unit.kind != UnitKindV1::Reduction
                    || unit.locator.as_ref().is_none_or(|locator| {
                        locator.mid != after_message.native_mid || locator.index != after.index
                    }))
            {
                return Err(mismatch);
            }
            if unit.coverage.start > after.predecessor_identity.ordinal
                || unit.coverage.end < after.predecessor_identity.ordinal
            {
                return Err(mismatch);
            }
            let bytes = if let Some(locator) = &unit.locator {
                completion
                    .returned
                    .iter()
                    .find(|message| {
                        message
                            .harness_id
                            .as_ref()
                            .is_some_and(|mid| mid == &locator.mid)
                    })
                    .and_then(|message| message.blocks.get(usize::try_from(locator.index).ok()?))
                    .map(|block| block.bytes.as_slice())
                    .ok_or(mismatch.clone())?
            } else {
                &[]
            };
            if after.served.len != bytes.len() as u64 || served_digest(bytes) != after.served.sha256
            {
                return Err(mismatch);
            }
        } else {
            if before.served != after.served {
                return Err(mismatch);
            }
            if let Some(completion) = completion {
                if !completion.proof.members.iter().any(|member| {
                    member.identity == after.predecessor_identity
                        && matches!(member.validation, CarryMemberValidationV1::Frozen { .. })
                }) {
                    return Err(mismatch);
                }
            }
        }
    }
    for (index, ((before_message, before), (after_message, after))) in
        source.iter().zip(&inherited).enumerate()
    {
        if index > 0
            && (source[index - 1].0.native_mid == before_message.native_mid)
                != (inherited[index - 1].0.native_mid == after_message.native_mid)
        {
            return Err(mismatch);
        }
        if !before.tool_links.is_empty()
            && !matches!(before.kind, BlockKind::ToolUse | BlockKind::ToolResult)
        {
            return Err(mismatch);
        }
        for (arc_index, arc) in before.tool_links.iter().enumerate() {
            if before.tool_links[..arc_index].contains(arc) {
                return Err(mismatch);
            }
            let mut endpoints = [None, None];
            for (endpoint_index, (endpoint, kind)) in [
                (&arc.use_identity, BlockKind::ToolUse),
                (&arc.result_identity, BlockKind::ToolResult),
            ]
            .into_iter()
            .enumerate()
            {
                if let Some(endpoint) = endpoint {
                    let position = mapping
                        .iter()
                        .position(|(address, _)| address == endpoint)
                        .ok_or(mismatch.clone())?;
                    if source[position].1.kind != kind
                        || !source[position].1.tool_links.contains(arc)
                    {
                        return Err(mismatch);
                    }
                    endpoints[endpoint_index] = Some(position);
                }
            }
            if matches!(endpoints, [Some(first), Some(second)] if first >= second) {
                return Err(mismatch);
            }
        }
        let mut arcs = before.tool_links.clone();
        for arc in &mut arcs {
            // Only resolved member endpoints are re-anchored. Unresolved endpoints stay unresolved.
            for endpoint in [&mut arc.use_identity, &mut arc.result_identity]
                .into_iter()
                .flatten()
            {
                *endpoint = mapping
                    .iter()
                    .find(|(old, _)| old == endpoint)
                    .map(|(_, new)| new.clone())
                    .ok_or(mismatch.clone())?;
            }
        }
        if arcs != after.tool_links {
            return Err(mismatch);
        }
    }
    Ok(())
}

fn validate_initial_completion_on(
    conn: &Connection,
    journal: &Journal,
    completion: &PassEvidence,
) -> Result<(), D5StoreError> {
    validate_roster_on(conn, journal)?;
    validate_carry_pass(
        conn,
        &journal.target.receipt,
        &journal.target.edge,
        None,
        &completion.proof,
        &completion.returned,
        completion.folded_frontier,
    )?;
    for origin in journal
        .origins
        .iter()
        .filter(|origin| journal.required_allocations.contains(&origin.allocation))
    {
        validate_mapping(origin, &journal.target, Some(completion))?;
    }
    Ok(())
}

pub fn load_custody_requirements(
    store: &MidStore,
    successor: &SessionKey,
    agent: &AgentId,
) -> Result<CustodyRequirements, D5StoreError> {
    with_domain_txn(store, |conn| requirements_on(conn, successor, agent))
}

pub(crate) fn requirements_on(
    conn: &Connection,
    successor: &SessionKey,
    agent: &AgentId,
) -> Result<CustodyRequirements, D5StoreError> {
    let direct = incoming_on(conn, successor, agent)?;
    let mut required = None;
    for target in direct {
        require_redeem_request_on(conn, &target.key, &target.edge)?;
        let current = load_attempt_on(conn, &target.key)?.ok_or(D5StoreError::Unknown)?;
        if covered_by_complete_on(conn, &target, successor, agent)? {
            continue;
        }
        let Some(journal) = journal_on(conn, &target.allocation)? else {
            if current
                .outstanding_carry
                .as_ref()
                .is_some_and(|carry| carry.discharged)
                && incoming_on(conn, &target.key.predecessor_key, agent)?.is_empty()
            {
                continue;
            }
            return Ok(CustodyRequirements::Unavailable {
                reason: "required transfer journal absent".to_owned(),
            });
        };
        match validate_roster_on(conn, &journal) {
            Ok(()) => {}
            Err(D5StoreError::PreservationUnavailable(_)) => {
                return Ok(CustodyRequirements::Unavailable {
                    reason: STATIC_CONFLICT_REASON.to_owned(),
                });
            }
            Err(_) => {
                return Ok(CustodyRequirements::Unavailable {
                    reason: "transfer bindings or frozen roster unavailable".to_owned(),
                });
            }
        }
        if let Some(completion) = &journal.completion {
            validate_completion_on(conn, &journal, completion)?;
        } else {
            for origin in journal
                .origins
                .iter()
                .filter(|origin| journal.required_allocations.contains(&origin.allocation))
            {
                let ancestor =
                    journal_on(conn, &origin.allocation)?.ok_or(D5StoreError::Unknown)?;
                validate_roster_on(conn, &ancestor)?;
                if let Some(completion) = &ancestor.completion {
                    validate_completion_on(conn, &ancestor, completion)?;
                } else if !ancestor.required_allocations.is_empty() {
                    return Ok(CustodyRequirements::Unavailable {
                        reason: "ancestor transfer evidence unavailable".to_owned(),
                    });
                }
            }
        }
        if journal.completion.is_none()
            || !current
                .outstanding_carry
                .as_ref()
                .ok_or(D5StoreError::Unknown)?
                .discharged
        {
            if required.is_some() {
                return Ok(CustodyRequirements::Unavailable {
                    reason: "multiple direct proof obligations".to_owned(),
                });
            }
            required = Some(CustodyRequirements::CurrentProof {
                target: target.key,
                pending: journal.completion.is_none(),
            });
        }
    }
    Ok(required.unwrap_or(CustodyRequirements::None))
}

/// The proof and observed bytes are revalidated inside final authorization's transaction.
#[derive(Debug)]
pub struct PreparedPass {
    pub(crate) key: AttemptKey,
    completion: PassEvidence,
    pub(crate) body_digest: Digest,
}

pub fn prevalidate_pass(
    store: &MidStore,
    key: AttemptKey,
    proof: CarryProjectionV1,
    returned: Vec<ReturnedMessageViewV1>,
    folded_frontier: Option<u64>,
    final_body: &[u8],
    max_encoded_bytes: usize,
) -> Result<PreparedPass, D5StoreError> {
    if max_encoded_bytes == 0 || final_body.len() > max_encoded_bytes {
        return Err(D5StoreError::InvalidInput(
            "original request byte bound exceeded".to_owned(),
        ));
    }
    let completion = PassEvidence {
        proof,
        returned,
        folded_frontier,
    };
    check_evidence_bound(&completion, max_encoded_bytes)?;
    with_domain_txn(store, |conn| {
        let (allocation, _, _) = allocation_for_key(conn, &key)?;
        let journal = journal_on(conn, &allocation)?.ok_or(D5StoreError::Unknown)?;
        validate_current_pass_on(conn, &journal, &completion)
    })?;
    use sha2::{Digest as _, Sha256};
    Ok(PreparedPass {
        key,
        completion,
        body_digest: Digest::from_hash(&Sha256::digest(final_body)),
    })
}

pub(crate) fn complete_on(conn: &Connection, pass: &PreparedPass) -> Result<(), D5StoreError> {
    let (allocation, _, _) = allocation_for_key(conn, &pass.key)?;
    let mut journal = journal_on(conn, &allocation)?.ok_or(D5StoreError::Unknown)?;
    validate_current_pass_on(conn, &journal, &pass.completion)?;
    accept_carry_pass_on(
        conn,
        &pass.key,
        &pass.completion.proof,
        &pass.completion.returned,
        pass.completion.folded_frontier,
    )?;
    if journal.completion.is_none() {
        let retained = certify_completion(&journal, &pass.completion)?;
        validate_completion_on(conn, &journal, &retained)?;
        journal.completion = Some(retained);
    }
    save_on(conn, &journal)
}

/// MC discharge needs a current transferee witness independently of local completion.
pub(crate) fn validate_mc_transfer_on(
    conn: &Connection,
    origin: &ReceiptV1,
    next: &ReceiptV1,
    returned: &[ReturnedMessageViewV1],
) -> Result<(), D5StoreError> {
    let allocation: String = conn.query_row(
        "SELECT allocation_id FROM d5_allocations WHERE receipt_id=?1",
        [next.receipt_id.as_str()],
        |row| row.get(0),
    )?;
    let target = reference_on(conn, &allocation)?;
    let accepted: Option<String> = conn.query_row(
        "SELECT accepted_carry_json FROM d5_allocations WHERE allocation_id=?1",
        [&allocation],
        |row| row.get(0),
    )?;
    let accepted: AcceptedCarryState =
        serde_json::from_str(&accepted.ok_or(D5StoreError::Unknown)?)?;
    // A transfer verdict is not a byte witness for another transfer. Do not recursively
    // turn a chain of MC discharge claims into invented current projection evidence.
    if accepted.proof.coverage_proof.iter().any(|coverage| {
        matches!(
            coverage,
            CoverageProofV1::Discharged {
                by: DischargeByV1::CustodyTransfer { .. }
            }
        )
    }) {
        return Err(D5StoreError::SealMaterialMismatch);
    }
    validate_carry_pass(
        conn,
        next,
        &target.edge,
        Some(&accepted),
        &accepted.proof,
        returned,
        accepted.folded_frontier,
    )?;
    let completion = PassEvidence {
        proof: accepted.proof,
        returned: returned.to_vec(),
        folded_frontier: accepted.folded_frontier,
    };
    let origins = incoming_on(conn, &next.predecessor_key, &next.agent)?;
    if !origins.iter().any(|reference| &reference.receipt == origin) {
        return Err(D5StoreError::SealMaterialMismatch);
    }
    for origin in &origins {
        validate_mapping(origin, &target, Some(&completion))?;
    }
    Ok(())
}

pub(crate) fn backfill(store: &MidStore) -> Result<(), D5StoreError> {
    with_domain_txn(store, |conn| {
        let mut statement = conn.prepare("SELECT allocation_id FROM d5_allocations WHERE redeemed_edge_json IS NOT NULL AND local_transfer_json IS NULL AND (json_extract(outstanding_json,'$.discharged')=0 OR EXISTS(SELECT 1 FROM d5_allocations incoming WHERE incoming.agent=d5_allocations.agent AND json_extract(incoming.redeemed_edge_json,'$.successor_key')=d5_allocations.predecessor_key))")?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            ensure_redeemed_on(conn, &row.get::<_, String>(0)?)?;
        }
        Ok(())
    })
}

fn covered_by_complete_on(
    conn: &Connection,
    origin: &Reference,
    owner: &SessionKey,
    agent: &AgentId,
) -> Result<bool, D5StoreError> {
    let mut statement = conn.prepare("SELECT allocation_id FROM d5_allocations WHERE agent=?1 AND predecessor_key=?2 AND redeemed_edge_json IS NOT NULL ORDER BY allocation_id")?;
    let ids = statement
        .query_map(params![agent, owner], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for allocation in ids {
        if let Some(journal) = journal_on(conn, &allocation)? {
            if let Some(completion) = &journal.completion {
                validate_completion_on(conn, &journal, completion)?;
                if journal.origins.iter().any(|entry| entry == origin) {
                    return Ok(true);
                }
            }
        }
    }
    Ok(false)
}

fn validate_request(
    key: &AttemptKey,
    receipt: &ReceiptV1,
    request: &RedeemRequest,
) -> Result<(), D5StoreError> {
    let candidate = request
        .candidate
        .as_ref()
        .ok_or(D5StoreError::SealMaterialMismatch)?;
    let observation = &request.observation;
    // candidate.native_continuation_identity names the continuation anchor;
    // observation.scanned_identity names the block containing the receipt marker.
    // They need not match. No message bytes reach this function, so callers must
    // supply the scanner's actual observation rather than reconstruct its fields.
    if request.predecessor_key != key.predecessor_key
        || request.agent != key.agent
        || request.incarnation != key.incarnation
        || candidate.successor_key == key.predecessor_key
        || candidate.continuation_identity.receipt_id != receipt.receipt_id
        || candidate.continuation_identity.recognition_token != receipt.recognition_token
        || receipt.frontiers.as_ref().is_none_or(|frontiers| {
            frontiers.native_continuation_identity != candidate.native_continuation_identity
        })
        || observation
            .scanned_identity
            .as_ref()
            .is_none_or(|identity| {
                observation.scan_source == ScanSource::DirectScalar && identity.index != 0
            })
        || observation.scanned_bytes_sha256.is_none()
        || observation.scanned_role != Some(Role::User)
        || observation.scanned_kind != Some(BlockKind::Text)
        || observation.native_user_index != Some(0)
        || !matches!(
            observation.scan_source,
            ScanSource::DirectScalar | ScanSource::TextBlock
        )
        || observation.observed_markers
            != vec![ObservedMarker::Valid {
                identity: candidate.continuation_identity.clone(),
            }]
    {
        return Err(D5StoreError::SealMaterialMismatch);
    }
    Ok(())
}

pub(crate) fn require_redeem_request_on(
    conn: &Connection,
    key: &AttemptKey,
    edge: &LineageEdge,
) -> Result<(), D5StoreError> {
    let (allocation, _, _) = allocation_for_key(conn, key)?;
    let json: Option<String> = conn.query_row(
        "SELECT redeem_request_json FROM d5_allocations WHERE allocation_id=?1",
        [&allocation],
        |row| row.get(0),
    )?;
    let saved: SavedRedeem = serde_json::from_str(&json.ok_or(D5StoreError::Unknown)?)?;
    if saved.version != 1 {
        return Err(D5StoreError::Unknown);
    }
    let SavedRedeem {
        winner, request, ..
    } = saved;
    if allocation_for_key(conn, &winner)?.0 != allocation {
        return Err(D5StoreError::SealMaterialMismatch);
    }
    let attempt = load_attempt_on(conn, &winner)?.ok_or(D5StoreError::Unknown)?;
    if attempt
        .sealed_receipt
        .as_ref()
        .is_none_or(|receipt| receipt.attempt_id != winner.attempt_id)
    {
        return Err(D5StoreError::SealMaterialMismatch);
    }
    validate_request(
        &winner,
        attempt
            .sealed_receipt
            .as_ref()
            .ok_or(D5StoreError::Unknown)?,
        &request,
    )?;
    if request.candidate.as_ref().is_none_or(|candidate| {
        candidate.successor_key != edge.successor_key
            || candidate.continuation_identity != edge.continuation_identity
            || candidate.native_continuation_identity != edge.native_continuation_identity
    }) {
        return Err(D5StoreError::SealMaterialMismatch);
    }
    Ok(())
}

fn validate_current_pass_on(
    conn: &Connection,
    journal: &Journal,
    pass: &PassEvidence,
) -> Result<(), D5StoreError> {
    if let Some(boundary) = &journal.completion {
        validate_completion_on(conn, journal, boundary)?;
        boundary.require_current_version(&pass.proof, pass.folded_frontier)?;
        // The frozen boundary covers the original transfer. Later current projections
        // may reduce R2 further; they still need their own current-byte validation.
        validate_carry_pass(
            conn,
            &journal.target.receipt,
            &journal.target.edge,
            None,
            &pass.proof,
            &pass.returned,
            pass.folded_frontier,
        )?;
        Ok(())
    } else {
        validate_initial_completion_on(conn, journal, pass)
    }
}

impl PreparedPass {
    pub(crate) fn check_bound(&self, limit: usize) -> Result<(), D5StoreError> {
        check_evidence_bound(&self.completion, limit)
    }
}

struct EncodedBound {
    remaining: usize,
}
impl std::io::Write for EncodedBound {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.remaining = self
            .remaining
            .checked_sub(bytes.len())
            .ok_or_else(|| std::io::Error::other("original operation byte bound exceeded"))?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn check_evidence_bound(evidence: &PassEvidence, limit: usize) -> Result<(), D5StoreError> {
    use std::io::Write;
    let excess = || {
        D5StoreError::InvalidInput(
            "current carry evidence exceeds original transport bound".to_owned(),
        )
    };
    if limit == 0 {
        return Err(excess());
    }
    serde_json::to_writer(EncodedBound { remaining: limit }, &evidence.proof)
        .map_err(|_| excess())?;
    let mut bound = EncodedBound { remaining: limit };
    for message in &evidence.returned {
        bound.write_all(&[0; 16]).map_err(|_| excess())?;
        if let Some(mid) = &message.harness_id {
            bound
                .write_all(mid.as_str().as_bytes())
                .map_err(|_| excess())?;
        }
        serde_json::to_writer(&mut bound, &message.role).map_err(|_| excess())?;
        for block in &message.blocks {
            bound
                .write_all(&block.index.to_be_bytes())
                .map_err(|_| excess())?;
            bound.write_all(&block.bytes).map_err(|_| excess())?;
            serde_json::to_writer(&mut bound, &block.kind).map_err(|_| excess())?;
        }
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SavedRedeem {
    version: u64,
    winner: AttemptKey,
    request: RedeemRequest,
}

fn required_option<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer)
}

fn validate_discharge_record_on(
    conn: &Connection,
    reference: &Reference,
) -> Result<(), D5StoreError> {
    let json: Option<String> = conn.query_row(
        "SELECT accepted_carry_json FROM d5_allocations WHERE allocation_id=?1",
        [&reference.allocation],
        |row| row.get(0),
    )?;
    let accepted: AcceptedCarryState = serde_json::from_str(&json.ok_or(D5StoreError::Unknown)?)?;
    let proof = &accepted.proof;
    let refs = reference
        .receipt
        .refs
        .as_ref()
        .ok_or(D5StoreError::Unknown)?;
    let manifest = reference
        .receipt
        .manifest
        .as_ref()
        .ok_or(D5StoreError::Unknown)?;
    if proof.schema_version != 1
        || proof.receipt_id != reference.receipt.receipt_id
        || proof.manifest_digest != refs.manifest_digest
        || proof.archive_id != refs.archive_id.as_str()
        || proof.native_continuation_identity != reference.edge.native_continuation_identity
        || proof.row_version != proof.projection_digest.row_version
        || !matches!(
            proof.coverage_proof.as_slice(),
            [CoverageProofV1::Discharged { .. }]
        )
        || proof
            .members
            .iter()
            .map(|member| &member.identity)
            .ne(manifest.messages.iter().flat_map(|message| {
                message
                    .blocks
                    .iter()
                    .map(|block| &block.predecessor_identity)
            }))
        || proof.projection_digest.units.iter().any(|unit| {
            !accepted
                .units
                .iter()
                .any(|stored| stored.row_version == proof.row_version && stored.record == *unit)
        })
    {
        return Err(D5StoreError::Unknown);
    }
    Ok(())
}

#[path = "mid/d5_completion.rs"]
mod completion;
use completion::{certify_completion, validate_completion_on, Completion};

pub(crate) fn require_completion_version_on(
    conn: &Connection,
    allocation: &str,
    receipt: &ReceiptV1,
    edge: &LineageEdge,
    proof: &CarryProjectionV1,
    folded_frontier: Option<u64>,
) -> Result<(), D5StoreError> {
    if let Some(journal) = journal_on(conn, allocation)? {
        if journal.target.allocation != allocation
            || journal.target.receipt != *receipt
            || journal.target.edge != *edge
        {
            return Err(D5StoreError::Unknown);
        }
        if let Some(completion) = &journal.completion {
            completion.require_current_version(proof, folded_frontier)?;
        }
    }
    Ok(())
}
