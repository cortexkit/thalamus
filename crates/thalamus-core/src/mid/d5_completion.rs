//! Compact, immutable evidence produced only after full current-byte validation.
//! Reading a boundary checks its frozen roster and reference bindings, not a new carry pass.

use super::*;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Completion {
    evidence: Certificate,
    checksum: Digest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Certificate {
    proof: CarryProjectionV1,
    #[serde(deserialize_with = "required_option")]
    folded_frontier: Option<u64>,
    units: Vec<UnitWitness>,
    members: Vec<MemberWitness>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Coordinate {
    message_position: u64,
    mid: Mid,
    index: u64,
    #[serde(deserialize_with = "required_option")]
    ordinal: Option<u64>,
    synthetic: bool,
    role: Role,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PresentWitness {
    coordinate: Coordinate,
    kind: BlockKind,
    served: ManifestBlockSource,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct UnitWitness {
    unit: UnitKey,
    projection_sha256: Digest,
    served: ManifestBlockSource,
    #[serde(deserialize_with = "required_option")]
    coordinate: Option<Coordinate>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MemberWitness {
    original_allocation: String,
    origin_address: BlockIdentity,
    target_address: BlockIdentity,
    #[serde(deserialize_with = "required_option")]
    present: Option<PresentWitness>,
}

struct MappedMember<'a> {
    origin: &'a Reference,
    before_message: &'a ManifestMessageV1,
    before: &'a ManifestBlockV1,
    after_message: &'a ManifestMessageV1,
    after: &'a ManifestBlockV1,
}

fn mapped_members(journal: &Journal) -> Result<Vec<MappedMember<'_>>, D5StoreError> {
    let mut mapped = Vec::new();
    let target = journal
        .target
        .receipt
        .manifest
        .as_ref()
        .ok_or(D5StoreError::Unknown)?;
    for origin in journal
        .origins
        .iter()
        .filter(|origin| journal.required_allocations.contains(&origin.allocation))
    {
        validate_mapping(origin, &journal.target, None)?;
        let original = origin
            .receipt
            .manifest
            .as_ref()
            .ok_or(D5StoreError::Unknown)?;
        let before = original
            .messages
            .iter()
            .flat_map(|message| message.blocks.iter().map(move |block| (message, block)));
        let after = target.messages.iter().flat_map(|message| message.blocks.iter().map(move |block| (message, block))).filter(|(_, block)| matches!(&block.provenance, ManifestProvenance::InheritedFrom { receipt_id, .. } if receipt_id == &origin.receipt.receipt_id));
        for ((before_message, before), (after_message, after)) in before.zip(after) {
            mapped.push(MappedMember {
                origin,
                before_message,
                before,
                after_message,
                after,
            });
        }
    }
    Ok(mapped)
}

fn address(message: &ManifestMessageV1, block: &ManifestBlockV1) -> BlockIdentity {
    BlockIdentity {
        mid: message.native_mid.clone(),
        index: block.index,
        ordinal: message.ordinal,
    }
}

fn locate<'a>(
    returned: &'a [ReturnedMessageViewV1],
    mid: &Mid,
    index: u64,
) -> Option<(Coordinate, &'a crate::d5_returned::ReturnedBlockV1)> {
    let (position, message) = returned
        .iter()
        .enumerate()
        .find(|(_, message)| message.harness_id.as_ref() == Some(mid))?;
    let block = message.blocks.get(usize::try_from(index).ok()?)?;
    Some((
        Coordinate {
            message_position: position as u64,
            mid: mid.clone(),
            index,
            ordinal: message.ordinal,
            synthetic: message.synthetic,
            role: message.role.clone(),
        },
        block,
    ))
}

fn served(bytes: &[u8]) -> ManifestBlockSource {
    ManifestBlockSource {
        len: bytes.len() as u64,
        sha256: served_digest(bytes),
    }
}

fn checksum(evidence: &Certificate) -> Result<Digest, D5StoreError> {
    use sha2::{Digest as _, Sha256};
    let encoded = crate::canonical::canonical_json_bytes(&serde_json::to_value(evidence)?);
    Ok(Digest::from_hash(&Sha256::digest(domain_preimage(
        "thalamus.d5.local-completion.v1",
        1,
        &encoded,
    ))))
}

pub(super) fn certify_completion(
    journal: &Journal,
    pass: &PassEvidence,
) -> Result<Completion, D5StoreError> {
    let mut units = Vec::new();
    for unit in &pass.proof.projection_digest.units {
        let (coordinate, bytes) = match &unit.locator {
            Some(locator) => {
                let (coordinate, block) = locate(&pass.returned, &locator.mid, locator.index)
                    .ok_or(D5StoreError::SealMaterialMismatch)?;
                (Some(coordinate), block.bytes.as_slice())
            }
            None => (None, &[][..]),
        };
        units.push(UnitWitness {
            unit: unit.unit.clone(),
            projection_sha256: unit_projection_digest(
                unit.unit.as_str(),
                pass.proof.row_version,
                bytes,
            ),
            served: served(bytes),
            coordinate,
        });
    }
    let members = mapped_members(journal)?
        .into_iter()
        .map(|member| {
            let present = locate(
                &pass.returned,
                &member.after_message.native_mid,
                member.after.index,
            )
            .map(|(coordinate, block)| PresentWitness {
                coordinate,
                kind: block.kind.clone(),
                served: served(&block.bytes),
            });
            MemberWitness {
                original_allocation: member.origin.allocation.clone(),
                origin_address: address(member.before_message, member.before),
                target_address: address(member.after_message, member.after),
                present,
            }
        })
        .collect();
    let evidence = Certificate {
        proof: pass.proof.clone(),
        folded_frontier: pass.folded_frontier,
        units,
        members,
    };
    Ok(Completion {
        checksum: checksum(&evidence)?,
        evidence,
    })
}

pub(super) fn validate_completion_on(
    conn: &Connection,
    journal: &Journal,
    completion: &Completion,
) -> Result<(), D5StoreError> {
    validate_roster_on(conn, journal)?;
    let evidence = &completion.evidence;
    if checksum(evidence)? != completion.checksum {
        return Err(D5StoreError::Unknown);
    }
    let target = &journal.target;
    let manifest = target
        .receipt
        .manifest
        .as_ref()
        .ok_or(D5StoreError::Unknown)?;
    let refs = target.receipt.refs.as_ref().ok_or(D5StoreError::Unknown)?;
    let proof = &evidence.proof;
    if proof.schema_version != 1
        || proof.receipt_id != target.receipt.receipt_id
        || proof.archive_id != refs.archive_id.as_str()
        || proof.manifest_digest != refs.manifest_digest
        || proof.native_continuation_identity != target.edge.native_continuation_identity
        || proof.row_version != proof.projection_digest.row_version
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
        || proof.projection_digest.units.len() != evidence.units.len()
    {
        return Err(D5StoreError::Unknown);
    }
    for (index, (unit, witness)) in proof
        .projection_digest
        .units
        .iter()
        .zip(&evidence.units)
        .enumerate()
    {
        if unit.unit != witness.unit
            || unit.sha256 != witness.projection_sha256
            || unit.coverage.start > unit.coverage.end
            || proof.projection_digest.units[..index]
                .iter()
                .any(|prior| prior.unit == unit.unit)
        {
            return Err(D5StoreError::Unknown);
        }
        match (&unit.locator, &witness.coordinate) {
            (Some(locator), Some(coordinate))
                if locator.mid == coordinate.mid && locator.index == coordinate.index => {}
            (None, None) if witness.served == served(&[]) => {}
            _ => return Err(D5StoreError::Unknown),
        }
        if matches!(unit.kind, UnitKindV1::Compartment { .. })
            && (witness.served.len == 0
                || witness.coordinate.as_ref().is_none_or(|coordinate| {
                    coordinate.role != Role::User
                        || !coordinate.synthetic
                        || coordinate.ordinal.is_some()
                        || manifest
                            .messages
                            .iter()
                            .any(|message| message.native_mid == coordinate.mid)
                }))
        {
            return Err(D5StoreError::Unknown);
        }
    }
    let mapped = mapped_members(journal)?;
    if mapped.len() != evidence.members.len() {
        return Err(D5StoreError::Unknown);
    }
    for (member, witness) in mapped.iter().zip(&evidence.members) {
        if witness.original_allocation != member.origin.allocation
            || witness.origin_address != address(member.before_message, member.before)
            || witness.target_address != address(member.after_message, member.after)
        {
            return Err(D5StoreError::Unknown);
        }
        if let Some(present) = &witness.present {
            let coordinate = &present.coordinate;
            if coordinate.mid != member.after_message.native_mid
                || coordinate.index != member.after.index
                || coordinate.ordinal != Some(member.after_message.ordinal)
                || coordinate.synthetic
                || coordinate.role != member.after_message.role
            {
                return Err(D5StoreError::Unknown);
            }
        }
        match &member.after.applied_unit {
            Some(key) => {
                let index = evidence
                    .units
                    .iter()
                    .position(|unit| &unit.unit == key)
                    .ok_or(D5StoreError::Unknown)?;
                let unit = &proof.projection_digest.units[index];
                let validated = &evidence.units[index];
                if unit.coverage.start > member.after.predecessor_identity.ordinal
                    || unit.coverage.end < member.after.predecessor_identity.ordinal
                    || validated.served != member.after.served
                {
                    return Err(D5StoreError::Unknown);
                }
                if let Some(present) = &witness.present {
                    if unit.kind != UnitKindV1::Reduction
                        || validated.coordinate.as_ref() != Some(&present.coordinate)
                        || validated.served != present.served
                    {
                        return Err(D5StoreError::Unknown);
                    }
                }
            }
            None => {
                let present = witness.present.as_ref().ok_or(D5StoreError::Unknown)?;
                if present.served != member.after.served || present.kind != member.after.kind
                    || !proof.members.iter().any(|entry| entry.identity == member.after.predecessor_identity && matches!(&entry.validation, CarryMemberValidationV1::Frozen { served_sha256 } if served_sha256 == &member.after.served.sha256)) { return Err(D5StoreError::Unknown); }
            }
        }
    }
    Ok(())
}

impl Completion {
    pub(super) fn require_current_version(
        &self,
        proof: &CarryProjectionV1,
        folded_frontier: Option<u64>,
    ) -> Result<(), D5StoreError> {
        if checksum(&self.evidence)? != self.checksum {
            return Err(D5StoreError::Unknown);
        }
        if proof.row_version < self.evidence.proof.row_version
            || (proof.row_version == self.evidence.proof.row_version
                && (proof != &self.evidence.proof
                    || folded_frontier != self.evidence.folded_frontier))
        {
            return Err(D5StoreError::SealMaterialMismatch);
        }
        Ok(())
    }
}
