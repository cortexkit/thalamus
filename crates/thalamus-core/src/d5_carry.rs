//! Returned-byte and final-outbound evidence. These checks do not mint custody:
//! the caller must also discharge every durable carry obligation before sending.

use crate::d5_normalize::{normalize_provider_block, normalize_scalar_content};
use crate::d5_protocol::*;
use crate::d5_returned::{ReturnedBlockV1, ReturnedMessageViewV1};
use serde::Serialize;
use serde_json::value::RawValue;
use sha2::{Digest as _, Sha256};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum D5Failure {
    Unavailable,
    CarryMissing,
    CarryMismatch,
    PostSealOverflow,
}

impl D5Failure {
    pub fn code(self) -> &'static str {
        match self {
            Self::Unavailable => "d5_preservation_unavailable",
            Self::CarryMissing => "d5_carry_proof_missing",
            Self::CarryMismatch => "d5_carry_proof_mismatch",
            Self::PostSealOverflow => "d5_post_seal_overflow",
        }
    }

    pub fn message(self) -> &'static str {
        match self {
            Self::Unavailable => "Context preservation is unavailable. This turn was not sent.",
            Self::CarryMissing => "Context preservation evidence is missing. This turn was not sent.",
            Self::CarryMismatch => "Context preservation evidence does not match this turn. This turn was not sent.",
            Self::PostSealOverflow => "The preserved context exceeds this turn's safe request budget. This turn was not sent.",
        }
    }
}

/// Identity stamps copied directly from one returned CK message's metadata.
#[derive(Debug, Clone)]
pub struct ReturnedIdentity {
    pub harness_id: Option<String>,
    pub ordinal: Option<u64>,
    pub synthetic: bool,
}

/// Construct only on a locally outstanding carry path. Encoded messages must be
/// the actual returned array before gateway markers, not archive or ingress data.
pub fn capture_returned<T: std::borrow::Borrow<RawValue>>(
    identities: &[ReturnedIdentity],
    encoded: &[T],
) -> Result<Vec<ReturnedMessageViewV1>, D5Failure> {
    #[derive(serde::Deserialize)]
    struct Message<'a> {
        role: String,
        #[serde(borrow)]
        content: &'a RawValue,
    }
    if identities.len() != encoded.len() {
        return Err(D5Failure::CarryMismatch);
    }
    let mut mids = std::collections::BTreeSet::new();
    for identity in identities {
        let Some(mid) = identity.harness_id.as_deref() else {
            return Err(D5Failure::CarryMismatch);
        };
        if !mids.insert(mid) || identity.synthetic != identity.ordinal.is_none() {
            return Err(D5Failure::CarryMismatch);
        }
    }
    identities
        .iter()
        .zip(encoded)
        .map(|(identity, raw)| {
            let message: Message<'_> =
                serde_json::from_str(raw.borrow().get()).map_err(|_| D5Failure::CarryMismatch)?;
            let blocks = if message.content.get().starts_with('"') {
                let text: String = serde_json::from_str(message.content.get())
                    .map_err(|_| D5Failure::CarryMismatch)?;
                vec![normalize_scalar_content(&text)]
            } else {
                let raw_blocks: Vec<&RawValue> = serde_json::from_str(message.content.get())
                    .map_err(|_| D5Failure::CarryMismatch)?;
                raw_blocks
                    .into_iter()
                    .map(|block| {
                        normalize_provider_block(&message.role, block)
                            .map_err(|_| D5Failure::CarryMismatch)
                    })
                    .collect::<Result<Vec<_>, _>>()?
            };
            Ok(ReturnedMessageViewV1 {
                harness_id: identity
                    .harness_id
                    .as_ref()
                    .map(Mid::new)
                    .transpose()
                    .map_err(|_| D5Failure::CarryMismatch)?,
                ordinal: identity.ordinal,
                synthetic: identity.synthetic,
                role: Role::from_wire(&message.role),
                blocks: blocks
                    .into_iter()
                    .enumerate()
                    .map(|(index, block)| ReturnedBlockV1 {
                        index: index as u64,
                        kind: block.kind,
                        bytes: block.bytes,
                    })
                    .collect(),
            })
        })
        .collect()
}

/// Actual returned bytes and the peer's real folded frontier for one pass.
#[derive(Debug)]
pub struct ReturnedCarryPass {
    pub messages: Vec<ReturnedMessageViewV1>,
    pub folded_frontier: Option<u64>,
}

/// Compare actual final provider messages with the validated pre-marker view.
/// Cache directives disappear through the shared block normalizer; the only
/// permitted extra message block is this request's exact pressure notice.
pub fn validate_rendered_body(
    returned: &ReturnedCarryPass,
    body: &[u8],
    notice: Option<&crate::Channel2Directive>,
) -> Result<(), D5Failure> {
    #[derive(serde::Deserialize)]
    struct Envelope<'a> {
        #[serde(borrow)]
        messages: Vec<&'a RawValue>,
    }
    let envelope: Envelope<'_> =
        serde_json::from_slice(body).map_err(|_| D5Failure::CarryMismatch)?;
    let identities = returned
        .messages
        .iter()
        .map(|message| ReturnedIdentity {
            harness_id: message.harness_id.as_ref().map(ToString::to_string),
            ordinal: message.ordinal,
            synthetic: message.synthetic,
        })
        .collect::<Vec<_>>();
    let actual = capture_returned(&identities, &envelope.messages)?;
    let notice_target = returned
        .messages
        .iter()
        .rposition(|message| message.role == Role::User);
    for (position, (expected, actual)) in returned.messages.iter().zip(&actual).enumerate() {
        if actual.role != expected.role
            || actual.blocks.len() < expected.blocks.len()
            || actual.blocks[..expected.blocks.len()] != expected.blocks
        {
            return Err(D5Failure::CarryMismatch);
        }
        let extra = &actual.blocks[expected.blocks.len()..];
        if extra.is_empty() {
            continue;
        }
        let Some(notice) = notice.filter(|notice| !notice.text.is_empty()) else {
            return Err(D5Failure::CarryMismatch);
        };
        let expected_notice = normalize_scalar_content(&format!(
            "<system-reminder>\n{}\n</system-reminder>",
            notice.text
        ));
        if notice_target != Some(position)
            || extra.len() != 1
            || extra[0].index != expected.blocks.len() as u64
            || extra[0].kind != expected_notice.kind
            || extra[0].bytes != expected_notice.bytes
        {
            return Err(D5Failure::CarryMismatch);
        }
    }
    Ok(())
}

const INLINE_BYTES: usize = 1_048_576;
const FRAME_BYTES: usize = 67_108_864;

/// An immutable body paired with an authenticated, matching capacity result.
/// It conveys no receipt permission and must not be composed further after checking.
pub struct CheckedOutbound {
    bytes: bytes::Bytes,
    pub estimate: CapacityEstimateV1,
}

impl CheckedOutbound {
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
    pub fn bind(
        self,
        envelope: EnvelopeRecordV1,
    ) -> Result<crate::d5_authorization::CheckedBody, crate::mid::d5_store::D5StoreError> {
        crate::d5_authorization::CheckedBody::new(self.bytes, self.estimate, envelope)
    }
}

fn digest(bytes: &[u8]) -> Digest {
    Digest::from_hash(&Sha256::digest(bytes))
}

pub(crate) fn encoded_frame_size<T: Serialize>(op: &str, request: &T) -> Result<usize, D5Failure> {
    #[derive(Serialize)]
    struct Operation<'a, T> {
        op: &'a str,
        #[serde(flatten)]
        request: &'a T,
    }
    encoded_value_size(&Operation { op, request }, FRAME_BYTES)
}

pub(crate) fn encoded_value_size<T: Serialize>(
    value: &T,
    limit: usize,
) -> Result<usize, D5Failure> {
    struct Count {
        size: usize,
        limit: usize,
    }
    impl std::io::Write for Count {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.size = self
                .size
                .checked_add(bytes.len())
                .filter(|length| *length <= self.limit)
                .ok_or_else(|| std::io::Error::other("lineage frame exceeds bound"))?;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count { size: 0, limit };
    serde_json::to_writer(&mut count, value).map_err(|_| D5Failure::Unavailable)?;
    Ok(count.size)
}

pub(crate) fn frame_fits<T: Serialize>(op: &str, request: &T) -> Result<(), D5Failure> {
    encoded_frame_size(op, request).map(|_| ())
}

/// Check exactly the final body, after every gateway addition. Scope facts must
/// come from authenticated scope.open and current admission, never a ticket fallback.
pub async fn check_final_body(
    client: &dyn D5LineageClient,
    envelope: &EnvelopeRecordV1,
    bytes: bytes::Bytes,
) -> Result<CheckedOutbound, D5Failure> {
    let scope = ScopeRequest {
        predecessor_key: envelope.predecessor_key.clone(),
        agent: envelope.agent.clone(),
    };
    let incarnation = envelope.incarnation;
    let model = envelope.model.clone();
    let geometry = envelope.geometry.clone();
    if bytes.len() > FRAME_BYTES {
        return Err(D5Failure::PostSealOverflow);
    }
    let body_digest = digest(&bytes);
    let body = if bytes.len() <= INLINE_BYTES {
        CapacityBody::Inline {
            bytes: {
                let _ordinary_work = crate::d5_instrument::NormalCaptureSpan::enter();
                bytes.clone()
            },
        }
    } else {
        let mut begin = CapacityBeginRequest {
            predecessor_key: scope.predecessor_key.clone(),
            agent: scope.agent.clone(),
            incarnation,
            total_bytes: bytes.len() as u64,
            total_chunks: bytes.len().div_ceil(INLINE_BYTES) as u64,
            digest: body_digest.clone(),
            expected_open: None,
        };
        frame_fits("capacity.begin", &begin)?;
        let first = client
            .capacity_begin(begin.clone())
            .await
            .map_err(|_| D5Failure::Unavailable)?;
        let result = match first {
            BeginResult::Refused {
                refusal:
                    Refusal {
                        reason: RefusalReason::UploadConflict,
                        details: RefusalDetails::Live { upload_id, .. },
                        ..
                    },
            } => {
                // One authoritative replacement attempt, not an unbounded retry loop.
                begin.expected_open = Some(upload_id);
                frame_fits("capacity.begin", &begin)?;
                client
                    .capacity_begin(begin)
                    .await
                    .map_err(|_| D5Failure::Unavailable)?
            }
            result => result,
        };
        let upload_id = match result {
            BeginResult::Begun { upload_id } => upload_id,
            _ => return Err(D5Failure::Unavailable),
        };
        for (seq, chunk) in bytes.chunks(INLINE_BYTES).enumerate() {
            let request = PutRequest {
                upload_id: upload_id.clone(),
                seq: seq as u64,
                bytes: chunk.to_vec(),
            };
            frame_fits("capacity.put", &request)?;
            match client
                .capacity_put(request)
                .await
                .map_err(|_| D5Failure::Unavailable)?
            {
                PutResult::Stored {
                    seq: accepted,
                    chunk_digest,
                } if accepted == seq as u64 && chunk_digest == digest(chunk) => {}
                _ => return Err(D5Failure::Unavailable),
            }
        }
        let finish = FinishRequest {
            upload_id: upload_id.clone(),
            digest: body_digest.clone(),
        };
        frame_fits("capacity.finish", &finish)?;
        let upload_ref = match client
            .capacity_finish(finish)
            .await
            .map_err(|_| D5Failure::Unavailable)?
        {
            FinishResult::Finished { upload }
                if upload.upload_id == upload_id
                    && upload.digest == body_digest
                    && upload.total_bytes == bytes.len() as u64 =>
            {
                upload
            }
            _ => return Err(D5Failure::Unavailable),
        };
        CapacityBody::Upload { upload_ref }
    };
    let request = CapacityCheckRequest {
        predecessor_key: scope.predecessor_key,
        agent: scope.agent,
        incarnation,
        body,
        model: model.clone(),
        geometry: geometry.clone(),
    };
    {
        let _ordinary_work = crate::d5_instrument::NormalCaptureSpan::enter();
        frame_fits("capacity.check", &request)?;
    }
    let estimate = match client
        .capacity_check(request)
        .await
        .map_err(|_| D5Failure::Unavailable)?
    {
        CapacityResult::Checked { estimate } => estimate,
        _ => return Err(D5Failure::Unavailable),
    };
    if estimate.schema_version != 1
        || estimate.body_sha256 != body_digest
        || estimate.body_bytes != bytes.len() as u64
        || estimate.model != model
        || estimate.geometry_wire != geometry
        || estimate.reserve_accounting != geometry.reserve_accounting
        || estimate.estimator.identity != "mc-tokenizer"
        || estimate.estimator.version.is_empty()
        || estimate.soft_bounded != geometry.usable_soft.min(geometry.usable_hard)
    {
        return Err(D5Failure::Unavailable);
    }
    if estimate.fit == CapacityFit::Fits {
        crate::d5_authorization::validate_body(&bytes, &estimate, envelope)
            .map_err(|_| D5Failure::Unavailable)?;
    } else {
        validate_estimate_fit(&estimate)?;
    }
    Ok(CheckedOutbound { bytes, estimate })
}

fn validate_estimate_fit(estimate: &CapacityEstimateV1) -> Result<(), D5Failure> {
    let geometry = &estimate.geometry_wire;
    let reserve = match &estimate.reserve {
        Known::Known { value }
            if value.model == estimate.model && value.source == ReserveSource::Config =>
        {
            value.tokens
        }
        _ => return Err(D5Failure::Unavailable),
    };
    let hard_required = estimate
        .x
        .checked_add(reserve)
        .ok_or(D5Failure::PostSealOverflow)?;
    let fit_soft = match geometry.reserve_accounting {
        ReserveAccounting::OnceCarved => Some(estimate.soft_bounded),
        ReserveAccounting::NoneDeclared => estimate.soft_bounded.checked_sub(reserve),
    };
    let fits = reserve <= estimate.soft_bounded
        && fit_soft.is_some_and(|soft| estimate.x <= soft)
        && hard_required <= geometry.usable_hard;
    match &estimate.fit {
        CapacityFit::Fits if fits => Ok(()),
        CapacityFit::Overflow {
            hard_required: reported,
        } if !fits && *reported == hard_required => Err(D5Failure::PostSealOverflow),
        _ => Err(D5Failure::Unavailable),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    struct Peer {
        request: CapacityCheckRequest,
        result: CapacityResult,
        seen: Mutex<Vec<CapacityCheckRequest>>,
        upload: Option<UploadProbe>,
    }

    struct UploadProbe {
        bytes: Vec<u8>,
        begins: Mutex<Vec<CapacityBeginRequest>>,
        chunks: Mutex<Vec<Vec<u8>>>,
        finished: std::sync::atomic::AtomicBool,
    }

    impl UploadProbe {
        fn reference(&self) -> UploadRef {
            UploadRef {
                upload_id: UploadId::new("capacity-begin-upload-0001").unwrap(),
                digest: Digest::new(format!("{:x}", Sha256::digest(&self.bytes))).unwrap(),
                total_bytes: self.bytes.len() as u64,
            }
        }
    }

    #[async_trait::async_trait]
    impl D5LineageClient for Peer {
        async fn capacity_check(
            &self,
            request: CapacityCheckRequest,
        ) -> Result<CapacityResult, D5ClientError> {
            if let Some(upload) = &self.upload {
                let mut expected = self.request.clone();
                expected.body = CapacityBody::Upload {
                    upload_ref: upload.reference(),
                };
                assert_eq!(request, expected);
                assert!(upload.finished.load(std::sync::atomic::Ordering::SeqCst));
                self.seen.lock().unwrap().push(request);
                // This transport control supplies no invented estimate for its body.
                return Err(D5ClientError::Timeout);
            }
            assert_eq!(request, self.request);
            self.seen.lock().unwrap().push(request);
            Ok(self.result.clone())
        }
        async fn scope_open(&self, _: ScopeRequest) -> Result<ScopeResult, D5ClientError> {
            panic!("unexpected scope operation")
        }
        async fn ticket(&self, _: TicketRequest) -> Result<TicketResult, D5ClientError> {
            panic!("capacity never samples an attempt ticket")
        }
        async fn prepare(&self, _: PrepareRequest) -> Result<PrepareResult, D5ClientError> {
            panic!("capacity never prepares a receipt")
        }
        async fn resolve(&self, _: ResolveRequest) -> Result<ResolveResult, D5ClientError> {
            panic!("unexpected resolve")
        }
        async fn redeem(&self, _: RedeemRequest) -> Result<RedeemResult, D5ClientError> {
            panic!("unexpected redeem")
        }
        async fn release(&self, _: ReleaseRequest) -> Result<ReleaseResult, D5ClientError> {
            panic!("unexpected release")
        }
        async fn cancel(&self, _: CancelRequest) -> Result<CancelResult, D5ClientError> {
            panic!("unexpected cancel")
        }
        async fn begin(&self, _: BeginRequest) -> Result<BeginResult, D5ClientError> {
            panic!("capacity must not use lineage upload ownership")
        }
        async fn put(&self, _: PutRequest) -> Result<PutResult, D5ClientError> {
            panic!("unexpected lineage put")
        }
        async fn finish(&self, _: FinishRequest) -> Result<FinishResult, D5ClientError> {
            panic!("unexpected lineage finish")
        }
        async fn capacity_begin(
            &self,
            request: CapacityBeginRequest,
        ) -> Result<BeginResult, D5ClientError> {
            let upload = self
                .upload
                .as_ref()
                .expect("small actual body must remain inline");
            assert_eq!(request.predecessor_key, self.request.predecessor_key);
            assert_eq!(request.agent, self.request.agent);
            assert_eq!(request.incarnation, self.request.incarnation);
            assert_eq!(request.total_bytes, upload.bytes.len() as u64);
            assert_eq!(
                request.total_chunks,
                upload.bytes.len().div_ceil(1_048_576) as u64
            );
            assert_eq!(request.digest, upload.reference().digest);
            let mut begins = upload.begins.lock().unwrap();
            let first = begins.is_empty();
            if first {
                assert!(request.expected_open.is_none());
            } else {
                assert_eq!(
                    request.expected_open.as_ref().unwrap().as_str(),
                    "abandoned-upload"
                );
            }
            begins.push(request);
            if first {
                Ok(BeginResult::Refused {
                    refusal: Refusal {
                        reason: RefusalReason::UploadConflict,
                        receipt_id: None,
                        details: RefusalDetails::Live {
                            upload_id: UploadId::new("abandoned-upload").unwrap(),
                            digest: Digest::new(format!("{:x}", Sha256::digest(b"prior body")))
                                .unwrap(),
                        },
                    },
                })
            } else {
                Ok(BeginResult::Begun {
                    upload_id: upload.reference().upload_id,
                })
            }
        }
        async fn capacity_put(&self, request: PutRequest) -> Result<PutResult, D5ClientError> {
            let upload = self
                .upload
                .as_ref()
                .expect("small actual body must remain inline");
            assert_eq!(request.upload_id, upload.reference().upload_id);
            let mut chunks = upload.chunks.lock().unwrap();
            assert_eq!(request.seq as usize, chunks.len());
            assert_eq!(
                request.bytes,
                upload.bytes.chunks(1_048_576).nth(chunks.len()).unwrap()
            );
            let chunk_digest =
                Digest::new(format!("{:x}", Sha256::digest(&request.bytes))).unwrap();
            chunks.push(request.bytes);
            Ok(PutResult::Stored {
                seq: request.seq,
                chunk_digest,
            })
        }
        async fn capacity_finish(
            &self,
            request: FinishRequest,
        ) -> Result<FinishResult, D5ClientError> {
            let upload = self
                .upload
                .as_ref()
                .expect("small actual body must remain inline");
            assert_eq!(request.upload_id, upload.reference().upload_id);
            assert_eq!(request.digest, upload.reference().digest);
            assert_eq!(upload.chunks.lock().unwrap().concat(), upload.bytes);
            upload
                .finished
                .store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(FinishResult::Finished {
                upload: upload.reference(),
            })
        }
    }

    fn inline_fixture() -> Peer {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../docs/contracts/d5-preservation/55f7a8771/capacity-estimate-vectors-v1.json"
        ))
        .unwrap();
        let case = fixture["capacity_check_vectors"]
            .as_array()
            .unwrap()
            .iter()
            .find(|case| case["id"] == "C01_inline_checked_fits")
            .unwrap();
        let request: WireBytes =
            serde_json::from_value(case["request_bytes_base64"].clone()).unwrap();
        let result: WireBytes =
            serde_json::from_value(case["expected_bytes_base64"].clone()).unwrap();
        let LineageRequest::CapacityCheck { request } = serde_json::from_slice(&request.0).unwrap()
        else {
            panic!("capacity fixture request")
        };
        let LineageResponse::CapacityCheck { result } = serde_json::from_slice(&result.0).unwrap()
        else {
            panic!("capacity fixture response")
        };
        Peer {
            request,
            result,
            seen: Mutex::new(Vec::new()),
            upload: None,
        }
    }

    async fn check(
        peer: &Peer,
        bytes: impl Into<bytes::Bytes>,
    ) -> Result<CheckedOutbound, D5Failure> {
        let bytes = bytes.into();
        let mut framed = Sha256::new();
        framed.update(25_u32.to_be_bytes());
        framed.update(b"mc.d5.envelope-request.v1");
        framed.update(1_u32.to_be_bytes());
        framed.update((bytes.len() as u64).to_be_bytes());
        framed.update(&bytes);
        let envelope = EnvelopeRecordV1 {
            schema_version: 1,
            envelope_id: EnvelopeId::new("capacity-unit-envelope").unwrap(),
            request_id: RequestId::new("capacity-unit-request").unwrap(),
            request_sha256: Digest::new(format!("{:x}", framed.finalize())).unwrap(),
            captured_at: "2026-09-14T00:00:00.000Z".to_owned(),
            model: peer.request.model.clone(),
            system_bytes: KnownBytes::Unknown {
                reason: "absent in capacity fixture".to_owned(),
            },
            tools_bytes: KnownBytes::Unknown {
                reason: "absent in capacity fixture".to_owned(),
            },
            geometry: peer.request.geometry.clone(),
            profile: ProfileId::new("claude-code-anthropic").unwrap(),
            guidance_surface: digest(b""),
            tool_surface: digest(b""),
            system_surface: digest(b""),
            session_id: SessionId::new("capacity-unit-session").unwrap(),
            agent: peer.request.agent.clone(),
            lineage_id: LineageId::new("capacity-unit-lineage").unwrap(),
            predecessor_key: peer.request.predecessor_key.clone(),
            incarnation: peer.request.incarnation,
            gateway_boot_id: BootId::new("capacity-unit-boot").unwrap(),
            ingress_sequence: 1,
            reserve_accounting: peer.request.geometry.reserve_accounting.clone(),
        };
        check_final_body(peer, &envelope, bytes).await
    }

    #[test]
    fn d5_budget_preserves_once_carved_and_none_declared() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../docs/contracts/d5-preservation/55f7a8771/capacity-estimate-vectors-v1.json"
        ))
        .unwrap();
        for (id, expected) in [
            ("C02_once_soft_boundary_fits", Ok(())),
            (
                "C03_once_soft_boundary_plus_one_overflows",
                Err(D5Failure::PostSealOverflow),
            ),
            ("C04_none_soft_boundary_fits", Ok(())),
            (
                "C05_none_soft_boundary_plus_one_overflows",
                Err(D5Failure::PostSealOverflow),
            ),
            ("C06_hard_boundary_fits", Ok(())),
            (
                "C07_hard_boundary_plus_one_overflows",
                Err(D5Failure::PostSealOverflow),
            ),
        ] {
            let case = fixture["capacity_check_vectors"]
                .as_array()
                .unwrap()
                .iter()
                .find(|case| case["id"] == id)
                .unwrap();
            let wire: WireBytes =
                serde_json::from_value(case["expected_bytes_base64"].clone()).unwrap();
            let LineageResponse::CapacityCheck {
                result: CapacityResult::Checked { estimate },
            } = serde_json::from_slice(&wire.0).unwrap()
            else {
                panic!("expected checked fixture")
            };
            assert_eq!(validate_estimate_fit(&estimate), expected, "{id}");
        }
    }

    #[test]
    fn d5_geometry_pairs_match_configured_and_headers() {
        for (configured, headers, expected) in [
            (167_000, Vec::new(), (167_000, 200_000)),
            (
                167_000,
                vec![(
                    "anthropic-beta".to_owned(),
                    "context-1m-2025-08-07".to_owned(),
                )],
                (1_000_000, 1_000_000),
            ),
            (250_000, Vec::new(), (250_000, 200_000)),
        ] {
            let geometry = crate::proxy::geometry_for_request(configured, &headers);
            assert_eq!((geometry.usable_soft, geometry.usable_hard), expected);
        }
    }

    #[test]
    fn d5_geometry_does_not_deduct_reserve() {
        let geometry = crate::proxy::geometry_for_request(180_000, &[]);
        assert_eq!(geometry.usable_soft, 180_000);
        assert_eq!(geometry.usable_hard, 200_000);
    }

    #[tokio::test]
    async fn d5_capacity_checks_exact_final_body_against_independent_peer_bytes() {
        let peer = inline_fixture();
        let CapacityBody::Inline { bytes } = &peer.request.body else {
            panic!("inline fixture")
        };
        let checked = check(&peer, bytes.clone()).await.unwrap();
        assert_eq!(checked.bytes(), br#"{"messages":[]}"#);
        assert_eq!(checked.estimate.x, 2);
        assert_eq!(peer.seen.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn d5_capacity_stale_digest_or_unknown_estimate_never_authorizes_send() {
        for corruption in ["digest", "geometry", "reserve", "unknown", "fit"] {
            let mut peer = inline_fixture();
            let CapacityResult::Checked { estimate } = &mut peer.result else {
                panic!("checked fixture")
            };
            match corruption {
                "digest" => estimate.body_sha256 = digest(b"different body"),
                "geometry" => estimate.geometry_wire.usable_soft += 1,
                "reserve" => {
                    estimate.reserve = Known::Unknown {
                        reason: "unavailable".to_owned(),
                    }
                }
                "unknown" => {
                    estimate.fit = CapacityFit::Unknown {
                        reason: CapacityUnknownReason::EstimatorUnavailable,
                    }
                }
                "fit" => estimate.x = 220_001,
                _ => unreachable!(),
            }
            let CapacityBody::Inline { bytes } = &peer.request.body else {
                panic!("inline fixture")
            };
            assert!(
                matches!(
                    check(&peer, bytes.clone()).await,
                    Err(D5Failure::Unavailable)
                ),
                "{corruption}"
            );
            assert_eq!(peer.seen.lock().unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn d5_capacity_upload_replaces_only_named_open_and_checks_finished_bytes() {
        let mut peer = inline_fixture();
        let body = serde_json::to_vec(
            &serde_json::json!({"messages":[{"role":"user","content":"x".repeat(1_200_000)}]}),
        )
        .unwrap();
        peer.upload = Some(UploadProbe {
            bytes: body.clone(),
            begins: Mutex::new(Vec::new()),
            chunks: Mutex::new(Vec::new()),
            finished: std::sync::atomic::AtomicBool::new(false),
        });
        assert!(matches!(
            check(&peer, body).await,
            Err(D5Failure::Unavailable)
        ));
        let upload = peer.upload.as_ref().unwrap();
        assert_eq!(upload.begins.lock().unwrap().len(), 2);
        assert_eq!(upload.chunks.lock().unwrap().len(), 2);
        assert_eq!(peer.seen.lock().unwrap().len(), 1);
    }

    #[test]
    fn d5_returned_capture_uses_actual_stamps_without_synthetic_source_ordinals() {
        let identities = vec![
            ReturnedIdentity {
                harness_id: Some("mc_m0".to_owned()),
                ordinal: None,
                synthetic: true,
            },
            ReturnedIdentity {
                harness_id: Some("ccm-10".to_owned()),
                ordinal: Some(0),
                synthetic: false,
            },
        ];
        let encoded = vec![
            RawValue::from_string(r#"{"role":"user","content":"prefix"}"#.to_owned()).unwrap(),
            RawValue::from_string(r#"{"role":"user","content":[{"type":"text","text":"kept"},{ "type":"future", "n":1e999 }]}"#.to_owned()).unwrap(),
        ];
        let returned = capture_returned(&identities, &encoded).unwrap();
        assert_eq!(returned[0].ordinal, None);
        assert_eq!(returned[0].blocks[0].bytes, br#"{"text":"prefix"}"#);
        assert_eq!(returned[1].harness_id.as_ref().unwrap().as_str(), "ccm-10");
        assert_eq!(returned[1].ordinal, Some(0));
        assert_eq!(returned[1].blocks[0].bytes, br#"{"text":"kept"}"#);
        assert_eq!(returned[1].blocks[1].index, 1);
        assert_eq!(
            returned[1].blocks[1].bytes,
            br#"{ "type":"future", "n":1e999 }"#
        );
    }
}
