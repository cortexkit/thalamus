use cortexkit_trust::{HistoryEvidence, Purpose, RefusalKind, VerifiedKeyList, VerifyingKey};
use ed25519_dalek::Signature;
use jiff::Timestamp;
use serde::Deserialize;
use sha2::{Digest, Sha256};

use super::{trust, Document, Trust};

const DOMAIN: &[u8] = b"harness-versions/v1\0";
pub(super) const MAX_ENVELOPE_BYTES: usize = 1_048_576;
const MAX_DOCUMENT_BYTES: usize = 262_144;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    document: String,
    key_id: String,
    signature: String,
}

#[derive(Debug)]
pub(super) struct VerifiedEnvelope {
    pub document: Document,
    pub digest: [u8; 32],
    key_id: String,
    signature: Signature,
    key: VerifyingKey,
}

impl VerifiedEnvelope {
    pub fn read(bytes: &[u8], trust: Option<&Trust>, now: Timestamp) -> Result<Self, String> {
        if bytes.len() > MAX_ENVELOPE_BYTES {
            return Err("list envelope is too large".into());
        }
        // Serde can also deserialize a struct from a positional array; the wire format cannot.
        if bytes.iter().find(|byte| !byte.is_ascii_whitespace()) != Some(&b'{') {
            return Err("list envelope must be a JSON object".into());
        }
        let wire: Envelope =
            serde_json::from_slice(bytes).map_err(|why| format!("invalid list envelope: {why}"))?;
        if wire.document.len() > MAX_DOCUMENT_BYTES {
            return Err("list document is too large".into());
        }
        if wire.key_id.len() != 16 || !wire.key_id.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err("list envelope key_id must be 16 hex digits".into());
        }
        let signature = Signature::from_bytes(
            &decode_hex(&wire.signature).ok_or("list envelope signature must be 128 hex digits")?,
        );
        let digest = Sha256::digest(wire.document.as_bytes()).into();
        let (key, history_seq) = resolve_key(trust, &wire.key_id, &digest)?;
        verify_signature(&key, &digest, &signature)?;
        let document = Document::parse(&wire.document, now)?;
        check_history_seq(history_seq, &document)?;
        Ok(Self {
            document,
            digest,
            key_id: wire.key_id,
            signature,
            key,
        })
    }

    pub fn revalidate(&self, trust: Option<&Trust>, now: Timestamp) -> Result<(), String> {
        let (key, history_seq) = resolve_key(trust, &self.key_id, &self.digest)?;
        // The signed bytes are immutable; the signature only needs rechecking for a different key.
        if key != self.key {
            verify_signature(&key, &self.digest, &self.signature)?;
        }
        check_history_seq(history_seq, &self.document)?;
        self.document.check_current(now)
    }
}

fn resolve_key(
    trust: Option<&Trust>,
    key_id: &str,
    digest: &[u8; 32],
) -> Result<(VerifyingKey, Option<u64>), String> {
    let trust = match trust.ok_or("no key is trusted for harness versions")? {
        Trust::Fleet(keys) => keys,
        Trust::BuiltIn => return Ok((trust::built_in(key_id)?, None)),
    };
    let purpose = Purpose::HarnessVersions;
    match trust.for_new(&purpose, key_id) {
        Ok(key) => Ok((key, None)),
        Err(why) if matches!(why.kind, RefusalKind::NotActive | RefusalKind::Compromised) => {
            let seq = cutoff_sequence(trust, key_id)?;
            let evidence = HistoryEvidence::HarnessOrPolicy {
                seq,
                sha256: *digest,
            };
            trust
                .for_history(&purpose, key_id, &evidence)
                .map(|key| (key, Some(seq)))
                .map_err(|why| format!("list signing key has no history permission: {why}"))
        }
        Err(why) => Err(format!("list signing key is not authorized: {why}")),
    }
}

fn cutoff_sequence(trust: &VerifiedKeyList, key_id: &str) -> Result<u64, String> {
    #[derive(Deserialize)]
    struct Selectors {
        keys: Vec<Selector>,
    }
    #[derive(Deserialize)]
    struct Selector {
        purpose: String,
        key_id: String,
        cutoff: Option<serde_json::Value>,
    }

    // The verified trust document supplies a selector, not permission. Only the trust
    // library's history lookup can authorize this digest for that sequence.
    let selectors: Selectors = serde_json::from_slice(trust.document_bytes())
        .map_err(|_| "cannot read the cutoff selector from the verified trust list")?;
    let mut matched = selectors
        .keys
        .into_iter()
        .filter(|entry| entry.purpose == "harness-versions" && entry.key_id == key_id);
    let seq = matched
        .next()
        .and_then(|entry| entry.cutoff?.get("seq")?.as_u64());
    if matched.next().is_some() {
        return Err("ambiguous cutoff selector for the list signing key".into());
    }
    seq.ok_or_else(|| "closed list signing key has no cutoff sequence".into())
}

fn check_history_seq(history_seq: Option<u64>, document: &Document) -> Result<(), String> {
    if history_seq.is_some_and(|seq| seq != document.seq()) {
        return Err("list seq does not match the signing key's history permission".into());
    }
    Ok(())
}

pub(super) fn decode_hex<const N: usize>(text: &str) -> Option<[u8; N]> {
    if text.len() != N * 2 {
        return None;
    }
    let mut bytes = [0; N];
    let (pairs, _) = text.as_bytes().as_chunks::<2>();
    for (out, &[hi, lo]) in bytes.iter_mut().zip(pairs) {
        let hi = char::from(hi).to_digit(16)? as u8;
        let lo = char::from(lo).to_digit(16)? as u8;
        *out = (hi << 4) | lo;
    }
    Some(bytes)
}

fn verify_signature(
    key: &VerifyingKey,
    digest: &[u8; 32],
    signature: &Signature,
) -> Result<(), String> {
    let mut input = [0; DOMAIN.len() + 32];
    input[..DOMAIN.len()].copy_from_slice(DOMAIN);
    input[DOMAIN.len()..].copy_from_slice(digest);
    key.verify_strict(&input, signature)
        .map_err(|_| "invalid list signature".into())
}
