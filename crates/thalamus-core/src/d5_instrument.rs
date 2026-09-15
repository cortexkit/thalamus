//! Ordinary-send envelope capture without decoding or copying the messages tree.
//! Metrics are observational only; durable store publication grants the send gate.

use crate::d5_protocol::*;
use sha2::{Digest as _, Sha256};
use std::sync::atomic::{AtomicU64, Ordering};

static NORMAL_CAPTURE_ATTEMPTS: AtomicU64 = AtomicU64::new(0);
thread_local! { static NORMAL_WORK: std::cell::Cell<u32> = const { std::cell::Cell::new(0) }; }

pub fn normal_capture_active() -> bool {
    NORMAL_WORK
        .try_with(|depth| depth.get() != 0)
        .unwrap_or(false)
}

pub(crate) struct NormalCaptureSpan;
impl NormalCaptureSpan {
    pub(crate) fn enter() -> Self {
        NORMAL_WORK.with(|depth| depth.set(depth.get() + 1));
        Self
    }
}
impl Drop for NormalCaptureSpan {
    fn drop(&mut self) {
        NORMAL_WORK.with(|depth| depth.set(depth.get() - 1));
    }
}

pub fn normal_capture_attempts() -> u64 {
    NORMAL_CAPTURE_ATTEMPTS.load(Ordering::Relaxed)
}

pub(crate) struct EnvelopeContext {
    pub predecessor_key: SessionKey,
    pub agent: AgentId,
    pub lineage_id: LineageId,
    pub incarnation: u64,
    pub profile: ProfileId,
    pub geometry: GeometryV1,
    pub stamp: crate::RequestStamp,
    pub guidance: Option<Vec<u8>>,
}

fn hash_bytes(tag: &str, bytes: &[u8]) -> Digest {
    let mut hash = Sha256::new();
    hash.update((tag.len() as u32).to_be_bytes());
    hash.update(tag.as_bytes());
    hash.update(1_u32.to_be_bytes());
    hash.update((bytes.len() as u64).to_be_bytes());
    hash.update(bytes);
    Digest::from_hash(&hash.finalize())
}

fn whitespace(body: &[u8], at: &mut usize) {
    while body.get(*at).is_some_and(u8::is_ascii_whitespace) {
        *at += 1;
    }
}

// This span walker consumes already validated request JSON without materializing
// strings inside history. The general guidance scanner decodes skipped strings,
// which would allocate once for every history field even when only headers matter.
fn raw_string_end(body: &[u8], from: usize) -> Option<usize> {
    if body.get(from) != Some(&b'"') {
        return None;
    }
    let mut at = from + 1;
    while let Some(byte) = body.get(at) {
        match byte {
            b'"' => return Some(at + 1),
            b'\\' => {
                body.get(at + 1)?;
                at += 2;
            }
            0..=31 => return None,
            _ => at += 1,
        }
    }
    None
}

fn raw_value_end(body: &[u8], from: usize) -> Option<usize> {
    match body.get(from)? {
        b'"' => raw_string_end(body, from),
        opening @ (b'{' | b'[') => {
            let closing = if *opening == b'{' { b'}' } else { b']' };
            let mut depth = 1_usize;
            let mut at = from + 1;
            while let Some(byte) = body.get(at) {
                match byte {
                    b'"' => {
                        at = raw_string_end(body, at)?;
                        continue;
                    }
                    b'{' | b'[' => depth = depth.checked_add(1)?,
                    b'}' | b']' => {
                        depth -= 1;
                        if depth == 0 {
                            return (*byte == closing).then_some(at + 1);
                        }
                    }
                    _ => {}
                }
                at += 1;
            }
            None
        }
        _ => {
            let mut at = from;
            while body.get(at).is_some_and(|byte| {
                !byte.is_ascii_whitespace() && !matches!(byte, b',' | b'}' | b']')
            }) {
                at += 1;
            }
            (at != from).then_some(at)
        }
    }
}

struct Segments<'a> {
    system: &'a [u8],
    tools: &'a [u8],
    model: String,
}

fn segments(body: &[u8]) -> Result<Segments<'_>, &'static str> {
    let mut at = 0;
    whitespace(body, &mut at);
    if body.get(at) != Some(&b'{') {
        return Err("normal request is not an object");
    }
    at += 1;
    let mut system = None;
    let mut tools = None;
    let mut model = None;
    let mut messages_seen = false;
    loop {
        whitespace(body, &mut at);
        if body.get(at) == Some(&b'}') {
            at += 1;
            break;
        }
        let end = raw_value_end(body, at).ok_or("invalid normal envelope key")?;
        let key: String =
            serde_json::from_slice(&body[at..end]).map_err(|_| "invalid normal envelope key")?;
        at = end;
        whitespace(body, &mut at);
        if body.get(at) != Some(&b':') {
            return Err("normal envelope key has no value");
        }
        at += 1;
        whitespace(body, &mut at);
        let end = raw_value_end(body, at).ok_or("invalid normal envelope value")?;
        let value = &body[at..end];
        match key.as_str() {
            "system" => {
                if system.replace(value).is_some() {
                    return Err("duplicate normal system");
                }
            }
            "tools" => {
                if tools.replace(value).is_some() {
                    return Err("duplicate normal tools");
                }
            }
            "model" => {
                let value: String =
                    serde_json::from_slice(value).map_err(|_| "normal model is not text")?;
                if model.replace(value).is_some() {
                    return Err("duplicate normal model");
                }
            }
            "messages" => {
                if messages_seen {
                    return Err("duplicate normal messages");
                }
                messages_seen = true;
            }
            _ => {}
        }
        at = end;
        whitespace(body, &mut at);
        match body.get(at) {
            Some(b',') => {
                at += 1;
                whitespace(body, &mut at);
                if body.get(at) == Some(&b'}') {
                    return Err("trailing normal envelope comma");
                }
            }
            Some(b'}') => {
                at += 1;
                break;
            }
            _ => return Err("invalid normal envelope delimiter"),
        }
    }
    whitespace(body, &mut at);
    if at != body.len() || !messages_seen {
        return Err("incomplete normal envelope");
    }
    Ok(Segments {
        system: system.ok_or("normal system is unknown")?,
        tools: tools.ok_or("normal tools are unknown")?,
        model: model.ok_or("normal model is unknown")?,
    })
}

#[inline(never)]
pub(crate) fn capture_normal_envelope(
    body: &[u8],
    context: EnvelopeContext,
) -> Result<EnvelopeRecordV1, &'static str> {
    NORMAL_CAPTURE_ATTEMPTS.fetch_add(1, Ordering::Relaxed);
    let segments = segments(body)?;
    let model =
        crate::transform::anthropic_model_key(&segments.model).ok_or("normal model is empty")?;
    let model = ModelId::new(model).map_err(|_| "normal model is invalid")?;
    let stamp = context.stamp;
    let captured_at = stamp.canonical_timestamp()?;
    let request_id = RequestId::new(format!(
        "req:{}:{:016x}",
        stamp.boot_id, stamp.request_sequence
    ))
    .map_err(|_| "normal request identity is invalid")?;
    let envelope_id = EnvelopeId::new(format!(
        "env:{}:{:016x}",
        stamp.boot_id, stamp.request_sequence
    ))
    .map_err(|_| "normal envelope identity is invalid")?;
    Ok(EnvelopeRecordV1 {
        schema_version: 1,
        envelope_id,
        request_id,
        request_sha256: hash_bytes("mc.d5.envelope-request.v1", body),
        captured_at,
        model,
        system_bytes: KnownBytes::present(segments.system.to_vec()),
        tools_bytes: KnownBytes::present(segments.tools.to_vec()),
        system_surface: hash_bytes("mc.d5.surface.system.v1", segments.system),
        tool_surface: hash_bytes("mc.d5.surface.tool.v1", segments.tools),
        guidance_surface: hash_bytes(
            "mc.d5.surface.guidance.v1",
            context.guidance.as_deref().unwrap_or(b""),
        ),
        reserve_accounting: context.geometry.reserve_accounting.clone(),
        geometry: context.geometry,
        profile: context.profile,
        session_id: SessionId::new(context.predecessor_key.as_str())
            .map_err(|_| "normal session identity is invalid")?,
        predecessor_key: context.predecessor_key,
        agent: context.agent,
        lineage_id: context.lineage_id,
        incarnation: context.incarnation,
        gateway_boot_id: BootId::new(stamp.boot_id.as_ref())
            .map_err(|_| "normal boot identity is invalid")?,
        ingress_sequence: stamp.request_sequence,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normal_segments_keep_exact_bytes_and_reject_ambiguous_or_absent_fields() {
        let body = br#"{ "messages":[{"nested":{"system":"decoy","n":1e999}}], "model":"claude", "system" : [ { "text" : "exact \\n bytes" } ], "tools": [ ] }"#;
        let captured = segments(body).unwrap();
        assert_eq!(captured.system, br#"[ { "text" : "exact \\n bytes" } ]"#);
        assert_eq!(captured.tools, b"[ ]");
        for body in [
            br#"{"messages":[],"model":"claude","system":"","tools":[],"to\u006fls":[]}"#
                .as_slice(),
            br#"{"messages":[],"model":"claude","system":""}"#.as_slice(),
        ] {
            assert!(segments(body).is_err());
        }
    }
}
