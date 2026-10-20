//! Translate the engine's neutral edits into native messages. Replacement parts
//! are final bytes; only untouched source parts retain their frozen tag rendering.

use super::{admission, Error};
use crate::cc_step_codec::CacheRequest;
use serde_json::{value::RawValue, Value};
use std::collections::HashMap;
use thalamus_core::mid::cc_step_state::SourceMessage;
use thalamus_runner_core::compaction::{Edit, Harness, Part, Plan, SignedPolicy, Transcript};

pub struct Message {
    pub raw: Box<RawValue>,
    pub synthetic: bool,
    pub mid: Option<String>,
}

fn replace_content(raw: &RawValue, content: &str) -> Result<Box<RawValue>, Error> {
    #[derive(serde::Deserialize)]
    struct Fields<'a> {
        #[serde(borrow)]
        content: &'a RawValue,
    }
    let fields: Fields<'_> = serde_json::from_str(raw.get()).map_err(|e| Error(e.to_string()))?;
    let start = fields.content.get().as_ptr() as usize - raw.get().as_ptr() as usize;
    let end = start + fields.content.get().len();
    RawValue::from_string(format!(
        "{}{}{}",
        &raw.get()[..start],
        content,
        &raw.get()[end..]
    ))
    .map_err(|e| Error(e.to_string()))
}

fn edited(raw: &RawValue, edits: &[&Edit]) -> Result<Box<RawValue>, Error> {
    if edits.is_empty() {
        return Ok(raw.to_owned());
    }
    #[derive(serde::Deserialize)]
    struct Fields<'a> {
        #[serde(borrow)]
        content: &'a RawValue,
    }
    let fields: Fields<'_> = serde_json::from_str(raw.get()).map_err(|e| Error(e.to_string()))?;
    let scalar = !fields.content.get().starts_with('[');
    let parts: Vec<&RawValue> = if scalar {
        vec![fields.content]
    } else {
        serde_json::from_str(fields.content.get()).map_err(|e| Error(e.to_string()))?
    };
    let mut out: Vec<Option<String>> = parts.iter().map(|p| Some(p.get().to_string())).collect();
    for edit in edits {
        let (key, bytes) = match edit {
            Edit::ReplacePart { part, bytes, .. } => (part, Some(bytes.clone())),
            Edit::RemovePart { part, .. } => (part, None),
            _ => {
                return Err(Error(
                    "unexpected tag/text edit from an untagged engine".into(),
                ))
            }
        };
        let at = key
            .parse::<usize>()
            .map_err(|_| Error("unknown_part".into()))?;
        if at.to_string() != *key {
            return Err(Error("unknown_part".into()));
        }
        *out.get_mut(at)
            .ok_or_else(|| Error("unknown_part".into()))? = bytes;
    }
    let out: Vec<_> = out.into_iter().flatten().collect();
    let content = if scalar && out.len() == 1 && out[0].starts_with('"') {
        out[0].clone()
    } else {
        format!("[{}]", out.join(","))
    };
    replace_content(raw, &content)
}

pub fn assemble(
    sources: &[SourceMessage],
    frozen: &[Box<RawValue>],
    plan: &Plan,
) -> Result<Vec<Message>, Error> {
    if sources.len() != frozen.len() {
        return Err(Error("source/frozen coordinates differ".into()));
    }
    let mut part_edits: HashMap<&str, Vec<&Edit>> = HashMap::new();
    let mut ranges = Vec::new();
    for edit in &plan.edits {
        match edit {
            Edit::ReplaceRange { from, to, bytes } => ranges.push((*from, *to, bytes)),
            Edit::ReplacePart { mid, .. } | Edit::RemovePart { mid, .. } => {
                part_edits.entry(mid).or_default().push(edit)
            }
            _ => {
                return Err(Error(
                    "unexpected tag/text edit from an untagged engine".into(),
                ))
            }
        }
    }
    ranges.sort_by_key(|(from, _, _)| *from);
    let mut out = Vec::new();
    let mut cursor = 0;
    let mut keep = |from: usize, to: usize, out: &mut Vec<Message>| -> Result<(), Error> {
        for at in from..to {
            let source = &sources[at];
            let edits = part_edits.remove(source.mid.as_str()).unwrap_or_default();
            out.push(Message {
                raw: edited(&frozen[at], &edits)?,
                synthetic: false,
                mid: Some(source.mid.clone()),
            });
        }
        Ok(())
    };
    for (from, to, bytes) in ranges {
        let from = usize::try_from(from).map_err(|_| Error("range overflow".into()))?;
        let to = usize::try_from(to).map_err(|_| Error("range overflow".into()))?;
        if from < cursor || from > to || to > sources.len() {
            return Err(Error("view does not fit the carried history".into()));
        }
        keep(cursor, from, &mut out)?;
        let replacement: Vec<Box<RawValue>> =
            serde_json::from_str(bytes).map_err(|e| Error(e.to_string()))?;
        out.extend(replacement.into_iter().map(|raw| Message {
            raw,
            synthetic: true,
            mid: None,
        }));
        cursor = to;
    }
    keep(cursor, sources.len(), &mut out)?;
    Ok(out)
}

pub fn render(
    body: &[u8],
    messages: &[Message],
    extended_ttl: bool,
    cache: &std::sync::Mutex<crate::cc_step_lane::message_cache::MessageCache>,
) -> Result<Vec<u8>, Error> {
    let _profile = crate::cc_step_lane::profile::phase(crate::cc_step_lane::profile::RENDER);
    let messages_native = {
        let mut cache = cache
            .lock()
            .map_err(|_| Error("message cache poisoned".into()))?;
        messages
            .iter()
            .map(|m| {
                cache
                    .final_message(&m.raw)
                    .map_err(|e| Error(e.to_string()))
            })
            .collect::<Result<Vec<_>, _>>()?
    };
    let flags: Vec<_> = messages.iter().map(|m| m.synthetic).collect();
    let (preserved, authored) =
        thalamus_core::preserved_markers_and_message_policy(body).map_err(Error)?;
    let envelope = thalamus_core::consolidated_system_marker_count(body)
        .unwrap_or(preserved)
        .min(preserved);
    let rendered = crate::cc_step_codec::render_mixed(
        &messages_native,
        &flags,
        CacheRequest {
            envelope_markers: envelope,
            authored_policy: authored.as_ref(),
            requested_ttl: None,
            extended_ttl_offered: extended_ttl,
        },
    )
    .map_err(|e| Error(e.to_string()))?;
    tracing::debug!(anchors=rendered.anchors.len(),ttl=?rendered.ttl_decision,"native cache marker plan");
    let bytes = thalamus_core::replace_messages_array(body, &rendered.messages)
        .map_err(|e| Error(e.to_string()))?;
    let bytes = match thalamus_core::consolidate_system_anchor(&bytes) {
        thalamus_core::AppendOutcome::Appended(bytes) => bytes,
        thalamus_core::AppendOutcome::Skipped => bytes,
    };
    let _outbound = crate::cc_step_lane::profile::phase(crate::cc_step_lane::profile::OUTBOUND);
    thalamus_core::validate_anthropic_outbound(&bytes).map_err(Error)?;
    Ok(bytes)
}

pub fn transcript(sources: &[SourceMessage]) -> Result<Vec<Transcript>, Error> {
    let values: Vec<Value> = sources
        .iter()
        .map(|s| serde_json::from_slice(&s.ingest).map_err(|e| Error(e.to_string())))
        .collect::<Result<_, _>>()?;
    let live = thalamus_core::turn_phase::is_tool_continuation(&values);
    let user = values
        .iter()
        .rposition(|v| {
            v["role"] == "user"
                && v["content"]
                    .as_array()
                    .is_none_or(|a| a.iter().any(|p| p["type"] != "tool_result"))
        })
        .unwrap_or(0);
    sources
        .iter()
        .zip(&values)
        .enumerate()
        .map(|(at, (s, v))| {
            Ok(Transcript {
                ordinal: s.ordinal,
                mid: s.mid.clone(),
                role: v["role"]
                    .as_str()
                    .ok_or_else(|| Error("source role missing".into()))?
                    .into(),
                parts: admission::parts(s)?
                    .into_iter()
                    .map(|p| Part {
                        key: p.index.to_string(),
                        bytes: p.bytes,
                    })
                    .collect(),
                completed_turn: !live || at < user,
            })
        })
        .collect()
}

pub fn signed(part: &Part) -> bool {
    serde_json::from_str::<Value>(&part.bytes)
        .ok()
        .is_some_and(|v| {
            v["type"] == "thinking" && v.get("signature").is_some()
                || v["type"] == "redacted_thinking"
        })
}

pub fn signed_policy(body: &[u8], at_ceiling: bool) -> SignedPolicy {
    let value: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    if !thalamus_core::thinking_binding::is_prefix_bound_thinking_model(
        value["model"].as_str().unwrap_or_default(),
    ) {
        return SignedPolicy::KeepCompletedDeferCurrent { at_ceiling: true };
    }
    let thinking = &value["thinking"];
    let accepted = thalamus_core::thinking_binding::accepts_thinking_binding(
        value["model"].as_str().unwrap_or_default(),
        thinking["type"].as_str(),
    );
    let chosen = thinking.get("block_binding").is_none()
        || thinking["block_binding"]["prefix_mismatch_behavior"] == "drop_block";
    if accepted && chosen {
        SignedPolicy::KeepCompletedDeferCurrent { at_ceiling }
    } else {
        SignedPolicy::RefuseKept
    }
}

pub struct NativeHarness<'a> {
    pub cache: &'a std::sync::Mutex<crate::cc_step_lane::message_cache::MessageCache>,
    pub sources: &'a [SourceMessage],
    pub frozen: &'a [Box<RawValue>],
    pub body: &'a [u8],
    pub extended_ttl: bool,
    pub unwritten_prefix_binding: bool,
}
impl NativeHarness<'_> {
    fn validation(&self, plan: &Plan) -> Result<(), String> {
        let messages = assemble(self.sources, self.frozen, plan).map_err(|e| e.to_string())?;
        render(self.body, &messages, self.extended_ttl, self.cache)
            .map(|_| ())
            .map_err(|e| e.to_string())
    }
}
impl Harness for NativeHarness<'_> {
    /// Admission is the gateway's only tag source and the engine is stepped with
    /// tag rendering off, so the engine does not reach this today. It still answers
    /// with admission's own rule, so a future engine render cannot tag a block that
    /// admission left exactly as the model wrote it.
    fn carries_provider_state(&self, part: &Part) -> bool {
        serde_json::from_str::<Value>(&part.bytes)
            .map(|block| crate::cc_step_codec::carries_provider_state(&block))
            .unwrap_or(false)
    }
    fn unwritten_prefix_binding(&self) -> bool {
        self.unwritten_prefix_binding
    }
    fn check_plan(&self, transcript: &[Transcript], plan: &Plan) -> Result<(), &'static str> {
        if let Err(error) = self.validation(plan) {
            return Err(if error.contains("tool") {
                "tool_pair_split"
            } else if error.contains("role") || error.contains("assistant turns") {
                "role_order"
            } else {
                "provider_constraint"
            });
        }
        if self.provider_constraint_broken(transcript, plan) {
            return Err("provider_constraint");
        }
        Ok(())
    }
    fn is_signed_reasoning(&self, part: &Part) -> bool {
        signed(part)
    }
    fn is_text(&self, _part: &Part) -> bool {
        false
    }
    fn tool_pair_split(&self, _: &[Transcript], plan: &Plan) -> bool {
        self.validation(plan).is_err_and(|e| e.contains("tool"))
    }
    fn role_order_broken(&self, _: &[Transcript], plan: &Plan) -> bool {
        self.validation(plan).is_err_and(|e| !e.contains("tool"))
    }
    fn provider_constraint_broken(&self, _: &[Transcript], plan: &Plan) -> bool {
        plan.edits.iter().any(|edit| match edit {
            Edit::ReplacePart { bytes, .. } => signed(&Part {
                key: String::new(),
                bytes: bytes.clone(),
            }),
            Edit::ReplaceRange { bytes, .. } => serde_json::from_str::<Vec<Value>>(bytes)
                .ok()
                .is_some_and(|messages| {
                    messages.iter().any(|m| {
                        m["content"].as_array().is_some_and(|parts| {
                            parts.iter().any(|p| {
                                p["type"] == "thinking" || p["type"] == "redacted_thinking"
                            })
                        })
                    })
                }),
            _ => false,
        })
    }
}

/// Keep the host's system bytes untouched and add exactly one separating blank
/// line in the final guidance block. A string system is valid Anthropic input too.
pub fn append_guidance(body: &[u8], text: &str) -> Result<Vec<u8>, Error> {
    #[derive(serde::Deserialize)]
    struct Fields<'a> {
        #[serde(borrow)]
        system: Option<&'a RawValue>,
    }
    let fields: Fields<'_> = serde_json::from_slice(body).map_err(|e| Error(e.to_string()))?;
    let host = match fields.system {
        Some(raw) if raw.get().starts_with('[') => {
            !serde_json::from_str::<Vec<&RawValue>>(raw.get())
                .map_err(|e| Error(e.to_string()))?
                .is_empty()
        }
        Some(raw) => {
            serde_json::from_str::<String>(raw.get()).map_err(|e| Error(e.to_string()))?;
            true
        }
        None => false,
    };
    let text = if host {
        format!("\n\n{text}")
    } else {
        text.to_string()
    };
    let block = format!(
        "{{\"type\":\"text\",\"text\":{}}}",
        serde_json::to_string(&text).map_err(|e| Error(e.to_string()))?
    );
    if let Some(raw) = fields.system {
        if raw.get().starts_with('[') {
            return match thalamus_core::guidance::append_system_block(body, block.as_bytes()) {
                thalamus_core::AppendOutcome::Appended(bytes) => Ok(bytes),
                thalamus_core::AppendOutcome::Skipped => {
                    Err(Error("guidance_unavailable: system splice refused".into()))
                }
            };
        }
        let start = raw.get().as_ptr() as usize - body.as_ptr() as usize;
        let end = start + raw.get().len();
        let raw = std::str::from_utf8(body).map_err(|e| Error(e.to_string()))?;
        return Ok(format!(
            "{}[{{\"type\":\"text\",\"text\":{}}},{}]{}",
            &raw[..start],
            &raw[start..end],
            block,
            &raw[end..]
        )
        .into_bytes());
    }
    let raw = std::str::from_utf8(body).map_err(|e| Error(e.to_string()))?;
    let end = raw
        .trim_end()
        .len()
        .checked_sub(1)
        .ok_or_else(|| Error("empty envelope".into()))?;
    if raw.as_bytes()[end] != b'}' {
        return Err(Error("request envelope is not an object".into()));
    }
    let comma = if raw[..end].trim_end().ends_with('{') {
        ""
    } else {
        ","
    };
    Ok(format!("{}{comma}\"system\":[{block}]{}", &raw[..end], &raw[end..]).into_bytes())
}

#[cfg(test)]
mod provider_state_tests {
    use super::*;

    #[test]
    fn native_harness_classifies_provider_state_from_each_text_block() {
        let cache = std::sync::Mutex::default();
        let harness = NativeHarness {
            cache: &cache,
            sources: &[],
            frozen: &[],
            body: b"{}",
            extended_ttl: false,
            unwritten_prefix_binding: false,
        };
        for field in ["citations", "signature", "phase", "encrypted_content"] {
            let mut block = serde_json::json!({"type":"text","text":"bound text"});
            block[field] = serde_json::json!([]);
            let part = Part {
                key: "0".into(),
                bytes: block.to_string(),
            };
            assert!(harness.carries_provider_state(&part), "{field}");
        }
        assert!(!harness.carries_provider_state(&Part {
            key: "0".into(),
            bytes: r#"{"type":"text","text":"plain"}"#.into()
        }));
        // Not an Anthropic block field, so it does not mark the block as bound.
        assert!(!harness.carries_provider_state(&Part {
            key: "0".into(),
            bytes: r#"{"type":"text","text":"plain","provider_state":{}}"#.into()
        }));
    }
}
