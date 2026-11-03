//! Output references are resolved at intake against the writing request, never on reads.
use super::{store, Binding, Refusal, Runner, SessionRecord};
use base64::{engine::general_purpose::STANDARD, Engine};
use cortexkit_role_llm_runner::{ops, output_refs as wire};
use serde_json::{json, Value};
use std::collections::BTreeMap;

pub(crate) type Catalog = BTreeMap<String, Vec<wire::ReferenceSlot>>;

fn mint() -> String {
    uuid::Uuid::new_v4().to_string()
}

fn target(
    tx: &store::Tx<'_>,
    session: &SessionRecord,
    message: &Value,
    id: &str,
) -> rusqlite::Result<Option<wire::Target>> {
    let Some((index, part)) = id
        .parse::<usize>()
        .ok()
        .and_then(|index| Some((index, message["parts"].get(index)?)))
    else {
        return Ok(None);
    };
    let key = index.to_string();
    if part["type"] != "tool" {
        return Ok(Some(wire::Target::text(key, Vec::new())));
    }
    let state = &part["state"];
    if !matches!(state["status"].as_str(), Some("completed" | "error")) {
        return Ok(None);
    }
    let Some(call_key) = super::call_identity::key(part) else {
        return Ok(None);
    };
    let name = part["tool"].as_str().unwrap_or_default();
    let mut result = wire::Target::text(
        key,
        state["output"]
            .as_str()
            .or_else(|| state["error"].as_str())
            .unwrap_or_default()
            .as_bytes()
            .to_vec(),
    );
    result.call_key = Some(call_key.to_owned());
    result.tool = Some(name.to_owned());
    result.provider = tx
        .call_dispatch(call_key)?
        .map(|(provider, _)| provider)
        .or_else(|| {
            session
                .registrations
                .iter()
                .find(|registration| registration.names.iter().any(|n| n == name))
                .map(|r| r.module_id.clone())
        });
    if result.content.is_empty() {
        if let Some((mime, content)) = state["attachments"]
            .as_array()
            .into_iter()
            .flatten()
            .find_map(|attachment| {
                let (mime, bytes) = attachment["url"]
                    .as_str()
                    .and_then(thalamus_runner_core::media::data_url)?;
                let mime = attachment["mime"].as_str().unwrap_or(mime);
                mime.starts_with("image/").then(|| (mime.to_owned(), bytes))
            })
        {
            result.content = content;
            result = result.with_image(mime);
        }
    }
    Ok(Some(result))
}

/// Scan only new, fully written argument sets and (once finished) assistant text.
fn scan(
    message: &Value,
    catalog: &Catalog,
    existing: &[wire::Descriptor],
    targets: &BTreeMap<u64, wire::Target>,
) -> Vec<(Option<String>, wire::Resolution)> {
    let finished =
        message["info"]["time"]["completed"].is_number() || message["info"]["error"].is_object();
    let include_reply = finished && !existing.iter().any(|d| d.call_key.is_none());
    let mut reply = wire::Resolution::new();
    let mut sets = Vec::new();
    for part in message["parts"].as_array().into_iter().flatten() {
        match part["type"].as_str() {
            Some("text") if include_reply => {
                if let Some(text) = part["text"].as_str() {
                    reply.reply(text, targets, &mut mint);
                }
            }
            Some("tool")
                if matches!(
                    part["state"]["status"].as_str(),
                    Some("running" | "completed" | "error")
                ) =>
            {
                let Some(key) = super::call_identity::key(part) else {
                    continue;
                };
                if existing.iter().any(|d| d.call_key.as_deref() == Some(key)) {
                    continue;
                }
                let Some(slots) = part["tool"].as_str().and_then(|name| catalog.get(name)) else {
                    continue;
                };
                let mut call = wire::Resolution::new();
                call.call(&part["state"]["input"], slots, true, targets, &mut mint);
                sets.push((Some(key.to_owned()), call));
            }
            _ => {}
        }
    }
    if include_reply {
        sets.push((None, reply));
    }
    sets
}

/// Resolve in the transaction that first stores a completed message or a written call.
/// Streaming text stays uncommitted; dispatched arguments already form an immutable set.
pub(super) fn record(
    tx: &store::Tx<'_>,
    session: &SessionRecord,
    message: &Value,
) -> rusqlite::Result<()> {
    if message["info"]["role"] != "assistant" {
        return Ok(());
    }
    let Some(mid) = message["info"]["id"].as_str() else {
        return Ok(());
    };
    let existing = tx.output_ref_descriptors(mid)?;
    if existing
        .iter()
        .any(|descriptor| descriptor.call_key.is_none())
    {
        return Ok(());
    }
    tx.bind_output_ref_request(mid)?;
    let Some(request) = tx.output_ref_request(mid)? else {
        return Ok(());
    };
    let catalog: Catalog = tx.output_ref_catalog(&request.plan_id)?;
    // A session that shows the model no tags has no numbers to resolve against: each
    // reference is still recorded, unresolved as `unknown_tag` (llm-runner §9.13).
    let wanted: std::collections::BTreeSet<u64> = if request.render_tags {
        scan(message, &catalog, &existing, &BTreeMap::new())
            .iter()
            .flat_map(|(_, resolution)| resolution.records.iter().take(wire::MAX_REFERENCES))
            .filter_map(|record| record.tag.as_deref()?.parse().ok())
            .collect()
    } else {
        Default::default()
    };
    let mut targets = BTreeMap::new();
    let mut sources = BTreeMap::new();
    for number in wanted {
        let Some((source_mid, part)) = request.numbers.get(&number) else {
            continue;
        };
        if !sources.contains_key(source_mid) {
            let source = tx
                .entry_by_mid(&request.lineage, source_mid)?
                .map(|entry| serde_json::from_str::<Value>(&entry.raw))
                .transpose()
                .map_err(|_| rusqlite::Error::InvalidQuery)?;
            sources.insert(source_mid.clone(), source);
        }
        if let Some(source) = &sources[source_mid] {
            if let Some(target) = target(tx, session, source, part)? {
                targets.insert(number, target);
            }
        }
    }
    for (call_key, resolution) in scan(message, &catalog, &existing, &targets) {
        let mut descriptor = wire::Descriptor::new(mint(), mid, "rich-ui/1", &resolution.records);
        descriptor.call_key = call_key;
        tx.put_output_ref_set(&descriptor, &resolution)?;
    }
    if message["info"]["time"]["completed"].is_number() || message["info"]["error"].is_object() {
        tx.finish_output_ref_request(mid)?;
    }
    Ok(())
}

pub(super) fn unknown() -> Refusal {
    Refusal::new("unknown_ref", "unknown output reference", None)
}

impl Runner {
    pub(super) fn output_refs(
        &self,
        binding: &Binding,
        method: &str,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let key = binding.session_ref()?;
        if self.readable_snapshot(&key)?.is_none() {
            return Err(unknown());
        }
        let allowed: &[&str] = if method == ops::SESSION_OUTPUT_REFS {
            &["set_id", "after"]
        } else {
            &["ref_id", "offset", "length"]
        };
        if let Some(field) = params
            .as_object()
            .unwrap()
            .keys()
            .find(|field| !allowed.contains(&field.as_str()))
        {
            return Err(Refusal::invalid(field.clone()));
        }
        if method == ops::SESSION_OUTPUT_REFS {
            if !params["set_id"].is_string() {
                return Err(Refusal::invalid("set_id"));
            }
            if params
                .get("after")
                .is_some_and(|after| !after.is_null() && !after.is_string())
            {
                return Err(Refusal::invalid("after"));
            }
            let request: wire::ListRequest =
                serde_json::from_value(params.clone()).map_err(|_| Refusal::invalid("set_id"))?;
            let records = self
                .store
                .snapshot(&key, |tx| tx.output_ref_records(&request.set_id))?
                .ok_or_else(unknown)?;
            Ok(json!(wire::Page::from_records(
                &records,
                request.after.as_deref()
            )
            .map_err(|code| Refusal::new(code, code, None))?))
        } else {
            if !params["ref_id"].is_string() {
                return Err(Refusal::invalid("ref_id"));
            }
            for field in ["offset", "length"] {
                if params[field].as_u64().is_none() {
                    return Err(Refusal::invalid(field));
                }
            }
            let request: wire::ReadRequest =
                serde_json::from_value(params.clone()).map_err(|_| Refusal::invalid("ref_id"))?;
            // Membership and state are checked before any content lookup, even when
            // another session happens to retain the same SHA-256.
            let record = self
                .store
                .snapshot(&key, |tx| tx.output_ref_record(&request.ref_id))?
                .filter(|record| matches!(record.state.as_str(), "resolved" | "held"))
                .ok_or_else(unknown)?;
            let size = record.bytes.ok_or_else(unknown)?;
            request.check(size).map_err(Refusal::invalid)?;
            let content = self
                .store
                .snapshot(&key, |tx| {
                    tx.output_ref_content(record.sha256.as_deref().unwrap_or_default())
                })?
                .ok_or_else(unknown)?;
            let start = request.offset as usize;
            let end = request.offset.saturating_add(request.length).min(size) as usize;
            let mut reply = wire::ReadReply::new(
                STANDARD.encode(&content[start..end]),
                size,
                record.format.unwrap_or_default(),
            );
            reply.mime = record.mime;
            Ok(json!(reply))
        }
    }
}

pub(super) fn display(
    tx: &store::Tx<'_>,
    mid: &str,
    row: &mut cortexkit_role_llm_runner::display::DisplayRow,
) -> rusqlite::Result<()> {
    for descriptor in tx.output_ref_descriptors(mid)? {
        if let Some(key) = descriptor.call_key.as_deref() {
            for part in &mut row.parts {
                if let cortexkit_role_llm_runner::display::DisplayPart::ToolCall(call) = part {
                    if call.call_key.as_deref() == Some(key) {
                        call.output_refs = Some(descriptor.clone());
                    }
                }
            }
        } else {
            row.output_refs = Some(descriptor);
        }
    }
    Ok(())
}
