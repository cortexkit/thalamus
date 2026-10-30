//! Pi extraction consumes llm-runner's `served_body`: the journal row with its
//! model-visible content already edited by the active path's context edits.
use super::{DecodedEntry, EntryCodec, NativePart};
use crate::compaction::{opencode::MessageFacts, pi};
use crate::runner::{media::StoredPart, usage::EntryFacts};
use cortexkit_role_llm_runner::run::StepUsage;
use serde_json::Value;
use thalamus_runner_core::{compaction::contract::digest::content_digest, media::Described};

pub(super) struct Pi;

impl EntryCodec for Pi {
    fn decode<'a>(&self, value: &'a Value) -> DecodedEntry<'a> {
        #[cfg(test)]
        super::DECODES.set(super::DECODES.get() + 1);
        let role = pi::role(value);
        let settled = role != Some("assistant") || value["message"].get("stopReason").is_some();
        let parts = pi::parts(value).ok();
        let created = value["timestamp"]
            .as_str()
            .and_then(|stamp| async_nats::datetime::parse_rfc3339(stamp).ok())
            .and_then(|stamp| {
                u64::try_from(stamp.unix_timestamp_nanos().div_euclid(1_000_000)).ok()
            })
            .unwrap_or(0);
        DecodedEntry {
            codec: &Pi,
            value,
            mid: value["id"].as_str(),
            role,
            // Pi's parentId may identify a control row, so leave parent_mid
            // unset. Protocol-4 batch items, not journal tree links, supply the
            // previous message on the active path.
            parent_mid: None,
            // Pi stores no OpenCode delivery marker; these are native host rows.
            origin: "host",
            delivered_as: None,
            native: true,
            semantic_digest: content_digest(value),
            content_digest: content_digest(value),
            native_parts: parts.map(|parts| {
                parts
                    .into_iter()
                    .enumerate()
                    .map(|(wire, (id, part))| NativePart {
                        wire,
                        id,
                        digest: content_digest(&part),
                    })
                    .collect()
            }),
            // Pi has no OpenCode user row attributing a native marker, working-
            // directory metadata or OpenCode-formatted context overflow error. Usage,
            // assistant run summaries and size estimates need Pi-specific handling;
            // leave them unreported rather than applying OpenCode's defaults.
            compaction_facts: MessageFacts {
                prompt: role == Some("user"),
                settled,
                ..MessageFacts::default()
            },
            // OpenCode output-field/character shapes don't describe Pi content.
            // Pi's payload and reasoning descriptors are added separately.
            part_shapes: Vec::new(),
            // Identity is known; Pi stop reasons, tool-result pairing, model and
            // usage reporting are not OpenCode's run-summary rules.
            run_facts: EntryFacts {
                assistant: role == Some("assistant"),
                errored: false,
                finish: None,
                step: false,
                completed_step: false,
                provider: String::new(),
                model: String::new(),
                variant: None,
                usage: StepUsage::unreported(),
            },
            created,
            settled,
        }
    }

    fn describe(&self, value: &Value, tag_rendered: bool) -> super::Description {
        let exposed = pi::exposed(value, tag_rendered);
        let parts = pi::parts(&exposed)?;
        let kinds = pi::kinds(pi::role(&exposed).unwrap_or_default(), &parts, tag_rendered);
        let borrowed: Vec<_> = parts
            .iter()
            .map(|(key, part)| (key.clone(), part))
            .collect();
        // Part digests and tag kinds are ready here. Media, argument and reasoning
        // payload references need Pi-specific JSON pointers; leave them inline
        // until the Pi descriptor adapter supplies those pointers.
        let described = Described::intake(&exposed, &borrowed, Vec::new())?;
        let stored = described
            .part_digests
            .iter()
            .zip(kinds)
            .map(|(part, kind)| StoredPart {
                part: part.part.clone(),
                digest: part.digest.clone(),
                tag_kind: kind.map(|kind| {
                    serde_json::to_value(kind)
                        .expect("part kind serializes")
                        .as_str()
                        .expect("part kind is a string")
                        .to_owned()
                }),
            })
            .collect();
        Ok((described, stored, Vec::new()))
    }
}
