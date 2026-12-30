use std::{
    collections::{BTreeMap, BTreeSet},
    sync::LazyLock,
};

use serde_json::Value;
use subc_config::{
    ApplyKind, FieldChange, Layer, LayerValue, RecordedValue, ReviewedTuple, Schema,
    ValidationContext,
};
use subc_protocol::config::{
    ConfigLayer, ConfigReviewRefusal, ConfigReviewReply, ConfigReviewRequest,
};

use super::{pointer, Problem};
use crate::MODULE_ID;

pub(crate) fn schema() -> &'static Schema {
    static SCHEMA: LazyLock<Schema> = LazyLock::new(|| {
        Schema::new(super::schema()).expect("the built-in settings schema uses the gate vocabulary")
    });
    &SCHEMA
}

pub(crate) fn review(request: ConfigReviewRequest) -> ConfigReviewReply {
    match candidate(&request) {
        Ok(candidate) => ConfigReviewReply::new(fields(request, candidate), Vec::new()),
        Err(refusal) => ConfigReviewReply::new(Vec::new(), vec![refusal]),
    }
}

fn candidate(request: &ConfigReviewRequest) -> Result<ReviewedTuple, ConfigReviewRefusal> {
    let mut layers = Vec::new();
    let mut saw_user = false;
    for layer in &request.layers {
        if layer.layer != ConfigLayer::User
            || layer.project_id.is_some()
            || layer.workspace_id.is_some()
        {
            let mut refusal = ConfigReviewRefusal::new(
                "layer_not_permitted",
                vec![],
                vec!["only the user layer is permitted".into()],
            );
            refusal.project_id.clone_from(&layer.project_id);
            return Err(refusal);
        }
        if saw_user || layer.module_id != MODULE_ID {
            return Err(invalid(Problem::new("", "unexpected settings snapshot")));
        }
        saw_user = true;
        if let Some(bytes) = &layer.bytes {
            let text = std::str::from_utf8(bytes)
                .map_err(|_| invalid(Problem::new("", "invalid UTF-8 settings")))?;
            // The gate accepts a UTF-8 BOM on an otherwise valid proposal.
            let (raw, _) = super::parse_layer(text.strip_prefix('\u{feff}').unwrap_or(text))
                .map_err(invalid)?;
            layers.push(LayerValue::new(Layer::User, raw));
        }
    }
    schema()
        .review_tuple(&layers, &ValidationContext::new(MODULE_ID, None))
        .map_err(|problem| {
            invalid(Problem::new(
                problem.path,
                "does not match the settings schema",
            ))
        })
}

fn invalid(problem: Problem) -> ConfigReviewRefusal {
    ConfigReviewRefusal::new(
        "value_invalid",
        vec![problem.pointer],
        vec![problem.reason.into()],
    )
}

fn fields(request: ConfigReviewRequest, candidate: ReviewedTuple) -> Vec<FieldChange> {
    let base = request.base.as_ref();
    let mut paths = BTreeSet::new();
    if let Some(base) = base {
        leaf_paths(&base.effective, "", &mut paths);
    }
    leaf_paths(&candidate.effective, "", &mut paths);
    paths
        .into_iter()
        .filter_map(|path| {
            let old = base.and_then(|base| base.effective.pointer(&path));
            let new = candidate.effective.pointer(&path);
            let old_source = base.map_or(Layer::Default, |base| source(&base.sources, &path));
            let new_source = source(&candidate.sources, &path);
            // The daemon checks the delta, including equal values that changed source.
            if old == new && old_source == new_source {
                return None;
            }
            let mut field = FieldChange::new(
                MODULE_ID,
                path.clone(),
                RecordedValue::new(old.cloned().unwrap_or(Value::Null)),
                RecordedValue::new(new.cloned().unwrap_or(Value::Null)),
                applies(&path),
            );
            field.old_source = old_source;
            field.new_source = new_source;
            Some(field)
        })
        .collect()
}

/// How a change at `path` applies: as the nearest setting at or above it says.
fn applies(path: &str) -> ApplyKind {
    let mut node = schema().normalized();
    let mut kind = &node["x-ck-apply"];
    for key in path.split('/').skip(1) {
        let key = key.replace("~1", "/").replace("~0", "~");
        let Some(child) = subc_config::child_schema(node, &key) else {
            break;
        };
        node = child;
        kind = node.get("x-ck-apply").unwrap_or(kind);
    }
    serde_json::from_value(kind.clone()).expect("every setting says how it applies")
}

fn leaf_paths(value: &Value, path: &str, paths: &mut BTreeSet<String>) {
    match value {
        Value::Object(object) if !object.is_empty() => {
            for (key, value) in object {
                leaf_paths(value, &pointer(path, key), paths);
            }
        }
        _ if !path.is_empty() => {
            paths.insert(path.into());
        }
        _ => {}
    }
}

fn source(sources: &BTreeMap<String, Layer>, mut path: &str) -> Layer {
    // When an empty map gains entries (or the reverse), the daemon also compares
    // the map at its own pointer. On the populated side it uses the first entry's source.
    let prefix = format!("{path}/");
    if let Some((_, layer)) = sources
        .range(prefix.clone()..)
        .next()
        .filter(|(field, _)| field.starts_with(&prefix))
    {
        return *layer;
    }
    loop {
        if let Some(&source) = sources.get(path) {
            return source;
        }
        let Some((parent, _)) = path.rsplit_once('/') else {
            return Layer::Default;
        };
        path = parent;
    }
}

#[cfg(test)]
mod tests;
