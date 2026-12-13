use super::*;
use crate::config::{Deployment, LaunchConfig};
use serde_json::json;
use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime},
};

fn vectors() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("test-vectors/model-facts-v1")
}

fn fixture() -> Snapshot {
    command::read_snapshot(&vectors().join("catalog")).unwrap()
}

fn base() -> Value {
    serde_json::from_slice(&fs::read(vectors().join("base.json")).unwrap()).unwrap()
}

#[test]
fn pinned_protocol_fact_keys_match_the_exported_fields() {
    let pinned: BTreeSet<_> = fusiform_protocol::SERVED_FACTS
        .iter()
        .map(|fact| fact.key)
        .collect();
    let newer: Vec<_> = FACTS
        .iter()
        .filter(|fact| !pinned.contains(fact.catalog))
        .map(|fact| fact.catalog)
        .collect();
    assert_eq!(newer, ["limit.input", "capability.persistent_reasoning"]);
    let snapshot = fixture();
    let facts = serde_json::to_value(snapshot.facts).unwrap();
    assert_eq!(
        facts["models"]["openai/gpt-example"],
        json!({
            "name": "GPT Example", "limit": {"context": 1000000, "input": 872000, "output": 128000},
            "input_modalities": ["text", "image"], "reasoning_options": ["low", "medium", "high"],
            "reasoning_default": "medium", "persistent_reasoning": true
        })
    );
    assert_eq!(
        facts["models"]["anthropic/claude-example"],
        json!({
            "name": "Claude Example", "limit": {"context": 200000}
        }),
        "null limit.input and a distinct preserved-reasoning fact must stay absent"
    );
}

#[test]
fn reasoning_projection_exports_only_effort_and_compares_projected_plane_facts() {
    let mut ordinary = fixture().ordinary;
    ordinary
        .models
        .get_mut("openai/gpt-example-mini")
        .unwrap()
        .extend([
            (
                "capability.reasoning_options".into(),
                json!([{"type": "toggle"}]),
            ),
            (
                "capability.reasoning_default".into(),
                json!({"type": "effort", "value": "low"}),
            ),
        ]);
    let mut snapshot = Snapshot::new(ordinary);
    let chatgpt: CatalogGetResponse = serde_json::from_value(json!({
        "source": "models.dev", "catalog_version": 42, "resolved_at_ms": 1786532400000_i64,
        "plane": {"provider_id": "openai", "auth_method": "chatgpt", "kind": "quota_proxy"},
        "models": {
            "openai/gpt-example": {
                "capability.reasoning_options": [
                    {"type": "toggle"}, {"type": "effort", "values": ["low", "medium", "high"]}
                ],
                "capability.reasoning_default": {"type": "effort", "value": "high"}
            },
            "openai/gpt-example-mini": {
                "capability.reasoning_options": [{"type": "effort", "values": ["low", "medium"]}],
                "capability.reasoning_default": {"type": "toggle", "value": true}
            }
        }
    }))
    .unwrap();
    snapshot.add_plane("openai", "chatgpt", chatgpt).unwrap();
    let facts = serde_json::to_value(snapshot.facts).unwrap();
    let mini = &facts["models"]["openai/gpt-example-mini"];
    assert!(mini.get("reasoning_options").is_none());
    assert!(mini.get("reasoning_default").is_none());
    assert_eq!(
        facts["sign_ins"]["chatgpt"],
        json!({
            "openai/gpt-example": {"reasoning_default": "high"},
            "openai/gpt-example-mini": {"reasoning_options": ["low", "medium"]}
        })
    );
}

#[test]
fn sign_in_planes_use_only_allowlisted_models_and_changed_facts() {
    let facts = serde_json::to_value(fixture().facts).unwrap();
    assert_eq!(
        facts["sign_ins"],
        json!({
            "chatgpt": {
                "openai/gpt-example": {"limit": {"context": 500000, "input": 400000}, "persistent_reasoning": false},
                "openai/gpt-example-mini": {}
            },
            "oauth": {"anthropic/claude-example": {}}
        })
    );
    let mut ordinary = fixture().ordinary;
    ordinary.login_methods[0].auth_methods.push("apikey".into());
    let mut snapshot = Snapshot::new(ordinary);
    let reply: CatalogGetResponse = serde_json::from_value(json!({
        "source":"models.dev", "catalog_version": 42, "resolved_at_ms": 1786532400000_i64,
        "plane":{"provider_id":"openai", "auth_method":"apikey", "kind":"upstream"},
        "models":{"openai/gpt-example-mini":{"limit.context":20}}
    }))
    .unwrap();
    let explicit = snapshot
        .planes
        .get(&("openai".into(), "apikey".into()))
        .unwrap()
        .clone();
    snapshot.add_plane("openai", "apikey", reply).unwrap();
    assert_eq!(
        snapshot.facts.sign_ins["apikey"]
            .keys()
            .cloned()
            .collect::<BTreeSet<_>>(),
        explicit
    );
    assert_eq!(explicit, BTreeSet::from(["openai/gpt-example".into()]));
}

#[test]
fn render_keeps_base_model_fields_and_adds_models_only_under_known_providers() {
    let base = base();
    let snapshot = fixture();
    let rendered = snapshot.render_models(base.clone()).unwrap();
    assert_eq!(
        rendered["openai"]["models"]["gpt-example"],
        json!({
            "id":"gpt-example", "name":"GPT Example", "reasoning":true, "tool_call":true,
            "cost":{"input":1,"output":2}, "limit":{"context":1000000,"input":872000,"output":128000},
            "modalities":{"input":["text","image"],"output":["text"]}
        })
    );
    assert_eq!(
        rendered["openai"]["models"]["base-only"],
        base["openai"]["models"]["base-only"]
    );
    assert_eq!(
        rendered["anthropic"]["models"]["claude-example"]["limit"],
        base["anthropic"]["models"]["claude-example"]["limit"]
    );
    assert!(rendered.get("unconfigured").is_none());
    assert_eq!(
        rendered["openai"]["models"]["gpt-example-mini"],
        json!({
            "id":"gpt-example-mini", "name":"GPT Example Mini", "reasoning":false,
            "npm":"@ai-sdk/openai", "api":"https://api.openai.com/v1", "env":["OPENAI_API_KEY"],
            "limit":{"context":128000,"output":16000}
        })
    );
    let changes = snapshot.changes(&base, &rendered);
    assert!(changes.contains(&"openai/gpt-example limit.context: 256000 -> 1000000".into()));
    assert!(
        changes.contains(&"openai/gpt-example [chatgpt] limit.context: 1000000 -> 500000".into())
    );
    assert!(changes.contains(&"openai/gpt-example persistent_reasoning: (absent) -> true".into()));
    assert!(
        changes.contains(&"openai/gpt-example reasoning_default: (absent) -> \"medium\"".into())
    );
    assert!(changes.contains(&"unconfigured/model name: (absent) -> \"No base provider\"".into()));
}

#[test]
fn newer_version_with_identical_covered_content_does_not_rewrite() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = cache::prepare(&cache::folder(scratch.path())).unwrap();
    let mut snapshot = fixture();
    let models = snapshot.render_models(base()).unwrap();
    let original = cache::publish(&dir, &snapshot, Some(&models), None).unwrap();
    let then = fs::metadata(&original.facts).unwrap().modified().unwrap();
    snapshot.facts.catalog_version += 1;
    snapshot.facts.resolved_at_ms += 1;
    let unchanged = cache::publish(&dir, &snapshot, Some(&models), Some(&original)).unwrap();
    assert_eq!(unchanged, original);
    assert_eq!(
        fs::metadata(&original.facts).unwrap().modified().unwrap(),
        then
    );
    assert_eq!(fs::read_dir(dir).unwrap().count(), 2);
}

#[test]
fn cache_keeps_the_newest_pair_and_grants_seven_days_after_supersession() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = cache::prepare(&cache::folder(scratch.path())).unwrap();
    let mut snapshot = fixture();
    let models = snapshot.render_models(base()).unwrap();
    let old = cache::publish(&dir, &snapshot, Some(&models), None).unwrap();
    snapshot.facts.catalog_version += 1;
    snapshot.facts.sign_ins.clear();
    let newest = cache::publish(&dir, &snapshot, Some(&models), Some(&old)).unwrap();
    assert_eq!(cached(scratch.path()), Some(newest.clone()));
    let then = SystemTime::now();
    cache::prune(&newest, then + Duration::from_secs(6 * 86400)).unwrap();
    assert!(old.facts.is_file() && old.models.as_ref().unwrap().is_file());
    cache::prune(&newest, then + Duration::from_secs(8 * 86400)).unwrap();
    assert!(!old.facts.exists() && !old.models.unwrap().exists());
    assert!(newest.facts.is_file() && newest.models.as_ref().unwrap().is_file());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&newest.facts).unwrap().permissions().mode() & 0o777,
            0o444
        );
        assert_eq!(
            fs::metadata(newest.models.unwrap())
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o444
        );
        assert_eq!(
            fs::metadata(dir).unwrap().permissions().mode() & 0o777,
            0o700
        );
    }
}

#[test]
fn cached_paths_are_applied_at_start_only_when_enabled_and_available() {
    let scratch = tempfile::tempdir().unwrap();
    let root = scratch.path();
    let mut card = json!({
        "format":2,
        "opencode2":{"executable":root.join("opencode"),"plugin":root,"hosts":{"env":{
            "CORTEXKIT_MODEL_FACTS":"not-the-cache", "OPENCODE_MODELS_PATH":"pinned.json"
        }}},
        "pi":{"hosted_heads":{"node":root,"pi":root.join("pi")}}
    });
    let config = |card: &Value| {
        Arc::new(LaunchConfig::resolve(
            Deployment::parse(&serde_json::to_vec(card).unwrap()).unwrap(),
            Default::default(),
        ))
    };
    let off = config(&card);
    card["model_facts"] = json!({"enabled":true});
    let on = config(&card);
    assert!(crate::wire::start_compat(root, on.clone())
        .model_paths()
        .is_none());
    let env = &off.opencode2.as_ref().unwrap().hosts.env;
    assert!(!env.contains_key(MARKER));
    assert_eq!(env[MODELS_PATH], "pinned.json");
    let dir = cache::prepare(&cache::folder(root)).unwrap();
    let paths = cache::publish(&dir, &fixture(), Some(&base()), None).unwrap();
    assert!(crate::wire::start_compat(root, off).model_paths().is_none());
    let cached = crate::wire::start_compat(root, on.clone())
        .model_paths()
        .unwrap();
    let launch = on.with_model_paths(&cached);
    for env in [
        &launch.opencode2.unwrap().hosts.env,
        &launch.pi.unwrap().hosted_heads.unwrap().env,
    ] {
        assert_eq!(Path::new(&env[MARKER]), paths.facts);
        assert_eq!(Path::new(&env[MODELS_PATH]), paths.models.as_ref().unwrap());
    }
}
