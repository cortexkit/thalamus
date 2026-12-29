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

pub(super) fn recorded_login_planes() -> (Value, Value, Value) {
    // Selected rows from the catalog at version 1797123960252.
    let response = |resolved_at_ms: i64, models| {
        json!({
            "source": "models.dev", "catalog_version": 1797123960252_i64,
            "resolved_at_ms": resolved_at_ms, "models": models
        })
    };
    let mut ordinary = response(
        1797129490019,
        json!({
            "google/antigravity-gemini-4-neon": {"limit.context": 524288, "limit.output": 65536},
            "openai/gpt-6.3-astra": {"limit.context": 1050000, "limit.output": 128000},
            "openai/chat-latest": {"limit.context": 400000},
            "anthropic/claude-opus-5-5": {"limit.context": 1000000}
        }),
    );
    ordinary["login_methods"] = json!([
        {"model": "google/antigravity-gemini-4-neon", "auth_methods": ["antigravity"],
            "source_ref": "https://antigravity.google/docs/models#gemini-4-neon", "review_by_ms": 1800835200000_i64},
        {"model": "openai/gpt-6.3-astra", "auth_methods": ["apikey", "chatgpt"],
            "source_ref": "https://developers.openai.com/codex/models?surface=cli", "review_by_ms": 1802131200000_i64}
    ]);
    let mut chatgpt = response(
        1797129490984,
        json!({
            "openai/gpt-6.3-astra": {"limit.context": 872000, "limit.output": 128000},
            "openai/chat-latest": {"limit.context": 400000}
        }),
    );
    chatgpt["plane"] =
        json!({"provider_id": "openai", "auth_method": "chatgpt", "kind": "quota_proxy"});
    let mut oauth = response(
        1797129491028,
        json!({"anthropic/claude-opus-5-5": {"limit.context": 1000000}}),
    );
    oauth["plane"] =
        json!({"provider_id": "anthropic", "auth_method": "oauth", "kind": "quota_proxy"});
    (ordinary, chatgpt, oauth)
}

fn write_reply(dir: &Path, name: &str, reply: &Value) {
    fs::write(dir.join(name), serde_json::to_vec(reply).unwrap()).unwrap();
}

#[test]
fn offline_render_uses_disclosed_planes_and_leaves_missing_ones_uncovered() {
    let scratch = tempfile::tempdir().unwrap();
    let (ordinary, chatgpt, oauth) = recorded_login_planes();
    write_reply(scratch.path(), "01-ordinary.json", &ordinary);
    write_reply(scratch.path(), "chatgpt.json", &chatgpt);
    write_reply(scratch.path(), "oauth.json", &oauth);

    let facts =
        serde_json::to_value(command::read_snapshot(scratch.path()).unwrap().facts).unwrap();
    assert_eq!(
        facts["sign_ins"],
        json!({
            "antigravity": {"google/antigravity-gemini-4-neon": {}},
            "apikey": {"openai/gpt-6.3-astra": {}},
            "chatgpt": {"openai/gpt-6.3-astra": {"limit": {"context": 872000}}}
        })
    );
    assert_eq!(
        facts["models"]["google/antigravity-gemini-4-neon"]["limit"],
        json!({"context": 524288, "output": 65536})
    );
}

#[test]
fn offline_render_rejects_repeated_planes_even_if_undisclosed() {
    let (ordinary, chatgpt, oauth) = recorded_login_planes();
    for (name, reply) in [("openai/chatgpt", chatgpt), ("anthropic/oauth", oauth)] {
        let scratch = tempfile::tempdir().unwrap();
        write_reply(scratch.path(), "01-ordinary.json", &ordinary);
        write_reply(scratch.path(), "first.json", &reply);
        write_reply(scratch.path(), "second.json", &reply);
        let Err(error) = command::read_snapshot(scratch.path()) else {
            panic!("accepted repeated plane {name}");
        };
        assert_eq!(error.to_string(), format!("repeated catalog plane: {name}"));
    }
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
    assert_eq!(newer, ["limit.input"]);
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
fn same_version_sign_in_reply_must_match_the_ordinary_catalog_trust_id() {
    let mut ordinary = fixture().ordinary;
    ordinary.trust_id = Some("a".repeat(32));
    let mut snapshot = Snapshot::new(ordinary);
    let mut reply: CatalogGetResponse = serde_json::from_value(json!({
        "source":"models.dev", "catalog_version": 42, "resolved_at_ms": 1786532400000_i64,
        "plane":{"provider_id":"openai", "auth_method":"chatgpt", "kind":"quota_proxy"},
        "models":{"openai/gpt-example":{"limit.context":20}}
    }))
    .unwrap();
    for trust_id in [None, Some("b".repeat(32))] {
        reply.trust_id = trust_id;
        assert_eq!(
            snapshot.add_plane("openai", "chatgpt", reply.clone()),
            Err("catalog trust changed between reads")
        );
    }
    reply.trust_id = Some("a".repeat(32));
    snapshot.add_plane("openai", "chatgpt", reply).unwrap();
    assert_eq!(
        snapshot.facts.sign_ins["chatgpt"]["openai/gpt-example"]["limit"]["context"],
        20
    );
}

#[test]
fn catalog_trust_wire_and_saved_facts() {
    use fusiform_protocol::{
        read_catalog_trust, CatalogUse, CatalogWithdrawnDetail, StatusResponse,
    };
    // Written by Model Catalog's own trust-file writer and request path.
    let root =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/catalog_trust/test-vectors");
    let data = |name: &str| std::fs::read(root.join(format!("{name}.json"))).unwrap();
    let file = |name: &str| read_catalog_trust(&root.join(format!("{name}.json"))).unwrap();
    let original = file("verified-file");
    let recovered = file("recovered-file");
    let restored = file("restored-file-after");
    assert_eq!(file("restored-file-before"), original);
    assert_ne!(original.id, recovered.id);
    assert_ne!(recovered.id, restored.id);
    for case in [
        "verified",
        "first-release-pending",
        "upgraded",
        "withdrawn",
        "recovered",
        "restored",
        "proof-pending",
    ] {
        let current = match case {
            "proof-pending" | "restored" => restored.clone(),
            _ => file(&format!("{case}-file")),
        };
        let status: StatusResponse =
            serde_json::from_slice(&data(&format!("{case}-status"))).unwrap();
        let proof = status.trust.unwrap();
        assert_eq!(proof.trust, current);
        assert_eq!(proof.proof_pending, case == "proof-pending");
        assert_eq!(
            current.permits(Some(&current.id)),
            match case {
                "withdrawn" => CatalogUse::Withdrawn,
                "first-release-pending" => CatalogUse::Refresh,
                _ => CatalogUse::Current,
            }
        );
        assert_eq!(
            current.permits(Some(&original.id)),
            match case {
                "withdrawn" => CatalogUse::Withdrawn,
                "verified" => CatalogUse::Current,
                _ => CatalogUse::Refresh,
            }
        );
        assert_eq!(
            current.permits(None),
            match case {
                "withdrawn" => CatalogUse::Withdrawn,
                "upgraded" => CatalogUse::Current,
                _ => CatalogUse::Refresh,
            }
        );
    }
    let refusal: Value = serde_json::from_slice(&data("withdrawn-catalog-get")).unwrap();
    assert_eq!(refusal["code"], fusiform_protocol::CODE_CATALOG_WITHDRAWN);
    let detail: CatalogWithdrawnDetail = serde_json::from_value(refusal["detail"].clone()).unwrap();
    assert_eq!(detail.trust, file("withdrawn-file"));
    let snapshot = Snapshot::new(serde_json::from_slice(&data("catalog-get")).unwrap());
    let scratch = tempfile::tempdir().unwrap();
    let dir = cache::prepare(&cache::folder(scratch.path())).unwrap();
    let first = cache::publish(&dir, &snapshot, None, None).unwrap();
    let read = |paths: &Paths| {
        serde_json::from_slice::<FactsFile>(&std::fs::read(&paths.facts).unwrap()).unwrap()
    };
    let saved = read(&first);
    assert_eq!(saved.trust_id.as_ref(), Some(&original.id));
    assert_eq!(
        recovered.permits(saved.trust_id.as_deref()),
        CatalogUse::Refresh
    );
    let mut same = snapshot.ordinary;
    same.trust_id = Some(recovered.id.clone());
    let second = cache::publish(&dir, &Snapshot::new(same), None, Some(&first)).unwrap();
    assert_ne!(first, second);
    assert_eq!(read(&first).trust_id, Some(original.id));
    assert_eq!(read(&second).trust_id, Some(recovered.id));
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
            "reasoning_options":[{"type":"effort","values":["low","medium","high"]}],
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
fn opencode_efforts_follow_the_catalog_without_replacing_other_options() {
    let mut snapshot = fixture();
    let row = snapshot.ordinary.models["openai/gpt-example"].clone();
    snapshot.ordinary.models.insert("openai/new".into(), row);
    let mut base = base();
    let old = json!([{"type":"toggle"},{"type":"effort","values":["low"]}]);
    for model in ["gpt-example", "gpt-example-mini"] {
        base["openai"]["models"][model]["reasoning_options"] = old.clone();
    }
    let rendered = snapshot.render_models(base).unwrap();
    let models = &rendered["openai"]["models"];
    let effort = json!({"type":"effort","values":["low","medium","high"]});
    assert_eq!(models["new"]["reasoning_options"], json!([effort]));
    assert_eq!(
        models["gpt-example"]["reasoning_options"],
        json!([{"type":"toggle"},effort])
    );
    assert_eq!(models["gpt-example-mini"]["reasoning_options"], old);
    assert_eq!(snapshot.render_models(rendered.clone()).unwrap(), rendered);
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
fn cache_keeps_the_newest_pair_and_grants_one_day_after_supersession() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = cache::prepare(&cache::folder(scratch.path())).unwrap();
    let mut snapshot = fixture();
    let models = snapshot.render_models(base()).unwrap();
    let old = cache::publish(&dir, &snapshot, Some(&models), None).unwrap();
    snapshot.facts.catalog_version += 1;
    snapshot.facts.sign_ins.clear();
    let newest = cache::publish(&dir, &snapshot, Some(&models), Some(&old)).unwrap();
    let trust = crate::catalog_trust::Checker::open(scratch.path());
    assert_eq!(cached(scratch.path(), &trust), Some(newest.clone()));
    let then = SystemTime::now();
    cache::prune(
        scratch.path(),
        &newest,
        then + Duration::from_secs(20 * 3600),
    )
    .unwrap();
    assert!(old.facts.is_file() && old.models.as_ref().unwrap().is_file());
    cache::prune(
        scratch.path(),
        &newest,
        then + Duration::from_secs(28 * 3600),
    )
    .unwrap();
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

pub(crate) fn publish_opus(root: &Path) {
    let ordinary: CatalogGetResponse = serde_json::from_value(json!({
        "source":"models.dev", "catalog_version":42, "resolved_at_ms":1798000000000_i64,
        "models":{"anthropic/claude-opus-5-6":{
            "model.name":"Claude Opus 5.6", "model.release_date":"2026-12-21",
            "limit.context":1000000, "limit.output":128000,
            "capability.input_modalities":["image","pdf","text"], "capability.output_modalities":["text"],
            "capability.attachment":true, "capability.tool_call":true, "capability.temperature":false,
            "capability.reasoning":true, "capability.reasoning_options":[{"type":"effort","values":["low","medium","high","xhigh","max"]}],
            "capability.reasoning_default":{"type":"effort","value":"medium"},
            "wire.family":"anthropic.messages", "wire.npm":"@ai-sdk/anthropic", "wire.api":"https://api.anthropic.com/v1"
        }}
    })).unwrap();
    let snapshot = Snapshot::new(ordinary);
    let models = snapshot.render_models(json!({"anthropic":{"id":"anthropic","name":"Anthropic","env":["ANTHROPIC_API_KEY"],"npm":"@ai-sdk/anthropic","models":{}}})).unwrap();
    let dir = cache::prepare(&cache::folder(root)).unwrap();
    cache::publish(&dir, &snapshot, Some(&models), None).unwrap();
}

pub(crate) fn publish_test_version(root: &Path, version: i64, with_models: bool) -> Paths {
    publish_trusted_version(root, version, with_models, None)
}

pub(crate) fn publish_trusted_version(
    root: &Path,
    version: i64,
    with_models: bool,
    trust_id: Option<&str>,
) -> Paths {
    let models = with_models.then(base);
    publish_trusted_models(root, version, models.as_ref(), trust_id)
}

/// [`publish_trusted_version`] with the model list `models`.
pub(crate) fn publish_trusted_models(
    root: &Path,
    version: i64,
    models: Option<&Value>,
    trust_id: Option<&str>,
) -> Paths {
    let dir = cache::prepare(&cache::folder(root)).unwrap();
    let mut snapshot = fixture();
    snapshot.facts.catalog_version = version;
    snapshot.facts.trust_id = trust_id.map(str::to_owned);
    cache::publish(&dir, &snapshot, models, None).unwrap()
}

#[cfg(target_os = "linux")]
pub(crate) fn assert_process_paths(pid: u32, paths: &Paths) {
    let env = fs::read(format!("/proc/{pid}/environ")).unwrap();
    let get = |key| {
        env.split(|byte| *byte == 0)
            .find_map(|entry| entry.strip_prefix(format!("{key}=").as_bytes()))
    };
    assert_eq!(
        get(crate::catalog_trust::ID_ENV),
        paths.trust_id.as_ref().map(String::as_bytes)
    );
    if paths.trust_id.is_some() {
        assert!(get(crate::catalog_trust::FILE_ENV).is_some());
    }
    assert_eq!(
        get(MARKER),
        Some(paths.facts.as_os_str().as_encoded_bytes())
    );
    assert_eq!(
        get(MODELS_PATH),
        paths
            .models
            .as_ref()
            .map(|path| path.as_os_str().as_encoded_bytes())
    );
}

#[test]
fn cache_keeps_the_pair_named_by_a_live_holder_past_the_grace_period() {
    use thalamus_harness::process_identity::read_identity;
    use thalamus_holder::record;

    let scratch = tempfile::tempdir().unwrap();
    let root = scratch.path();
    let old = publish_test_version(root, 42, true);
    let newest = publish_test_version(root, 43, true);
    let now = SystemTime::now() + Duration::from_secs(8 * 86400);
    let mut record = crate::holder_launch::compat::tests::record();
    record.holder.identity = read_identity(std::process::id()).unwrap().unwrap();
    let dir = thalamus_holder::holders_dir(root);
    fs::create_dir(&dir).unwrap();
    let path = record::record_path(&dir, &record.host_id);
    record::write_record(&path, &record).unwrap();
    held::write(&dir, &record, old.clone()).unwrap();

    cache::prune(root, &newest, now).unwrap();
    assert!(old.facts.is_file() && old.models.as_ref().unwrap().is_file());

    // A replacement holder does not inherit the previous process's pin.
    record.holder.identity.start.push_str("-other");
    record::write_record(&path, &record).unwrap();
    cache::prune(root, &newest, now).unwrap();
    assert!(!old.facts.exists() && !old.models.unwrap().exists());
    assert!(held::read(&dir, &record).is_none());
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
        "pi":{"hosted_heads":{"node":root,"pi":root.join("cli.js")}}
    });
    let config = |card: &Value| {
        Arc::new(LaunchConfig::resolve(
            root,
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

#[test]
fn the_same_modalities_in_another_order_keep_the_bases_list() {
    let ordinary: CatalogGetResponse = serde_json::from_value(json!({
        "source": "models.dev", "catalog_version": 1, "resolved_at_ms": 1,
        "models": {
            "openai/same": {"capability.input_modalities": ["image", "pdf", "text"]},
            "openai/more": {"capability.input_modalities": ["image", "text"]}
        }
    }))
    .unwrap();
    let base = json!({"openai": {"id": "openai", "models": {
        "same": {"id": "same", "modalities": {"input": ["pdf", "image", "text"], "output": ["text"]}},
        "more": {"id": "more", "modalities": {"input": ["text"], "output": ["text"]}}
    }}});
    let snapshot = Snapshot::new(ordinary);
    let rendered = snapshot.render_models(base.clone()).unwrap();
    let input = |id: &str| rendered["openai"]["models"][id]["modalities"]["input"].clone();
    assert_eq!(input("same"), json!(["pdf", "image", "text"]));
    assert_eq!(input("more"), json!(["image", "text"]));
    assert_eq!(
        snapshot.changes(&base, &rendered),
        ["openai/more modalities.input: [\"text\"] -> [\"image\",\"text\"]"]
    );
}

#[test]
fn a_model_missing_from_the_base_gets_a_complete_row_and_a_listed_one_keeps_its_own() {
    let mut snapshot = fixture();
    let facts = json!({
        "model.release_date":"2026-12-21", "capability.attachment":true,
        "capability.temperature":false, "capability.tool_call":true,
        "capability.output_modalities":["text"], "model.status":null,
        "wire.family":"openai.responses",
        "wire.npm":{"value":"@ai-sdk/openai", "from":"model"},
        "wire.api":{"value":"https://api.example.com/v1", "from":"provider"},
    });
    for id in ["openai/gpt-example", "openai/gpt-example-mini"] {
        let row = snapshot.ordinary.models.get_mut(id).unwrap();
        for (key, value) in facts.as_object().unwrap() {
            row.insert(key.clone(), value.clone());
        }
    }
    // Fusiform answers only the facts it is asked for.
    let asked = super::refresh::tests_args();
    for fact in NEW_MODEL_FACTS
        .iter()
        .map(|(fact, _)| fact)
        .chain(WIRE_FACTS)
    {
        let asked = asked["fact_prefixes"].as_array().unwrap();
        assert!(asked.contains(&json!(fact)), "{fact}");
    }
    let base = base();
    let rendered = snapshot.render_models(base.clone()).unwrap();
    let new = &rendered["openai"]["models"]["gpt-example-mini"];
    assert_eq!(new["release_date"], "2026-12-21");
    assert_eq!(new["attachment"], true);
    assert_eq!(new["temperature"], false);
    assert_eq!(new["tool_call"], true);
    assert_eq!(new["modalities"]["output"], json!(["text"]));
    assert_eq!(
        new["provider"],
        json!({"npm":"@ai-sdk/openai", "api":"https://api.example.com/v1"})
    );
    let listed = &rendered["openai"]["models"]["gpt-example"];
    for key in [
        "release_date",
        "attachment",
        "temperature",
        "tool_call",
        "provider",
    ] {
        assert_eq!(
            listed.get(key),
            base["openai"]["models"]["gpt-example"].get(key),
            "{key}"
        );
    }
    // Neither an unverified kind of request nor one that isn't a chat's is offered.
    for family in [None, Some("openai.images")] {
        let row = snapshot.ordinary.models.get_mut("openai/gpt-example-mini");
        let row = row.unwrap();
        row.remove("wire.family");
        row.extend(family.map(|family| ("wire.family".to_owned(), json!(family))));
        let rendered = snapshot.render_models(base.clone()).unwrap();
        let left_out = &rendered["openai"]["models"]["gpt-example-mini"];
        assert!(left_out.get("release_date").is_none(), "{family:?}");
    }
}

#[test]
fn an_alias_routes_own_default_wins_over_the_vendor_default() {
    let mut ordinary = fixture().ordinary;
    let options = json!([{"type": "effort", "values": ["low", "medium", "high"]}]);
    ordinary
        .models
        .get_mut("openai/gpt-example-mini")
        .unwrap()
        .extend([
            ("capability.reasoning_options".into(), options.clone()),
            (
                "capability.reasoning_default".into(),
                json!({"type": "effort", "value": "low"}),
            ),
            ("route.reasoning_default".into(), json!("high")),
        ]);
    // An alias row with no vendor default still serves the route's own.
    ordinary.models.insert(
        "google/gemini-example-alias".into(),
        [
            ("capability.reasoning_options".into(), options),
            ("route.reasoning_default".into(), json!("medium")),
        ]
        .into(),
    );
    let facts = serde_json::to_value(Snapshot::new(ordinary).facts).unwrap();
    assert_eq!(
        facts["models"]["openai/gpt-example-mini"]["reasoning_default"],
        "high"
    );
    assert_eq!(
        facts["models"]["google/gemini-example-alias"]["reasoning_default"],
        "medium"
    );
    assert!(super::refresh::tests_args()["fact_prefixes"]
        .as_array()
        .unwrap()
        .contains(&json!("route.reasoning_default")));
}

/// Facts of the trusted catalog are chosen over newer ones from another period. Without
/// any, the newest of all is named, for its launch to be refused or read again.
#[test]
fn saved_facts_are_chosen_by_trust_before_version() {
    use crate::catalog_trust::tests::{verified, write_trust};
    let (current, other) = ("b".repeat(32), "a".repeat(32));
    let scratch = tempfile::tempdir().unwrap();
    let root = scratch.path();
    let older = publish_trusted_version(root, 42, true, Some(&current));
    let newer = publish_trusted_version(root, 43, true, Some(&other));
    let chosen = || cached(root, &crate::catalog_trust::Checker::open(root));
    assert_eq!(chosen(), Some(newer.clone()));
    write_trust(root, &verified(&current));
    assert_eq!(chosen(), Some(older));
    write_trust(root, &verified(&"c".repeat(32)));
    assert_eq!(chosen(), Some(newer));
}
