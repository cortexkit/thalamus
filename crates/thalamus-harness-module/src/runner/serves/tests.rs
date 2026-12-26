use crate::opencode2::MODEL_POLL;
use crate::runner::key_providers::KeyProviders;
use crate::runner::program_refusal::NoProgram;
use crate::runner::serves::all_models;
use crate::runner::serves::bounded_list;
use crate::runner::serves::claude_code_list;
use crate::runner::serves::explicit_models;
use crate::runner::serves::generation;
use crate::runner::serves::MAX_MODEL_IDS;
use crate::runner::serves::MAX_PROVIDERS;
use crate::runner::serves::*;
use crate::RunnerAssembly;
use cortexkit_claustrum_client::CredentialResolver;
use cortexkit_role_llm_runner::capabilities::SERVES;
use cortexkit_role_llm_runner::serves::Serves;
use cortexkit_role_llm_runner::serves::ServesLogin;
use cortexkit_role_llm_runner::serves::{check_serves, decode_serves};
use serde_json::Value;
use serde_json::{json, to_value};
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::future::ready;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::watch;

#[test]
fn serves_generation_hashes_the_canonical_lists_and_reasons() {
    let build = |models: &[&str]| {
        let harnesses = BTreeMap::from([
            ("pi".into(), vec![all_models("anthropic")]),
            ("claude-code".into(), vec![]),
            (
                "opencode2".into(),
                vec![explicit_models(
                    "opencode".into(),
                    models.iter().map(|model| (*model).into()).collect(),
                )
                .with_login(ServesLogin::None)],
            ),
        ]);
        let absent = BTreeMap::from([("claude-code".into(), "not_installed".into())]);
        Serves::new(generation(&harnesses, &absent))
            .with_harnesses(harnesses)
            .with_absent(absent)
    };
    let first = build(&["beta-free", "alpha-free"]);
    assert_eq!(
        to_value(&first).unwrap(),
        json!({
            "generation": "11d3b646024f27a91a4a1364f165e5ab2c88e2db960f6203bf5eeadbbeaeeac7",
            "harnesses": {
                "claude-code": [],
                "opencode2": [{"provider": "opencode", "models": ["alpha-free", "beta-free"], "login": "none"}],
                "pi": [{"provider": "anthropic", "models": "all"}]
            },
            "absent": {"claude-code": "not_installed"}
        })
    );
    assert_eq!(
        first.generation,
        build(&["alpha-free", "beta-free"]).generation
    );
    assert_ne!(first.generation, build(&["alpha-free"]).generation);
}

#[test]
fn published_contracts_accept_the_serves_capture_with_the_reasons() {
    const HELLO: &str =
        include_str!("../../../../thalamus-harness-module/test-vectors/routing-runner-serves-v1/all-harnesses.json");
    const DESCRIBE: &str =
        include_str!("../../../../thalamus-harness-module/test-vectors/routing-runner-serves-v1/describe-serves.json");
    let runner = serde_json::from_str::<Value>(HELLO).unwrap();
    let runner = cortexkit_role_routing::parse_consumer_declarations(&json!({"runner": runner}))
        .unwrap()
        .runner
        .unwrap();
    assert_eq!(runner.typed_harness_limits().unwrap().unwrap().len(), 3);

    let mut reply: Value = serde_json::from_str(DESCRIBE).unwrap();
    let raw = reply.as_object_mut().unwrap().remove(SERVES).unwrap();
    let serves = decode_serves(&raw, runner.harnesses.as_deref()).unwrap();
    let serves = serves.with_absent(BTreeMap::new());
    State(Mutex::new(serves), Default::default()).describe(&json!({"serves": true}), &mut reply);
    let served = reply[SERVES].as_object_mut().unwrap();
    // It says so when nothing is absent, too: a reader knows by it that the words are used.
    assert_eq!(served.remove("absent"), Some(json!({})));
    assert_eq!(reply.to_string(), DESCRIBE);
}

/// Where [`the_reasons_for_an_absent_harness_are_pinned`] writes the replies.
const OUTPUT: &str = "THALAMUS_SERVES_ABSENT_VECTOR_OUTPUT";

#[test]
fn the_reasons_for_an_absent_harness_are_pinned() {
    let output = std::env::var_os(OUTPUT).map(std::path::PathBuf::from);
    let vectors = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("test-vectors/routing-runner-serves-v4");
    let state = State::new(|harness| harness != "opencode2");
    state.replace("claude-code", claude_code_list(vec![]));
    state.replace("antigravity", Some(vec![all_models("google-antigravity")]));
    let mut generations = BTreeSet::new();
    let declared = ["antigravity", "claude-code", "opencode2", "pi"].map(str::to_owned);
    for (name, why) in [
        ("empty-without-a-reason", NoList::Empty),
        ("not-installed", NoList::Absent(Absent::NotInstalled)),
        ("broken", NoList::Absent(Absent::Broken)),
        ("not-allowed", NoList::Absent(Absent::NotAllowed)),
        ("not-known-yet", NoList::NotReady),
    ] {
        state.withdraw("pi", why);
        let mut reply = json!({});
        state.describe(&json!({"serves": true}), &mut reply);
        let raw = &reply[SERVES];
        assert!(generations.insert(raw["generation"].to_string()), "{name}");
        let served = decode_serves(raw, Some(&declared)).unwrap();
        let word = (name != "empty-without-a-reason" && name != "not-known-yet")
            .then(|| name.replace('-', "_"));
        assert_eq!(served.absent_reason("pi"), word.as_deref(), "{name}");
        let file = format!("{name}.json");
        if let Some(output) = &output {
            std::fs::create_dir_all(output).unwrap();
            std::fs::write(output.join(&file), raw.to_string()).unwrap();
        } else {
            let pinned = std::fs::read_to_string(vectors.join(&file)).unwrap();
            assert_eq!(raw.to_string(), pinned, "{name}");
        }
    }
}

#[test]
fn serves_does_not_publish_a_partial_list_at_the_contract_bounds() {
    let providers = |count| {
        (0..count)
            .map(|index| all_models(format!("provider-{index}")))
            .collect()
    };
    assert!(bounded_list(providers(MAX_PROVIDERS)).is_some());
    assert!(bounded_list(providers(MAX_PROVIDERS + 1)).is_none());

    let model_list = |count| {
        vec![explicit_models(
            "anthropic".into(),
            (0..count).map(|index| format!("model-{index}")).collect(),
        )]
    };
    assert!(bounded_list(model_list(0)).is_none());
    assert!(bounded_list(model_list(MAX_MODEL_IDS)).is_some());
    assert!(bounded_list(model_list(MAX_MODEL_IDS + 1)).is_none());
}

fn row(provider: &str, id: &str, npm: &str) -> Value {
    json!({"providerID": provider, "id": id, "api": {"npm": npm}})
}

fn package_row(provider: &str, id: &str, package: &str) -> Value {
    json!({"providerID": provider, "id": id, "package": package, "enabled": true})
}

#[tokio::test(start_paused = true)]
async fn serves_catalog_waits_for_filtered_models_and_finishes_early_when_all_are_ready() {
    let compatible = "@ai-sdk/openai-compatible";
    let google = "@ai-sdk/google";
    let enabled = BTreeSet::from([
        "anthropic",
        "openai",
        "google",
        "deepseek",
        "cerebras",
        "fireworks-ai",
        "openrouter",
        "ollama-cloud",
        "opencode",
        "opencode-go",
    ]);
    let mut reads = 0;
    let start = tokio::time::Instant::now();
    let list = wait_for_providers(
        &enabled,
        &KeyProviders::built_in(),
        MODEL_POLL,
        |_| false,
        || {
            reads += 1;
            let mut rows = vec![
                row("anthropic", "claude", "@ai-sdk/anthropic"),
                row("openai", "gpt", "@ai-sdk/openai"),
                row("google", "gemini", google),
                row("deepseek", "deep", compatible),
                row("cerebras", "cbr", compatible),
                row(
                    "fireworks-ai",
                    "accounts/fireworks/routers/glm-fast",
                    compatible,
                ),
                {
                    // The built-in list's plugin signs requests to Fireworks' main address only.
                    let id = "accounts/fireworks/routers/glm-fast-us";
                    let mut us = row("fireworks-ai", id, compatible);
                    us["settings"] = json!({"baseURL": "https://us.api.fireworks.ai/inference/v1"});
                    us
                },
                row("openrouter", "open-router", compatible),
                row("ollama-cloud", "ollama", compatible),
                row("opencode", "paid", compatible),
                row("opencode", "fake-free", "@ai-sdk/openai"),
                package_row(
                    "opencode",
                    "good-free",
                    "@opencode/ai/providers/openai-compatible",
                ),
                package_row(
                    "opencode-go",
                    "claude-style",
                    "@opencode/ai/providers/anthropic",
                ),
                package_row(
                    "opencode-go",
                    "rejected-native-google",
                    "@opencode/ai/providers/google",
                ),
                row("opencode-go", "rejected-google", google),
                row("opencode-go", "rejected-vertex", "@ai-sdk/google-vertex"),
                row("opencode-go", "allowed", compatible),
                row("opencode-go", "good-free", compatible),
                row("amazon-bedrock", "not-enabled", "@ai-sdk/amazon-bedrock"),
            ];
            let mut disabled = row("opencode", "disabled-free", compatible);
            disabled["enabled"] = json!(false);
            rows.push(disabled);
            if reads == 2 {
                rows.push(row("google", "antigravity-a", google));
                let mut variant = row("google", "antigravity-a", google);
                variant["variant"] = json!("high");
                rows.push(variant);
            }
            ready(Ok::<_, &str>(rows))
        },
    )
    .await
    .unwrap();
    assert_eq!(reads, 2);
    assert_eq!(start.elapsed(), MODEL_POLL);
    assert_eq!(
        to_value(list).unwrap(),
        json!([
            {"provider":"anthropic", "models":["claude"]},
            {"provider":"cerebras", "models":["cbr"]},
            {"provider":"deepseek", "models":["deep"]},
            {"provider":"fireworks-ai", "models":["accounts/fireworks/routers/glm-fast"]},
            {"provider":"google", "models":["antigravity-a"]},
            {"provider":"ollama-cloud", "models":["ollama"]},
            {"provider":"openai", "models":["gpt"]},
            {"provider":"opencode-go", "models":["allowed", "claude-style", "good-free"]},
            {"provider":"openrouter", "models":["open-router"]},
        ])
    );
}

#[tokio::test(start_paused = true)]
async fn serves_catalog_does_not_wait_for_an_enabled_provider_it_never_serves() {
    // A server may enable a provider this module never drives, such as `opencode`: the
    // list must not wait out the minute for it on every read.
    let start = tokio::time::Instant::now();
    let enabled = BTreeSet::from(["opencode", "openai"]);
    let list = wait_for_providers(
        &enabled,
        &KeyProviders::built_in(),
        MODEL_POLL,
        |_| false,
        || {
            ready(Ok::<_, &str>(vec![
                row("opencode", "big-pickle", "@ai-sdk/openai-compatible"),
                row("openai", "gpt", "@ai-sdk/openai"),
            ]))
        },
    )
    .await
    .unwrap();
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert_eq!(
        to_value(list).unwrap(),
        json!([{"provider":"openai", "models":["gpt"]}])
    );
}

#[tokio::test(start_paused = true)]
async fn serves_catalog_lists_google_platform_models_under_google_and_waits_for_them() {
    let google = "@ai-sdk/google";
    let enabled = BTreeSet::from(["google", "google-platform", "anthropic", "openai"]);
    let mut reads = 0;
    let list = wait_for_providers(
        &enabled,
        &KeyProviders::built_in(),
        MODEL_POLL,
        |_| false,
        || {
            reads += 1;
            let mut rows = vec![
                row("anthropic", "claude", "@ai-sdk/anthropic"),
                row("openai", "gpt", "@ai-sdk/openai"),
                row("google", "antigravity-a", google),
                // A model on Google's own provider that antigravity-auth doesn't serve stays
                // unlisted, as before.
                row("google", "gemini-unserved", google),
            ];
            // claustrum-auth registers its provider after the others; the list waits for it.
            if reads == 2 {
                rows.push(row("google-platform", "gemini-api", google));
                rows.push(row("google-platform", "gemini-api-lite", google));
            }
            ready(Ok::<_, &str>(rows))
        },
    )
    .await
    .unwrap();
    assert_eq!(reads, 2);
    assert_eq!(
        to_value(list).unwrap(),
        json!([
            {"provider":"anthropic", "models":["claude"]},
            {"provider":"google", "models":["antigravity-a", "gemini-api", "gemini-api-lite"]},
            {"provider":"openai", "models":["gpt"]},
        ])
    );
}

#[tokio::test(start_paused = true)]
async fn paid_platform_serves_catalog_keeps_exact_ids_separate_from_subscriptions() {
    let paid = ["anthropic-platform", "openai-platform"];
    let subscriptions = ["anthropic", "openai"];
    for (has_paid, has_subscriptions) in
        [(true, false), (true, true), (false, false), (false, true)]
    {
        let enabled: BTreeSet<_> = paid
            .into_iter()
            .filter(|_| has_paid)
            .chain(subscriptions.into_iter().filter(|_| has_subscriptions))
            .collect();
        let mut rows: Vec<_> = paid
            .into_iter()
            .chain(subscriptions)
            .map(|provider| package_row(provider, "shared", "fixture"))
            .collect();
        rows[0]["modelID"] = json!("upstream-name-not-a-catalog-id");
        rows.push(package_row("openai-platform", "paid-only", "fixture"));
        let mut disabled = package_row("openai-platform", "disabled", "fixture");
        disabled["enabled"] = json!(false);
        rows.push(disabled);
        rows.push(package_row("anthropic-platform", "", "fixture"));
        let list = wait_for_providers(
            &enabled,
            &KeyProviders::built_in(),
            MODEL_POLL,
            |_| false,
            || ready(Ok::<_, &str>(rows.clone())),
        )
        .await
        .unwrap();
        let expected: Vec<_> = enabled
            .iter()
            .map(|provider| {
                let ids = if *provider == "openai-platform" {
                    vec!["paid-only", "shared"]
                } else {
                    vec!["shared"]
                };
                json!({"provider": provider, "models": ids})
            })
            .collect();
        assert_eq!(to_value(list).unwrap(), json!(expected));
    }
}

#[tokio::test(start_paused = true)]
async fn paid_platform_serves_catalog_does_not_replace_an_overflow_with_all_models() {
    let enabled = BTreeSet::from(["openai-platform"]);
    for count in [MAX_MODEL_IDS, MAX_MODEL_IDS + 1] {
        let list = wait_for_providers(
            &enabled,
            &KeyProviders::built_in(),
            MODEL_POLL,
            |_| false,
            || {
                ready(Ok::<_, &str>(
                    (0..count)
                        .map(|i| package_row("openai-platform", &format!("model-{i}"), "fixture"))
                        .collect(),
                ))
            },
        )
        .await;
        if count == MAX_MODEL_IDS {
            let list = to_value(list.unwrap()).unwrap();
            assert_eq!(list[0]["models"].as_array().unwrap().len(), MAX_MODEL_IDS);
        } else {
            assert_eq!(
                list.unwrap_err(),
                "OpenCode 2's model catalog exceeds the serves limit"
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn paid_platform_serves_catalog_does_not_infer_an_enabled_provider_without_models() {
    let enabled = BTreeSet::from(["openai", "openai-platform", "anthropic-platform"]);
    let start = tokio::time::Instant::now();
    let list = wait_for_providers(
        &enabled,
        &KeyProviders::built_in(),
        MODEL_POLL,
        |_| false,
        || {
            ready(Ok::<_, &str>(vec![package_row(
                "openai", "shared", "fixture",
            )]))
        },
    )
    .await
    .unwrap();
    assert_eq!(start.elapsed(), Duration::from_secs(60));
    assert_eq!(
        to_value(list).unwrap(),
        json!([{"provider":"openai", "models":["shared"]}])
    );
}

#[tokio::test]
async fn paid_platform_opencode2_dispatch_advertises_synthetic_catalog_rows() {
    let enabled = BTreeSet::from(["openai-platform", "anthropic-platform", "openai"]);
    let list = wait_for_providers(
        &enabled,
        &KeyProviders::built_in(),
        MODEL_POLL,
        |_| false,
        || {
            ready(Ok::<_, &str>(vec![
                package_row("openai-platform", "shared-fixture", "fixture"),
                package_row("openai-platform", "openai-fixture", "fixture"),
                package_row("anthropic-platform", "shared-fixture", "fixture"),
                package_row("anthropic-platform", "anthropic-fixture", "fixture"),
                package_row("openai", "shared-fixture", "fixture"),
            ]))
        },
    )
    .await
    .unwrap();
    let fixture = crate::runner::stand_in::fixture();
    fixture.runner.serves.replace("opencode2", Some(list));
    let mut unbound = crate::runner::stand_in::owner();
    unbound.identity.harness.clear();
    unbound.identity.session.clear();
    let raw = fixture
        .runner
        .dispatch(
            &unbound,
            br#"{"method":"role.describe","params":{"serves":true}}"#,
        )
        .await
        .unwrap();
    let reply: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(
        reply["serves"]["harnesses"]["opencode2"],
        json!([
            {"provider":"anthropic-platform", "models":["anthropic-fixture", "shared-fixture"]},
            {"provider":"openai", "models":["shared-fixture"]},
            {"provider":"openai-platform", "models":["openai-fixture", "shared-fixture"]},
        ])
    );
    if std::env::var_os("THALAMUS_RECORD_PLATFORM_SERVES").is_some() {
        println!("PLATFORM_SERVES_OPENCODE2 {raw}");
    }
}

#[tokio::test(start_paused = true)]
async fn serves_catalog_omits_an_enabled_provider_with_no_usable_models_after_one_minute() {
    let start = tokio::time::Instant::now();
    let enabled = BTreeSet::from(["google", "openai"]);
    let list = wait_for_providers(
        &enabled,
        &KeyProviders::built_in(),
        MODEL_POLL,
        |_| false,
        || {
            ready(Ok::<_, &str>(vec![
                row("google", "gemini", "@ai-sdk/google"),
                row("openai", "gpt", "@ai-sdk/openai"),
                row("openrouter", "not-enabled", "@ai-sdk/openai-compatible"),
            ]))
        },
    )
    .await
    .unwrap();
    assert_eq!(start.elapsed(), Duration::from_secs(60));
    assert_eq!(
        to_value(list).unwrap(),
        json!([{"provider":"openai", "models":["gpt"]}])
    );
}

#[tokio::test(start_paused = true)]
async fn serves_catalog_is_absent_when_unreadable_but_an_empty_read_is_known() {
    let state = State::new(|harness| harness == crate::runner::host::OPENCODE2);
    let enabled = BTreeSet::new();
    let result = wait_for_providers(
        &enabled,
        &KeyProviders::built_in(),
        MODEL_POLL,
        |_| false,
        || ready(Err("unavailable")),
    )
    .await;
    assert_eq!(result.unwrap_err(), "unavailable");
    assert_eq!(
        state
            .0
            .lock()
            .unwrap()
            .harnesses
            .as_ref()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["antigravity", "claude-code", "pi"]
    );
    let result = wait_for_providers(
        &enabled,
        &KeyProviders::built_in(),
        MODEL_POLL,
        |_| false,
        || ready(Ok::<_, &str>(vec![])),
    )
    .await
    .unwrap();
    state.replace(crate::runner::host::OPENCODE2, Some(result));
    let mut describe = json!({});
    state.describe(&json!({"serves": true}), &mut describe);
    assert_eq!(
        describe["serves"]["harnesses"],
        json!({"antigravity":[], "claude-code":[], "opencode2":[], "pi":[]})
    );
    // OpenCode 2 runs and nothing on it can be used. The others have no host here.
    assert_eq!(
        describe["serves"]["absent"],
        json!({"antigravity":"switched_off", "claude-code":"switched_off", "pi":"switched_off"})
    );
}

/// The app says of a harness that isn't installed something else than of one whose logins are
/// missing, and both have an empty list.
#[test]
fn serves_names_why_a_harness_has_no_list_and_every_reason_is_news() {
    let state = State::new(|_| true);
    let serves = || {
        let mut describe = json!({});
        state.describe(&json!({"serves": true}), &mut describe);
        describe["serves"].take()
    };
    assert_eq!(serves()["harnesses"], json!({}));
    assert_eq!(serves()["absent"], json!({}), "sent although it is empty");
    let mut seen = BTreeSet::new();
    for (why, list, reason) in [
        (NoList::Empty, json!([]), json!(null)),
        (
            (&NoProgram::NotInstalled).into(),
            json!([]),
            json!("not_installed"),
        ),
        (
            (&NoProgram::Broken("x".into())).into(),
            json!([]),
            json!("broken"),
        ),
        (
            NoList::Absent(Absent::SwitchedOff),
            json!([]),
            json!("switched_off"),
        ),
        (
            (&NoProgram::NoAnswer("x".into())).into(),
            json!(null),
            json!(null),
        ),
    ] {
        state.withdraw("pi", why);
        let now = serves();
        assert_eq!(now["harnesses"]["pi"], list, "{why:?}");
        assert_eq!(now["absent"]["pi"], reason, "{why:?}");
        assert!(seen.insert(now["generation"].to_string()), "{why:?}");
    }
    state.withdraw("pi", NoList::Absent(Absent::NotInstalled));
    state.replace("pi", Some(vec![all_models("anthropic")]));
    assert_eq!(serves()["absent"], json!({}), "a program is there now");
}

#[tokio::test]
async fn serves_describe_is_opt_in_and_identical_on_all_harness_bindings() {
    use crate::runner::{host, stand_in, Runner};
    use subc_protocol::BindIdentity;

    let f = stand_in::fixture();
    let runner = Runner::with_hosts(
        f.store.clone(),
        crate::high_water::test_handle(&f.store),
        f.ledger.clone(),
        ["opencode2", "claude-code", "pi"]
            .into_iter()
            .map(|harness| (harness.into(), f.host.clone() as Arc<dyn host::Host>))
            .collect(),
        None,
    )
    .unwrap();
    let mut binding = stand_in::owner();
    let initial: Value = serde_json::from_str(
        &runner
            .dispatch(
                &binding,
                br#"{"method":"role.describe","params":{"serves":true}}"#,
            )
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(initial["serves"]["harnesses"], json!({"antigravity":[]}));
    runner
        .serves
        .replace("claude-code", claude_code_list(vec![]));
    runner.serves.replace(
        "opencode2",
        Some(vec![explicit_models(
            "openai".into(),
            BTreeSet::from(["model".into()]),
        )]),
    );
    let mut previous = None;
    for harness in ["opencode2", "claude-code", "pi"] {
        binding.identity = BindIdentity::new(harness, "s1");
        let request = async |params| -> Value {
            let body = json!({"method":"role.describe", "params": params}).to_string();
            serde_json::from_str(&runner.dispatch(&binding, body.as_bytes()).await.unwrap())
                .unwrap()
        };
        let without = request(json!({})).await;
        assert!(without["capabilities"]
            .as_array()
            .unwrap()
            .contains(&json!("serves")));
        assert!(without.get("serves").is_none());
        for params in [json!({"serves": false}), json!({"serves": "true"})] {
            assert_eq!(request(params).await, without);
        }
        let mut with = request(json!({"serves": true})).await;
        let serves = with.as_object_mut().unwrap().remove("serves").unwrap();
        assert_eq!(without, with);
        if let Some(previous) = previous.as_ref() {
            assert_eq!(previous, &serves);
        }
        previous = Some(serves);
    }
    let snapshot = previous.unwrap();
    let declared = ["opencode2", "claude-code", "pi", "antigravity"].map(str::to_owned);
    let typed: Serves = serde_json::from_value(snapshot.clone()).unwrap();
    check_serves(&typed, Some(&declared)).unwrap();
    assert_eq!(
        snapshot["harnesses"],
        json!({
            "antigravity":[],
            "claude-code":[{"provider":"anthropic","models":"all"}],
            "opencode2":[{"provider":"openai","models":["model"]}],
        })
    );
}

#[tokio::test(start_paused = true)]
async fn serves_vault_refreshes_every_five_minutes_and_keeps_the_last_good_list() {
    use cortexkit_claustrum_client::{
        decode_list_scoped_reply, CredentialResolverError, CredentialResolverFuture,
        ResolvedCredential, ScopedCredentialListing,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct Vault {
        reads: AtomicUsize,
        answer: Mutex<Value>,
    }
    impl CredentialResolver for Vault {
        fn resolve<'a>(
            &'a self,
            _: &'a str,
            _: Option<u64>,
            _: bool,
        ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>>
        {
            panic!("advertising account providers must not resolve tokens")
        }

        fn get_scoped<'a>(
            &'a self,
            _: &'a str,
        ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>>
        {
            panic!("advertising account providers must not read tokens")
        }

        fn list_scoped(
            &self,
        ) -> CredentialResolverFuture<'_, Result<ScopedCredentialListing, CredentialResolverError>>
        {
            self.reads.fetch_add(1, Ordering::Relaxed);
            let answer = decode_list_scoped_reply(self.answer.lock().unwrap().clone());
            Box::pin(async { answer })
        }
    }

    let state = Arc::new(State::new(|harness| harness == "claude-code"));
    let vault = Arc::new(Vault::default());
    let (version, installed) = watch::channel(Vec::<String>::new());
    let _task = state.watch_vault(
        vault.clone(),
        watch::channel(()).1,
        move || ready(Ok(installed.borrow().clone())),
        |_| {},
    );
    tokio::task::yield_now().await;
    let snapshot = || to_value(&*state.0.lock().unwrap()).unwrap();
    let initial = snapshot();
    assert_eq!(
        initial["harnesses"],
        json!({"antigravity":[], "opencode2":[], "pi":[]})
    );
    assert_eq!(vault.reads.load(Ordering::Relaxed), 1);

    let mut good: Value = serde_json::from_str(include_str!(
        "../../../../thalamus-harness-module/test-vectors/claustrum-gateway-keys-v1/gateway-list-scoped-v1.json"
    ))
    .unwrap();
    let rows = good["result"]["credentials"].as_array_mut().unwrap();
    rows[0]["provider_ids"] = json!([
        "anthropic-gw-acme",
        "another-alias",
        "",
        "anthropic-gw-acme"
    ]);
    rows.push(rows[0].clone());
    for (field, value) in [
        ("auth_method", json!("apikey")),
        ("categories", json!(["provider"])),
        ("serves", json!(["openai"])),
        ("state", json!("disabled")),
        ("operations", json!(["list"])),
    ] {
        let mut row = rows[0].clone();
        row[field] = value;
        row["provider_ids"] = json!([format!("ignored-{field}")]);
        rows.push(row);
    }
    *vault.answer.lock().unwrap() = good;
    tokio::time::advance(Duration::from_secs(299)).await;
    assert_eq!(snapshot(), initial);
    assert_eq!(vault.reads.load(Ordering::Relaxed), 1);
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    let successful = snapshot();
    assert_eq!(vault.reads.load(Ordering::Relaxed), 2);
    assert_eq!(
        successful["harnesses"]["claude-code"],
        json!([
            {"provider":"another-alias", "models":"all"},
            {"provider":"anthropic", "models":"all"},
            {"provider":"anthropic-gw-acme", "models":"all"},
        ])
    );

    let excluded = vec!["claude-opus-5-6".to_owned(), "claude-sonnet-5-6".to_owned()];
    version.send_replace(excluded.clone());
    tokio::time::advance(Duration::from_secs(300)).await;
    tokio::task::yield_now().await;
    assert_eq!(vault.reads.load(Ordering::Relaxed), 3);
    let older = snapshot();
    assert_ne!(older["generation"], successful["generation"]);
    let mut expected = successful["harnesses"]["claude-code"].clone();
    for row in expected.as_array_mut().unwrap() {
        row["except"] = json!(excluded);
    }
    assert_eq!(older["harnesses"]["claude-code"], expected);

    version.send_replace(Vec::new());
    tokio::time::advance(Duration::from_secs(300)).await;
    tokio::task::yield_now().await;
    assert_eq!(vault.reads.load(Ordering::Relaxed), 4);
    assert_eq!(snapshot(), successful);

    *vault.answer.lock().unwrap() = Value::Null;
    tokio::time::advance(Duration::from_secs(300)).await;
    tokio::task::yield_now().await;
    assert_eq!(vault.reads.load(Ordering::Relaxed), 5);
    assert_eq!(snapshot(), successful);
}

/// Without a program nothing is served, but the sign-ins are still asked for, since then it
/// matters whether one waits for the program. A listing that failed isn't an answer.
#[tokio::test(start_paused = true)]
async fn without_a_program_the_listing_is_reported_and_nothing_is_served() {
    use cortexkit_claustrum_client::{
        CredentialResolverError, CredentialResolverFuture, ListedCredential, ResolvedCredential,
        ScopedCredentialListing,
    };

    struct Vault(Mutex<Option<ScopedCredentialListing>>);
    impl CredentialResolver for Vault {
        fn resolve<'a>(
            &'a self,
            _: &'a str,
            _: Option<u64>,
            _: bool,
        ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>>
        {
            panic!("listing sign-ins must not resolve tokens")
        }

        fn get_scoped<'a>(
            &'a self,
            _: &'a str,
        ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>>
        {
            panic!("listing sign-ins must not read tokens")
        }

        fn list_scoped(
            &self,
        ) -> CredentialResolverFuture<'_, Result<ScopedCredentialListing, CredentialResolverError>>
        {
            let answer = self.0.lock().unwrap().clone();
            Box::pin(async move {
                match answer {
                    Some(listing) => Ok(listing),
                    None => {
                        cortexkit_claustrum_client::UnavailableCredentialResolver
                            .list_scoped()
                            .await
                    }
                }
            })
        }
    }

    let state = Arc::new(State::new(|harness| harness == "claude-code"));
    let vault = Arc::new(Vault(Mutex::new(None)));
    let reports = Arc::new(Mutex::new(Vec::new()));
    let (installed, program) = watch::channel(false);
    let _task = state.watch_vault(
        vault.clone(),
        program.clone(),
        move || {
            let installed = *program.borrow();
            let missing = NoList::Absent(Absent::NotInstalled);
            ready(installed.then(Vec::new).ok_or(missing))
        },
        {
            let reports = reports.clone();
            move |rows: &[ListedCredential]| {
                let ids: Vec<_> = rows.iter().map(|row| row.id.clone()).collect();
                reports.lock().unwrap().push(ids);
            }
        },
    );
    let served =
        || to_value(&*state.0.lock().unwrap()).unwrap()["harnesses"]["claude-code"].clone();
    tokio::task::yield_now().await;
    assert_eq!(served(), json!([]));
    assert!(reports.lock().unwrap().is_empty(), "a refused listing");

    let one = ListedCredential {
        id: "one".into(),
        ..ListedCredential::default()
    };
    *vault.0.lock().unwrap() = Some(ScopedCredentialListing {
        credentials: vec![one.clone()],
        ..ScopedCredentialListing::default()
    });
    tokio::time::advance(Duration::from_secs(300)).await;
    tokio::task::yield_now().await;
    assert_eq!(*reports.lock().unwrap(), [["one"]]);
    assert_eq!(served(), json!([]), "the listing changes nothing served");

    installed.send_replace(true);
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;
    assert_eq!(*reports.lock().unwrap(), [["one"], ["one"]]);
    assert_eq!(served(), json!([{"provider":"anthropic","models":"all"}]));

    // A company gateway is served under its own name. Its models are Anthropic's.
    let gateway = |id: &str, serves: &str| ListedCredential {
        id: id.into(),
        provider_ids: vec![id.into()],
        auth_method: Some(crate::routing::GATEWAY_METHOD.into()),
        categories: vec!["llm-gateway".into()],
        state: "active".into(),
        operations: vec!["read".into()],
        serves: vec![serves.into()],
        ..ListedCredential::default()
    };
    *vault.0.lock().unwrap() = Some(ScopedCredentialListing {
        credentials: vec![
            one,
            gateway("acme-gateway", "anthropic"),
            gateway("acme-other", "openai"),
        ],
        ..ScopedCredentialListing::default()
    });
    tokio::time::advance(Duration::from_secs(300)).await;
    tokio::task::yield_now().await;
    assert_eq!(
        served(),
        json!([{"provider":"acme-gateway","models":"all"}, {"provider":"anthropic","models":"all"}])
    );
    for (provider, serves) in [
        ("acme-gateway", "anthropic"),
        ("acme-other", "acme-other"),
        ("anthropic", "anthropic"),
    ] {
        assert_eq!(state.1.served(provider), serves);
    }
}

/// Routing keeps an earlier list for a harness that is left out, so one without a program has
/// to be listed as serving nothing.
#[tokio::test(start_paused = true)]
async fn serves_catalog_is_empty_while_the_program_is_missing() {
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    let state = Arc::new(State::new(|harness| harness == "opencode2"));
    let (tx, rx) = watch::channel(None::<Arc<()>>);
    let absent = Arc::new(AtomicBool::new(false));
    let _task = {
        let absent = absent.clone();
        state.watch_catalog_with(
            rx,
            move || match absent.load(SeqCst) {
                true => NoList::Absent(Absent::NotInstalled),
                false => NoList::NotReady,
            },
            |_| async { Ok(vec![all_models("openai")]) },
        )
    };
    let listed = || to_value(&*state.0.lock().unwrap()).unwrap()["harnesses"]["opencode2"].clone();
    tokio::task::yield_now().await;
    assert_eq!(listed(), json!(null));
    absent.store(true, SeqCst);
    tx.send_modify(|_| {});
    tokio::task::yield_now().await;
    assert_eq!(listed(), json!([]));
    absent.store(false, SeqCst);
    tx.send_replace(Some(Arc::new(())));
    tokio::task::yield_now().await;
    assert_eq!(listed(), json!([{"provider": "openai", "models": "all"}]));
}

#[tokio::test(start_paused = true)]
async fn serves_catalog_refreshes_after_attach_after_fifteen_minutes_and_on_replacement() {
    let state = Arc::new(State::new(|harness| harness == "opencode2"));
    let (tx, rx) = watch::channel(None);
    let reads = Arc::new(Mutex::new(Vec::new()));
    let _task = state.watch_catalog_with(rx, || NoList::NotReady, {
        let reads = reads.clone();
        move |server: Arc<&'static str>| {
            let mut reads = reads.lock().unwrap();
            reads.push(*server);
            let read = reads.len();
            async move {
                if *server == "replacement" {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                Ok(vec![explicit_models(
                    "openai".into(),
                    BTreeSet::from([format!("{server}-{read}")]),
                )])
            }
        }
    });
    let snapshot = || to_value(&*state.0.lock().unwrap()).unwrap();
    tokio::task::yield_now().await;
    assert!(snapshot()["harnesses"].get("opencode2").is_none());
    assert!(reads.lock().unwrap().is_empty());

    tx.send_replace(Some(Arc::new("first")));
    tokio::task::yield_now().await;
    let first = snapshot();
    assert_eq!(
        first["harnesses"]["opencode2"][0]["models"],
        json!(["first-1"])
    );
    tokio::time::advance(Duration::from_secs(299)).await;
    assert_eq!(snapshot(), first);
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert_eq!(
        snapshot()["harnesses"]["opencode2"][0]["models"],
        json!(["first-2"])
    );

    tx.send_replace(Some(Arc::new("replacement")));
    tokio::task::yield_now().await;
    assert!(snapshot()["harnesses"].get("opencode2").is_none());
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert_eq!(
        snapshot()["harnesses"]["opencode2"][0]["models"],
        json!(["replacement-3"])
    );
    assert_eq!(*reads.lock().unwrap(), ["first", "first", "replacement"]);
}

#[tokio::test(start_paused = true)]
async fn serves_catalog_failed_refresh_keeps_the_last_good_list_and_generation() {
    let state = Arc::new(State::new(|harness| harness == "opencode2"));
    let (_attachment, receiver) = watch::channel(Some(Arc::new(())));
    let reads = Arc::new(Mutex::new(0));
    let _task = state.watch_catalog_with(receiver, || NoList::NotReady, {
        let reads = reads.clone();
        move |_| {
            let mut reads = reads.lock().unwrap();
            *reads += 1;
            ready(if *reads == 1 {
                Ok(vec![explicit_models(
                    "openai".into(),
                    BTreeSet::from(["probe".into()]),
                )])
            } else {
                Err("server is busy".into())
            })
        }
    });
    let snapshot = || to_value(&*state.0.lock().unwrap()).unwrap();
    tokio::task::yield_now().await;
    let good = snapshot();
    assert_eq!(
        good["harnesses"]["opencode2"][0]["models"],
        json!(["probe"])
    );

    tokio::time::advance(Duration::from_secs(5 * 60)).await;
    tokio::task::yield_now().await;
    assert_eq!(*reads.lock().unwrap(), 2);
    assert_eq!(snapshot(), good);
}

#[tokio::test(start_paused = true)]
async fn serves_catalog_failed_first_read_retries_after_thirty_seconds() {
    let state = Arc::new(State::new(|harness| harness == "opencode2"));
    let (_attachment, receiver) = watch::channel(Some(Arc::new(())));
    let reads = Arc::new(Mutex::new(Vec::new()));
    let start = tokio::time::Instant::now();
    let _task = state.watch_catalog_with(receiver, || NoList::NotReady, {
        let reads = reads.clone();
        move |_| {
            let mut reads = reads.lock().unwrap();
            reads.push(start.elapsed().as_secs());
            ready(if reads.len() == 1 {
                Err("catalog not ready".into())
            } else {
                Ok(vec![explicit_models(
                    "openai".into(),
                    BTreeSet::from(["probe".into()]),
                )])
            })
        }
    });
    let snapshot = || to_value(&*state.0.lock().unwrap()).unwrap();
    tokio::task::yield_now().await;
    assert!(snapshot()["harnesses"].get("opencode2").is_none());

    tokio::time::advance(Duration::from_secs(29)).await;
    tokio::task::yield_now().await;
    assert_eq!(*reads.lock().unwrap(), [0]);
    assert!(snapshot()["harnesses"].get("opencode2").is_none());
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert_eq!(*reads.lock().unwrap(), [0, 30]);
    assert_eq!(
        snapshot()["harnesses"]["opencode2"][0]["models"],
        json!(["probe"])
    );

    tokio::time::advance(Duration::from_secs(299)).await;
    tokio::task::yield_now().await;
    assert_eq!(*reads.lock().unwrap(), [0, 30]);
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert_eq!(*reads.lock().unwrap(), [0, 30, 330]);
}

/// Every provider is waited for until it is known to have no login, also one that is asked
/// about late: a list without a provider that has one would end that provider's chats.
#[tokio::test(start_paused = true)]
async fn serves_does_not_wait_for_a_provider_known_to_have_no_login() {
    let enabled = BTreeSet::from(["cerebras", "openai", "opencode-go"]);
    let started = tokio::time::Instant::now();
    let after = |seconds| started.elapsed() >= Duration::from_secs(seconds);
    let free = row("opencode-go", "one-free", "@ai-sdk/openai-compatible");
    let openai = row("openai", "gpt", "@ai-sdk/openai");
    let list = wait_for_providers(
        &enabled,
        &KeyProviders::built_in(),
        MODEL_POLL,
        |provider| provider == "cerebras" && after(3),
        || {
            let mut rows = vec![free.clone()];
            rows.extend(after(5).then(|| openai.clone()));
            ready(Ok::<_, &str>(rows))
        },
    )
    .await
    .unwrap();
    let listed: Vec<_> = list
        .iter()
        .map(|entry| to_value(entry).unwrap()["provider"].clone())
        .collect();
    assert_eq!(listed, ["openai", "opencode-go"]);
    assert!(!after(6), "{:?}", started.elapsed());
}
