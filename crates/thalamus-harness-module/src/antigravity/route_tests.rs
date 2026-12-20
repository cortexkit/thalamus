use super::{agent_model, resolve_native_route_id, served, RouteError};

#[test]
fn helium_is_served_only_from_release_1_6_1() {
    for (version, listed) in [
        ("1.5.29", false),
        ("1.5.32", false),
        ("1.6.1", true),
        ("1.10.0", true),
    ] {
        assert_eq!(
            served(version)["google"].contains("antigravity-gemini-helium"),
            listed,
            "{version}"
        );
    }
}

#[test]
fn served_lists_every_routed_model_under_its_provider() {
    let served = served(crate::antigravity::PINNED_VERSION);
    assert_eq!(served.keys().collect::<Vec<_>>(), ["google"]);
    assert_eq!(
        served["google"]
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        [
            "antigravity-claude-opus-5-5",
            "antigravity-claude-sonnet-5-5",
            "antigravity-gemini-4-carbon",
            "antigravity-gemini-4-hydrogen",
            "antigravity-gemini-4-neon",
            "antigravity-gemini-helium",
        ]
    );
}

#[test]
fn route_ids_match_reference_table() {
    // antigravity-auth model-registry.test.ts: "keeps native IDs intact",
    // "pins supported metadata to the server map rather than CLI picker omissions",
    // "groups current families with sourced limits and all supported efforts",
    // and "keeps every public selector and effort on a server-listed route".
    // A Model Catalog row and effort replace the upstream suffixed selector.
    let rows = [
        (
            "google/antigravity-claude-opus-5-5",
            "claude-opus-5-5-low",
            [
                "claude-opus-5-5-low",
                "claude-opus-5-5-medium",
                "claude-opus-5-5-high",
            ],
            None,
        ),
        (
            "google/antigravity-claude-sonnet-5-5",
            "claude-sonnet-5-5-low",
            [
                "claude-sonnet-5-5-low",
                "claude-sonnet-5-5-medium",
                "claude-sonnet-5-5-high",
            ],
            None,
        ),
        (
            "google/antigravity-gemini-4-carbon",
            "gemini-4-carbon-medium",
            [
                "gemini-4-carbon-low",
                "gemini-4-carbon-medium",
                "gemini-4-carbon-high",
            ],
            None,
        ),
        (
            "google/antigravity-gemini-4-hydrogen",
            "gemini-4-hydrogen-high",
            [
                "gemini-4-hydrogen-low",
                "gemini-4-hydrogen-medium",
                "gemini-4-hydrogen-high",
            ],
            Some("gemini-4-hydrogen-xhigh"),
        ),
        // "defaults Neon to high and keeps all Neon routes on the Gemini quota pool":
        // an omitted effort gives high, and explicit low selects gemini-4-neon-low.
        (
            "google/antigravity-gemini-4-neon",
            "gemini-4-neon-high",
            [
                "gemini-4-neon-low",
                "gemini-4-neon-medium",
                "gemini-4-neon-high",
            ],
            Some("gemini-4-neon-xhigh"),
        ),
        // Helium: the Model Catalog's Antigravity row defaults to high and lists low to
        // xhigh, the same wire names Google's Antigravity docs give.
        (
            "google/antigravity-gemini-helium",
            "gemini-helium-high",
            [
                "gemini-helium-low",
                "gemini-helium-medium",
                "gemini-helium-high",
            ],
            Some("gemini-helium-xhigh"),
        ),
    ];
    for (model, default, routes, xhigh) in rows {
        assert_eq!(resolve_native_route_id(model, None), Ok(default), "{model}");
        for (effort, expected) in ["low", "medium", "high"].into_iter().zip(routes) {
            assert_eq!(
                resolve_native_route_id(model, Some(effort)),
                Ok(expected),
                "{model} {effort}"
            );
        }
        assert_eq!(
            resolve_native_route_id(model, Some("xhigh")),
            xhigh.ok_or_else(|| RouteError::UnknownModelEffort {
                model_id: model.into(),
                effort: Some("xhigh".into()),
            }),
            "{model} xhigh"
        );
    }
}

#[test]
fn retired_antigravity_routes_are_refused() {
    let assert_retired = |model: &str, effort| {
        assert_eq!(
            resolve_native_route_id(model, effort),
            Err(RouteError::RetiredModel(model.into())),
            "{model} {effort:?}"
        );
    };

    // antigravity-auth model-registry.test.ts:
    // "retires Gemini 3.5 Flash selectors and routes but not the helper models",
    // "refuses every withdrawn Gemini selector and native route absent from the current map",
    // "retires the December removals without publishing their historical wire routes",
    // and "does not expose restricted Gemini 3.8 Flash Cyber".
    for (family, suffixes) in [
        ("gemini-3.1-pro", &["", "-low", "-high"][..]),
        (
            "gemini-3.5-flash",
            &["", "-low", "-medium", "-high", "-extra-low"],
        ),
        (
            "gemini-3.6-flash",
            &["", "-low", "-medium", "-high", "-tiered"],
        ),
        (
            "gemini-3.7-flash",
            &["", "-low", "-medium", "-high", "-tiered"],
        ),
        (
            "gemini-3.8-flash",
            &[
                "", "-low", "-medium", "-high", "-tiered", "-cyber", "preview",
            ],
        ),
        ("gemini-4-argon", &["", "-low", "-medium", "-high"]),
        ("gpt-oss-120b", &["", "-medium"]),
        ("gemini-3-flash-agent", &[""]),
        ("gemini-pro-agent", &[""]),
    ] {
        for prefix in ["", "antigravity-", "google/antigravity-"] {
            for suffix in suffixes {
                assert_retired(&format!("{prefix}{family}{suffix}"), None);
                assert_retired(
                    &format!("{prefix}{family}{suffix}-preview-customtools"),
                    None,
                );
            }
        }
    }

    // model-registry.test.ts: "refuses absent historical Claude routes without treating
    // offered Gemini routes as retired" and "keeps historical parsing aliases without
    // remapping retired Claude to a new family".
    for family in ["opus", "sonnet"] {
        for thinking in ["", "-thinking"] {
            for effort in ["", "-minimal", "-low", "-medium", "-high"] {
                for prefix in ["", "antigravity-", "gemini-", "google/antigravity-"] {
                    assert_retired(
                        &format!("{prefix}claude-{family}-4-6{thinking}{effort}"),
                        None,
                    );
                }
            }
        }
    }

    // model-registry.test.ts: "applies Antigravity admission to historical preview aliases".
    for alias in [
        "gemini-3.1-pro-preview",
        "gemini-3.1-pro-preview-customtools",
        "gemini-3.5-flash-preview",
    ] {
        assert_retired(alias, None);
    }

    // antigravity-auth transform/model-resolver.test.ts: "antigravity-gemini-3.5-flash uses
    // the captured agy medium model", "antigravity-gemini-3.5-flash-high retains the
    // historical high-tier route", and "antigravity-gemini-3.5-flash-medium retains the
    // historical medium-tier route". These route strings remain useful for parsing old
    // transcripts upstream, but neither those selectors nor the wire IDs can start new runs.
    for (effort, old_route) in [
        (None, "gemini-3.5-flash-low"),
        (Some("medium"), "gemini-3.5-flash-low"),
        (Some("high"), "gemini-3-flash-agent"),
    ] {
        assert_retired("google/antigravity-gemini-3.5-flash", effort);
        assert_retired(old_route, None);
    }

    // transform/model-resolver.test.ts: "maps %s to the captured AGY route" (Gemini 3.6,
    // 3.7 and 3.8 Flash), "antigravity-gemini-3.1-pro gets default -low model",
    // "maps the short GPT-OSS alias to the medium route", and "variant config overrides
    // tier suffix" (Claude Opus 4.6). An explicit effort cannot revive a withdrawn row.
    for model in [
        "google/antigravity-gemini-3.1-pro",
        "google/antigravity-gemini-3.6-flash",
        "google/antigravity-gemini-3.7-flash",
        "google/antigravity-gemini-3.8-flash",
        "google/antigravity-gpt-oss-120b",
        "google/antigravity-claude-opus-4-6-thinking",
    ] {
        for effort in ["low", "medium", "high"] {
            assert_retired(model, Some(effort));
        }
    }
}

#[test]
fn uncatalogued_antigravity_pairs_are_refused() {
    for (model, effort) in [
        ("google/antigravity-gemini-4-neon", Some("minimal")),
        ("google/antigravity-gemini-4-neon", Some("")),
        ("google/antigravity-gemini-4-neon", Some("HIGH")),
        ("google/antigravity-unknown", None),
        ("google/antigravity-gemini-3.5-flash-lite", None),
        ("google/antigravity-gemini-3-flash", None),
        ("google/antigravity-gemini-pro-orchestrator-neon", None),
        ("gemini-4-neon-high", None),
        ("antigravity-gemini-4-neon", None),
        ("google/antigravity-gemini-4-neon-xhigh", Some("low")),
    ] {
        assert_eq!(
            resolve_native_route_id(model, effort),
            Err(RouteError::UnknownModelEffort {
                model_id: model.into(),
                effort: effort.map(str::to_owned),
            }),
            "{model} {effort:?}"
        );
    }
}

#[test]
fn the_agent_addresses_a_routes_family() {
    for (route, family) in [
        ("gemini-4-neon-high", "gemini-4-neon"),
        ("gemini-4-neon-xhigh", "gemini-4-neon"),
        ("gemini-4-hydrogen-low", "gemini-4-hydrogen"),
        ("gemini-4-carbon-medium", "gemini-4-carbon"),
        ("claude-opus-5-5-low", "claude-opus-5-5"),
    ] {
        assert_eq!(agent_model(route), family, "{route}");
    }
    // A route outside the table keeps its name.
    assert_eq!(agent_model("test-route-high"), "test-route-high");
}
