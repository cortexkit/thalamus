use cortexkit_role_llm_runner::serializer_profile::top_level_part_count;
use serde_json::{json, Value};

#[test]
fn pi_fixtures_match_contract_part_counts() {
    const EXPECTED: &[(&str, &str, usize)] = &[
        ("entry-003", "system", 1),
        ("entry-004", "user", 1),
        ("entry-005", "assistant", 1),
        ("entry-007", "user", 2),
        ("entry-008", "assistant", 3),
        ("entry-009", "toolResult", 2),
        ("entry-010", "assistant", 1),
        ("entry-014", "user", 1),
        ("entry-015", "assistant", 1),
        ("entry-016", "user", 1),
        ("entry-017", "assistant", 1),
        ("entry-018", "user", 1),
        ("entry-019", "assistant", 1),
        ("entry-022", "user", 1),
        ("entry-023", "assistant", 1),
    ];
    const REFUSAL: &str = "pi wrapped message content must be a string, array or text_ref";
    let provenance: Value = serde_json::from_str(include_str!("provenance.json")).unwrap();
    for (version, fixture, extension_copy) in [
        (
            "1.3.0",
            include_str!("pi-1.3.0.jsonl"),
            include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../pi-extension/thalamus/test/fixtures/head/pi-1.3.0.jsonl"
            )),
        ),
        (
            "1.4.0",
            include_str!("pi-1.4.0.jsonl"),
            include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../pi-extension/thalamus/test/fixtures/head/pi-1.4.0.jsonl"
            )),
        ),
    ] {
        assert_eq!(
            fixture, extension_copy,
            "{version}: fixture consumers differ"
        );
        let entries: Vec<Value> = fixture
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(entries.len(), 25, "{version}: incomplete recording");
        let mut accepted = Vec::new();
        let mut refused = Vec::new();
        for entry in &entries {
            let id = entry["id"].as_str().unwrap();
            if let Some((_, role, count)) = EXPECTED.iter().find(|row| row.0 == id) {
                assert_eq!(entry["type"], "message", "{version}: {id}");
                assert_eq!(entry["message"]["role"], *role, "{version}: {id}");
                assert_eq!(
                    top_level_part_count("pi", entry),
                    Ok(*count),
                    "{version}: {id}"
                );
                accepted.push(id);
            } else {
                // Pins today's contract; flip when the Pi profile learns bashExecution.
                assert_eq!(
                    top_level_part_count("pi", entry),
                    Err(REFUSAL.to_owned()),
                    "{version}: {id}"
                );
                refused.push(entry["type"].as_str().unwrap());
            }
        }
        assert_eq!(accepted.len(), EXPECTED.len(), "{version}");
        assert_eq!(
            refused,
            [
                "session",
                "model_change",
                "thinking_level_change",
                "model_change",
                "custom_message",
                "message",
                "message",
                "context_edit",
                "compaction",
                "label",
            ],
            "{version}"
        );

        let by_id = |id: &str| entries.iter().find(|entry| entry["id"] == id).unwrap();
        assert_eq!(by_id("entry-004")["message"]["content"], "STRING_USER");
        let assistant = by_id("entry-008");
        assert_eq!(assistant["message"]["content"][0]["type"], "thinking");
        assert_eq!(assistant["message"]["content"][1]["type"], "text");
        assert_eq!(assistant["message"]["content"][2]["type"], "toolCall");
        let result = by_id("entry-009");
        assert_eq!(result["message"]["content"][1]["type"], "image");
        assert!(result["message"]["details"].is_object());
        let mut with_extra_details = result.clone();
        with_extra_details["message"]["details"] = json!({"content": [
            {"type":"text","text":"not a part"},
            {"type":"image","data":"not a part"},
            {"type":"thinking","thinking":"not a part"}
        ]});
        assert_eq!(top_level_part_count("pi", &with_extra_details), Ok(2));
        with_extra_details["message"]
            .as_object_mut()
            .unwrap()
            .remove("details");
        assert_eq!(top_level_part_count("pi", &with_extra_details), Ok(2));

        for (id, excluded) in [("entry-012", false), ("entry-013", true)] {
            let bash = &by_id(id)["message"];
            assert_eq!(bash["role"], "bashExecution");
            assert!(bash.get("content").is_none());
            assert_eq!(
                bash.get("excludeFromContext"),
                excluded.then_some(&Value::Bool(true))
            );
        }
        assert_eq!(by_id("entry-016")["parentId"], "entry-005");
        assert_eq!(by_id("entry-020")["type"], "context_edit");
        let cut = by_id("entry-021");
        assert_eq!(cut["type"], "compaction");
        assert_eq!(cut["fromHook"], true);
        assert_eq!(cut["parentId"], "entry-020");
        assert_eq!(cut["firstKeptEntryId"], "entry-019");
        assert_eq!(cut["details"]["cortexkit"]["cut_id"], "fixture-cut");
        let label = by_id("entry-024");
        assert_eq!(label["type"], "label");
        assert_eq!(label["parentId"], "entry-023");
        assert_eq!(label["targetId"], "entry-023");
        let observed = &provenance[version]["leaf_observations"];
        assert_eq!(observed["leaf_before_switch"], "entry-024");
        assert_eq!(observed["leaf_after_unpersisted_switch"], "entry-005");
        assert_eq!(observed["leaf_after_reload"], "entry-024");
        assert_eq!(observed["reload_appended_entries"], false);
    }
}
