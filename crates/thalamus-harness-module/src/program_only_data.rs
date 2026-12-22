use serde_json::{json, Value};
const PROBE: &str = "PROGRAM_DATA_ONLY_";
pub fn samples() -> Vec<(String, Value)> {
    let mut cases = Vec::new();
    let scenario = std::env::var("CONTROL_SCENARIO").unwrap_or_default();
    for (name, shape) in [
        (
            "ordinary",
            json!({"content":[{"type":"text","text":"MODEL_LABEL"}]}),
        ),
        ("missing", json!({})),
        ("empty", json!({"content":[]})),
        ("empty_text", json!({"content":[{"type":"text","text":""}]})),
        ("malformed", json!({"content":{"text":"bad"}})),
        ("output", json!({"output":"MODEL_LABEL"})),
        (
            "mixed",
            json!({"output":"MODEL_LABEL","content":[{"type":"text","text":"NOT_THE_LEGACY_OUTPUT"}]}),
        ),
    ] {
        for failed in [false, true] {
            for n in [8, 60000] {
                let mut v = shape.clone();
                if scenario != "absent" || failed {
                    v["isError"] = json!(failed);
                }
                if scenario != "absent" || n > 8 {
                    v["structuredContent"] = json!({"program":format!("{PROBE}{}", "x".repeat(n))});
                }
                let flag = if scenario == "absent" && !failed {
                    "no-status"
                } else if failed {
                    "true"
                } else {
                    "false"
                };
                cases.push((format!("{name}-{flag}"), v));
            }
        }
    }
    cases
}
pub fn check(host: &str, samples: Vec<(String, Value)>) {
    assert_eq!(samples.len(), 28);
    let mut problems = Vec::new();
    for pair in samples.chunks_exact(2) {
        let [(case, a), (next, b)] = pair else {
            unreachable!()
        };
        assert_eq!(case, next);
        let (one, two) = (a.to_string(), b.to_string());
        let found = one.contains(PROBE) || two.contains(PROBE);
        let same = one.as_bytes() == two.as_bytes();
        eprintln!(
            "PROJECTION {host} {case} equal={same} program={found} lengths={}/{}",
            one.len(),
            two.len()
        );
        let invalid = case.starts_with("missing-") || case.starts_with("malformed-");
        if case.starts_with("mixed-") {
            assert!(
                one.contains("MODEL_LABEL") && !one.contains("NOT_THE_LEGACY_OUTPUT"),
                "{host}: wrong mixed selection"
            );
        }
        if case.starts_with("empty") && one.len() < 320 && !found {
            eprintln!("EMPTY-SYNTHETIC {host} {case}: {one}");
        }
        if found
            || !same
            || (case.starts_with("ordinary-") && !one.contains("MODEL_LABEL"))
            || (invalid && !one.contains("Tool returned no model-facing content."))
        {
            problems.push(case.clone());
        }
    }
    assert!(problems.is_empty(), "{host}: {problems:?}");
}
pub fn projection(mut r: Value) -> Value {
    assert!(r.is_object());
    for k in ["tool_use_id", "tool_call_id", "id", "cache_control"] {
        r.as_object_mut().unwrap().remove(k);
    }
    r
}
