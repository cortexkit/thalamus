//! What a reader gets for a reply that names a tool's output, checked in the same way in the chat of
//! each real harness, and recorded for the readers of the contract.
use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Where a recording goes. Each harness writes a folder of its own there.
const RECORD: &str = "THALAMUS_RECORD_OUTPUT_REFS";

/// A number that no request of these short chats shows.
pub(crate) const NEVER_SHOWN: u64 = 9999;

/// A chat in which the model called a tool, and named numbers in a later reply.
pub(crate) struct Cited<'a> {
    pub harness: &'static str,
    /// Words that only the citing reply has.
    pub words: &'a str,
    /// The number that the reply's request showed before the tool's result.
    pub output: u64,
    /// The number before the person's first prompt.
    pub prompt: u64,
    /// What the tool answered.
    pub result: &'a str,
}

/// The number that `request`, as the model got it, shows right before `words`.
pub(crate) fn number_before(request: &Value, words: &str) -> u64 {
    let text = request.to_string();
    let at = text.find(words);
    let shown = &text[..at.unwrap_or_else(|| panic!("no {words}: {request}"))];
    let number = shown.rsplit('\u{a7}').nth(1);
    let number = number.and_then(|number| number.parse().ok());
    number.unwrap_or_else(|| panic!("no number before {words}: {request}"))
}

/// Read the chat through `call`, a reader's requests by method and parameters.
pub(crate) async fn check(call: impl AsyncFn(&'static str, Value) -> Value, cited: Cited<'_>) {
    let ask = json!({"form": "display", "limit": 50});
    let replies = |page: &Value| -> Vec<Value> {
        let messages = page["messages"].as_array().unwrap().iter();
        let rows = messages.map(|message| message["row"].clone());
        rows.filter(|row| row["role"] == "assistant").collect()
    };
    let cites = |row: &Value| row["parts"].to_string().contains(cited.words);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let display = loop {
        let page = call("session.history", ask.clone()).await;
        let rows = replies(&page);
        let row = rows.iter().find(|row| cites(row));
        if row.is_some_and(|row| row["output_refs"].is_object()) {
            break page;
        }
        // The reply is stored a moment after its turn, and its references a moment later.
        assert!(
            tokio::time::Instant::now() < deadline,
            "the references of the reply were never resolved: {page}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let rows = replies(&display);
    let row = rows.iter().find(|row| cites(row)).unwrap();
    let list = json!({"set_id": row["output_refs"]["set_id"]});
    let set = call("session.output_refs", list.clone()).await;
    let records = set["records"].as_array().unwrap();
    assert_eq!(row["output_refs"]["count"], records.len(), "{set}");
    let record = |number: u64| {
        let tag = number.to_string();
        let found = records.iter().find(|one| one["tag"] == tag.as_str());
        found.unwrap_or_else(|| panic!("{number} has no record: {set}"))
    };

    let output = record(cited.output);
    assert_eq!(output["state"], "resolved", "{set}");
    let resolved = records.iter().filter(|one| one["state"] == "resolved");
    assert_eq!(resolved.count(), 1, "{set}");
    let calls = rows.iter().flat_map(|row| row["parts"].as_array().unwrap());
    let mut calls = calls.filter(|part| part["type"] == "tool_call");
    let shown = calls.find(|part| part["call_key"] == output["call_key"]);
    let shown = shown.unwrap_or_else(|| panic!("no call has the key: {set} {display}"));
    assert_eq!(output["tool"], shown["name"], "{set}");
    assert_eq!(output["part"], shown["part"], "{set}");
    assert!(output["provider"].is_string(), "{set}");
    for (number, reason) in [
        (cited.prompt, "not_a_tool_output"),
        (NEVER_SHOWN, "unknown_tag"),
    ] {
        assert_eq!(record(number)["state"], "unresolved", "{set}");
        assert_eq!(record(number)["reason"], reason, "{set}");
    }

    let read = json!({"ref_id": output["ref_id"], "offset": 0, "length": 131_072});
    let bytes = call("session.output_ref_read", read.clone()).await;
    let held = STANDARD.decode(bytes["data"].as_str().unwrap()).unwrap();
    assert_eq!(String::from_utf8(held).unwrap(), cited.result, "{bytes}");

    let others: Vec<_> = rows.iter().filter(|row| !cites(row)).collect();
    assert!(!others.is_empty(), "{display}");
    for row in others {
        assert_eq!(row["output_refs"]["count"], 0, "{row}");
        let empty = json!({"set_id": row["output_refs"]["set_id"]});
        let empty = call("session.output_refs", empty).await;
        assert_eq!(empty, json!({"records": []}), "{row}");
    }

    let Some(folder) = std::env::var_os(RECORD) else {
        return;
    };
    let described = call("role.describe", json!({})).await;
    write(
        &PathBuf::from(folder).join(cited.harness),
        &[
            ("role-describe", "role.describe", json!({}), described),
            ("session-history-display", "session.history", ask, display),
            ("session-output-refs", "session.output_refs", list, set),
            (
                "session-output-ref-read",
                "session.output_ref_read",
                read,
                bytes,
            ),
        ],
    );
}

fn write(folder: &Path, samples: &[(&str, &str, Value, Value)]) {
    std::fs::create_dir_all(folder).unwrap();
    for (name, method, params, reply) in samples {
        let request = json!({"method": method, "params": params});
        for (kind, body) in [("request", &request), ("reply", reply)] {
            let text = serde_json::to_string_pretty(body).unwrap() + "\n";
            assert!(
                crate::runner::tests::private(&text).is_none(),
                "personal data in {name}"
            );
            std::fs::write(folder.join(format!("{name}.{kind}.json")), text).unwrap();
        }
    }
}
