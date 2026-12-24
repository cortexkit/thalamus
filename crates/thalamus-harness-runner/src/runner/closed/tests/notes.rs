//! A tool result that Antigravity's agent stored with a note at its end, before and after its
//! message is sealed.
use super::samples::{answers, closed, differences, in_use, moved, seal, with_one_in_use};
use super::*;

const NOTE: &str = "A riding notice";
const OWN: &str = "fixture output";

/// The one tool step of `page` that answers call `ok`, and how often `page` says the note.
fn carrying(page: &Value) -> (&Value, usize) {
    let steps = page["messages"].as_array().unwrap();
    let step = steps.iter().find(|row| row["mid"] == "step-3").unwrap();
    (step, page.to_string().matches(NOTE).count())
}

#[tokio::test]
async fn a_note_in_an_antigravity_result_is_sealed_beside_the_tools_own_words() {
    let mut rows = sample_rows(ANTIGRAVITY);
    for row in rows.iter_mut().filter(|row| row["kind"] == "tool") {
        let response = row["parts"][0]["functionResponse"].clone();
        row["toolCallId"] = response["id"].clone();
        row["toolName"] = response["name"].clone();
    }
    rows[3]["parts"][0]["functionResponse"]["response"]["output"] =
        json!(format!("{OWN}\n\n{NOTE}"));
    let chat = chat_of(ANTIGRAVITY, rows).await;
    let lineage = chat
        .runner
        .session(&chat.reference)
        .unwrap()
        .unwrap()
        .lineage;
    chat.runner
        .store
        .write(&chat.reference, |tx| {
            // As the runner's intake stores the steps of an open chat: a tool step under its
            // own role, and no body, which every read takes from the agent's store.
            tx.tx.execute(
                "UPDATE harness_runner_entry SET raw=NULL, role=CASE role WHEN 'tool' THEN 'user' ELSE role END
                 WHERE session_ref=?1",
                [tx.session_ref],
            )?;
            tx.put_send(
                "fixture-ride",
                &json!({
                    "send_id":"fixture-ride", "lineage":lineage, "fields":{},
                    "delivery":"tool_result", "run_id":"fixture-run", "delivery_id":"fixture-ride-delivery",
                    "state":"accepted", "first":false, "accepted_at":1005,
                    "ordered":{"modes":["tool_result"], "sender":"fixture-module", "landed_as":"tool_result",
                        "tool_result":{"mid":"step-1", "part":1, "call_key":"step-1/ok",
                            "rendered":format!("\n\n{NOTE}"), "entry_mid":"fixture-ride-shadow",
                            "entry":"{}", "at":1005, "forms":["tool_result"]}}
                }),
            )
        })
        .unwrap();
    let chat = with_one_in_use(ANTIGRAVITY, chat).await;
    let count = chat.entries().await.len() - 1;
    let messages = closed(&chat, count).await;
    let own = answers(&chat, ANTIGRAVITY, count, false).await;

    let folder = tempfile::tempdir().unwrap();
    let part = seal(folder.path(), ANTIGRAVITY, &messages).await;
    let destination = moved(ANTIGRAVITY, folder.path(), &part, in_use(ANTIGRAVITY)).await;
    let sealed = answers(&destination, ANTIGRAVITY, count, true).await;

    for (place, [read, shown, entries]) in [("harness", &own), ("sealed", &sealed)] {
        let (step, said) = carrying(&read.1);
        assert_eq!(said, 1, "{place}: {}", read.1);
        let output = match place {
            "harness" => &step["message"]["parts"][0]["functionResponse"]["response"]["output"],
            _ => &step["message"]["content"][0]["output"]["text"],
        };
        assert_eq!(output, OWN, "{place}: {step}");
        let notices = step["notices"].as_array().unwrap();
        assert_eq!(notices.len(), 1, "{place}: {step}");
        assert_eq!(notices[0]["sender"], "fixture-module", "{place}");
        assert_eq!(notices[0]["send_id"], "fixture-ride", "{place}");
        assert_eq!(notices[0]["text"], NOTE, "{place}");
        assert_eq!(notices[0]["part"], 0, "{place}");

        let (step, said) = carrying(&shown.1);
        assert_eq!(said, 1, "{place}: {}", shown.1);
        assert_eq!(step["row"]["notices"], json!(notices), "{place}: {step}");

        let entries = entries.1["entries"].as_array().unwrap();
        let entry = entries
            .iter()
            .find(|entry| entry["mid"] == "step-1")
            .unwrap();
        let parts = entry["parts"].as_array().unwrap();
        let call = parts.iter().find(|part| part["call_id"] == "ok").unwrap();
        assert_eq!(call["output"], OWN, "{place}: {call}");
        assert_eq!(call["output_bytes"], OWN.len(), "{place}: {call}");
        let delivered = call["delivered"].as_array().unwrap();
        assert_eq!(delivered.len(), 1, "{place}: {call}");
        assert_eq!(delivered[0]["sender"], "fixture-module", "{place}: {call}");
        assert_eq!(delivered[0]["text"], NOTE, "{place}: {call}");
        let said = json!(entries).to_string().matches(NOTE).count();
        assert_eq!(said, 1, "{place}: {entries:?}");
    }

    // The note adds no difference to those a sealed chat without one has from its harness.
    let recorded: BTreeMap<String, Vec<String>> = serde_json::from_str(include_str!(
        "../../../../test-vectors/sealed-pairs-v1.4/differences.json"
    ))
    .unwrap();
    for ((name, own), (_, sealed)) in own.iter().zip(&sealed) {
        let mut found = Vec::new();
        differences(own, sealed, name, &mut found);
        for path in found {
            // What a sealed note lacks or adds is recorded for the other harnesses, whose
            // recorded chats have one. Only this chat's tool steps have the agent's own
            // names for their call.
            let of_a_note = path.contains(".notices[]") || path.contains(".delivered[]");
            let known = match recorded.get(&path) {
                Some(harnesses) => of_a_note || harnesses.iter().any(|h| h == ANTIGRAVITY),
                None => {
                    path.contains(".message.toolCallId:") || path.contains(".message.toolName:")
                }
            };
            assert!(known, "{path}\n{own}\n{sealed}");
        }
    }
}
