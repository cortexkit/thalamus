//! Host facts on a recorded Claude Code 2.1.318 session (`runner::host_parts`): the stop in
//! the recording leaves Claude Code's interrupt marker in the stopped prompt's message,
//! which Claude Code sends merged with the prompt as one blob.
use super::*;

/// Every read the facts could appear on, as `(session.read with display facts, the same
/// read in descriptors mode, raw session.history, display session.history)`.
async fn reads(rig: &Rig) -> (Value, Value, Value, Value) {
    (
        rig.call(
            "session.read",
            json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true}),
        )
        .await,
        rig.call(
            "session.read",
            json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true,
                "media": "descriptors"}),
        )
        .await,
        rig.call("session.history", json!({"limit": 50})).await,
        rig.call("session.history", json!({"limit": 50, "form": "display"}))
            .await,
    )
}

/// Each entry's `host_parts` facts, and each display row's parts marked `host`, as
/// `(mid, part, host_code)`.
fn read_facts(page: &Value) -> Vec<(String, String, Option<String>)> {
    let mut facts = Vec::new();
    for entry in page["messages"].as_array().unwrap() {
        for fact in entry["host_parts"].as_array().into_iter().flatten() {
            facts.push((
                entry["mid"].as_str().unwrap().to_owned(),
                fact["part"].as_str().unwrap().to_owned(),
                fact["host_code"].as_str().map(str::to_owned),
            ));
        }
    }
    facts
}

fn row_marks(page: &Value) -> Vec<(String, String, Option<String>)> {
    let mut marks = Vec::new();
    for entry in page["messages"].as_array().unwrap() {
        for part in entry["row"]["parts"].as_array().unwrap() {
            if part.get("host").is_some() || part.get("host_code").is_some() {
                assert_eq!(part["host"], true, "{part}");
                marks.push((
                    entry["mid"].as_str().unwrap().to_owned(),
                    part["part"].as_str().unwrap().to_owned(),
                    part["host_code"].as_str().map(str::to_owned),
                ));
            }
        }
    }
    marks
}

/// With the switch off (as shipped) no read carries a host fact. With it on, the opted-in
/// read (inline and descriptors) lists Claude Code's interrupt marker in the stopped
/// prompt's message by its stored part key and code, the display row marks exactly that
/// part with the same code, and raw history carries none. Every message's bytes are the
/// same either way, and so is every reply but for the facts.
#[tokio::test]
async fn the_recorded_stop_marks_its_interrupt_marker_only_with_the_switch_on() {
    let rig = Rig::new(SESSION).await;
    rig.catch_up().await;
    assert!(
        !rig.runner.host_parts_on(),
        "off as shipped ({})",
        super::super::HOST_PARTS
    );
    let off = reads(&rig).await;
    for page in [&off.0, &off.1, &off.2] {
        assert!(read_facts(page).is_empty(), "{page}");
        assert!(!page.to_string().contains("host_parts"), "{page}");
    }
    assert!(row_marks(&off.3).is_empty());

    rig.runner.set_host_parts(true);
    let on = reads(&rig).await;
    let stopped = on.0["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["message"]["content"][1]["text"] == "[Request interrupted by user]")
        .unwrap_or_else(|| panic!("no message holds the stop's marker: {}", on.0));
    let mid = stopped["mid"].as_str().unwrap().to_owned();
    assert_eq!(
        stopped["message"]["content"][0]["text"], "[[script:tt-int]] start long\n",
        "the stopped prompt, merged with the marker by Claude Code"
    );
    let marked = vec![(mid, "1".to_owned(), Some("interrupted".to_owned()))];
    assert_eq!(read_facts(&on.0), marked, "inline read");
    assert_eq!(read_facts(&on.1), marked, "descriptors read");
    assert_eq!(row_marks(&on.3), marked, "display rows");
    assert_eq!(on.2, off.2, "raw history carries no host facts");
    // Each opted-in entry's facts are valid against its own stored keys and role.
    for entry in on.1["messages"].as_array().unwrap() {
        let read: cortexkit_role_llm_runner::read::ReadMessage =
            serde_json::from_value(entry.clone()).unwrap();
        let keys = read.served_part_keys().unwrap();
        read.check_host_parts(read.role.as_deref().unwrap(), &keys)
            .unwrap();
    }
    // Nothing else moved: without the facts, every reply is what it was with the switch off.
    let strip = |page: &Value, member: &str| {
        let mut page = page.clone();
        for entry in page["messages"].as_array_mut().unwrap() {
            entry.as_object_mut().unwrap().remove(member);
        }
        page
    };
    assert_eq!(strip(&on.0, "host_parts"), off.0);
    assert_eq!(strip(&on.1, "host_parts"), off.1);
    let mut rows = on.3.clone();
    for entry in rows["messages"].as_array_mut().unwrap() {
        for part in entry["row"]["parts"].as_array_mut().unwrap() {
            part.as_object_mut().unwrap().remove("host");
            part.as_object_mut().unwrap().remove("host_code");
        }
    }
    assert_eq!(rows, off.3);

    rig.runner.set_host_parts(false);
    assert_eq!(
        reads(&rig).await,
        off,
        "off again: the same bytes as before"
    );
}
