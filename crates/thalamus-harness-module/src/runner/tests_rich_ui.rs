//! The rich UI stamp (llm-runner §9.17): a run copies the stamp its plan's system-text
//! answers declare and serves it on its assistant replies, `run_started` and the head,
//! never on any other row.
use super::*;

const DIGEST: &str = "8c78ec6400000000000000000000000000000000000000000000000000000000";

fn stamp(dialect: &str) -> Value {
    json!({"dialect": dialect, "catalog_digest": DIGEST})
}

/// The worker plan, with system text for both of its providers.
fn stamped_fixture(stamps: &[(&str, Value)]) -> Fixture {
    let f = fixture();
    for (module, text) in [
        ("prefrontal-core", "You are a mason."),
        ("aft", "Use AFT tools."),
    ] {
        f.provider
            .texts
            .lock()
            .unwrap()
            .insert(module.into(), text.into());
    }
    for (module, stamp) in stamps {
        f.provider
            .rich_ui
            .lock()
            .unwrap()
            .insert((*module).into(), stamp.clone());
    }
    f
}

async fn send_with_plan(f: &Fixture) -> Result<Value, Refusal> {
    let mut params = send("render a card", "rich-1");
    params["plan"] = worker_plan();
    f.call(&owner(), "session.send", params).await
}

fn without_rich_ui(mut page: Value) -> Value {
    for entry in page["messages"].as_array_mut().into_iter().flatten() {
        entry.as_object_mut().unwrap().remove("rich_ui");
    }
    page
}

/// A stamped run's reply carries the stamp on an opted-in read, its display row, the
/// head and `run_started`; the user's own message carries it nowhere, and a read without
/// the opt-in is exactly what it was before the group.
#[tokio::test]
async fn a_stamped_runs_reply_carries_its_stamp_and_nothing_else_does() {
    let f = stamped_fixture(&[("prefrontal-core", stamp("1.0"))]);
    let run = send_with_plan(&f).await.unwrap()["run_id"].clone();
    f.host.answer(&f.host.only(), "here is the card", None);

    let opted = f
        .call(&owner(), "session.read", json!({"include_rich_ui": true}))
        .await
        .unwrap();
    let entries = opted["messages"].as_array().unwrap();
    let by_role = |role: &'static str| entries.iter().filter(move |e| e["role"] == role);
    assert!(by_role("assistant").count() > 0, "{opted}");
    assert!(
        by_role("assistant").all(|e| e["rich_ui"] == stamp("1.0")),
        "{opted}"
    );
    assert!(
        by_role("user").all(|e| e.get("rich_ui").is_none()),
        "{opted}"
    );
    assert!(
        entries
            .iter()
            .all(|e| e["message"].get("rich_ui").is_none()),
        "the stamp entered a stored message body: {opted}"
    );
    let plain = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert_eq!(
        plain,
        without_rich_ui(opted),
        "a read without the opt-in changed"
    );

    let display = f
        .call(
            &owner(),
            "session.history",
            json!({"form": "display", "limit": 20}),
        )
        .await
        .unwrap();
    for entry in display["messages"].as_array().unwrap() {
        let row = &entry["row"];
        if row["role"] == "assistant" {
            assert_eq!(row["rich_ui"], stamp("1.0"), "{display}");
        } else {
            assert!(
                row.get("rich_ui").is_none(),
                "a {} row was stamped: {display}",
                row["role"]
            );
        }
    }

    let head = f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert_eq!(head["last_run_state"]["run_id"], run, "{head}");
    assert_eq!(head["last_run_rich_ui"], stamp("1.0"), "{head}");

    let mut stream = f
        .runner
        .subscribe(&owner(), &json!({"from": "start"}))
        .await
        .unwrap();
    let events = f.runner.poll(&mut stream).unwrap();
    let started = events
        .iter()
        .find(|e| e["runner_event"] == "run_started" && e["run_id"] == run)
        .unwrap_or_else(|| panic!("no run_started for {run} in {events:?}"));
    assert_eq!(started["event"]["rich_ui"], stamp("1.0"), "{started}");
}

/// A plan whose answers declare no stamp leaves every surface unstamped.
#[tokio::test]
async fn an_unstamped_plan_stamps_nothing() {
    let f = stamped_fixture(&[]);
    send_with_plan(&f).await.unwrap();
    f.host.answer(&f.host.only(), "plain reply", None);
    let opted = f
        .call(&owner(), "session.read", json!({"include_rich_ui": true}))
        .await
        .unwrap();
    assert!(
        opted["messages"]
            .as_array()
            .unwrap()
            .iter()
            .all(|e| e.get("rich_ui").is_none()),
        "{opted}"
    );
    let head = f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert!(head.get("last_run_rich_ui").is_none(), "{head}");
}

/// Two answers declaring different stamps can't be frozen together: admission refuses
/// the plan as stale, naming every stamped answer in plan order, and writes nothing.
#[tokio::test]
async fn answers_declaring_different_stamps_are_refused_as_a_stale_plan() {
    let f = stamped_fixture(&[("prefrontal-core", stamp("1.0")), ("aft", stamp("2.0"))]);
    let refused = send_with_plan(&f).await.unwrap_err();
    assert_eq!(refused.code, "plan_stale", "{refused:?}");
    let differences = refused.detail.as_ref().unwrap()["differences"].clone();
    let stamped: Vec<(Value, Value)> = differences
        .as_array()
        .unwrap()
        .iter()
        .map(|d| {
            assert_eq!(d["kind"], "rich_ui", "{differences}");
            (d["provider"].clone(), d["rich_ui"].clone())
        })
        .collect();
    let order: Vec<String> = worker_plan()["system_text_items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["provider"].as_str().unwrap().to_owned())
        .collect();
    let expected: Vec<(Value, Value)> = order
        .iter()
        .map(|provider| {
            let dialect = if provider == "aft" { "2.0" } else { "1.0" };
            (json!(provider), stamp(dialect))
        })
        .collect();
    assert_eq!(stamped, expected, "{differences}");
    assert!(
        f.runner
            .session(&owner().session_ref().unwrap())
            .unwrap()
            .is_none(),
        "the refused send wrote a session"
    );
}
