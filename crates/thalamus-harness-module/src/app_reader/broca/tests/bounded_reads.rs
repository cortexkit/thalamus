use super::*;
use cortexkit_role_llm_runner::display::{DisplayEntry, DisplayRow};

fn populated(count: u64) -> Arc<FakeRoute> {
    let route = FakeRoute::new();
    route
        .head_extra
        .lock()
        .unwrap()
        .insert("last_ordinal".into(), json!(count - 1));
    *route.describe.lock().unwrap() = Some(describe_with(&["history_display"]));
    *route.entries.lock().unwrap() = (0..count)
        .map(|ordinal| {
            json!({"mid":format!("m{ordinal}"), "ordinal":ordinal, "written_at":705,
            "message":{"role":"user", "content":[{"type":"text", "text":"hello"}]}})
        })
        .collect();
    for ordinal in 0..count {
        let messages: Vec<_> = (ordinal..(ordinal + 2).min(count))
            .map(|n| {
                DisplayEntry::new(
                    format!("m{n}"),
                    705,
                    DisplayRow::new("user", vec![]).with_client_message_id(format!("phone-{n}")),
                )
                .with_ordinal(n)
            })
            .collect();
        route.history_replies.lock().unwrap().insert(
            ordinal,
            Ok(json!({"messages":messages, "lineage_id":"cut-a", "history_version":7})),
        );
    }
    route
}

#[tokio::test]
async fn reader_window_cost_does_not_grow_with_the_transcript() {
    let mut costs = Vec::new();
    for count in [100, 20_000] {
        let route = populated(count);
        let (_, app) = serving(route.clone());
        let request = json!({"session":"alfonso:s1", "harness":"broca", "limit":4});
        let newest = app
            .read(crate::app_reader::TRANSCRIPT_PAGE, request.clone())
            .await
            .unwrap();
        assert_eq!(
            newest["messages"][0]["messageId"],
            format!("m{}", count - 4)
        );
        assert_eq!(
            newest["messages"][3]["clientMessageId"],
            format!("phone-{}", count - 1)
        );
        let mut claim = request.clone();
        claim["claim"] = json!({"heldFloorMessageId":format!("m{}", count - 4),
            "sinceMessageId":format!("m{}", count - 2), "heldVersion":newest["version"]});
        let matched = app
            .read(crate::app_reader::TRANSCRIPT_PAGE, claim)
            .await
            .unwrap();
        assert_eq!(matched["claim"], "matched");
        assert_eq!(
            matched["newTurns"][0]["messageId"],
            format!("m{}", count - 1)
        );
        let mut older = request;
        older["beforeOrdinal"] = json!(count - 4);
        let older = app
            .read(crate::app_reader::TRANSCRIPT_PAGE, older)
            .await
            .unwrap();
        assert_eq!(older["messages"][0]["messageId"], format!("m{}", count - 8));
        let calls = route.calls.lock().unwrap();
        costs.push((
            calls
                .iter()
                .filter(|call| call["method"] == "session.read")
                .count(),
            route.read_entries.load(Ordering::Relaxed),
            calls
                .iter()
                .filter(|call| call["method"] == "session.history")
                .count(),
        ));
    }
    assert_eq!(
        costs[0], costs[1],
        "serving the same windows must not scan old turns"
    );
}
