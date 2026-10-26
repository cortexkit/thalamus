use super::*;
use cortexkit_role_llm_runner::display::{DisplayEntry, DisplayRow};

pub(super) fn populated(count: u64) -> Arc<FakeRoute> {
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
async fn numbered_history_before_a_cut_keeps_ordinal_and_mid_cursors() {
    let route = populated(8);
    route
        .head_extra
        .lock()
        .unwrap()
        .insert("first_ordinal".into(), json!(4));
    let source = BrocaSource::new(resolved(), route);
    let page = source.newest(4).await.unwrap();
    assert_eq!(page.rows[0].mid, "m4");
    let older = source
        .older(&Anchor::Cursor(page.older.unwrap()), 2)
        .await
        .unwrap();
    assert_eq!(
        older
            .rows
            .iter()
            .map(|row| row.mid.as_str())
            .collect::<Vec<_>>(),
        ["m2", "m3"]
    );
    let oldest = source.older(&Anchor::Ordinal(2), 2).await.unwrap();
    assert_eq!(
        oldest
            .rows
            .iter()
            .map(|row| row.mid.as_str())
            .collect::<Vec<_>>(),
        ["m0", "m1"]
    );
    assert!(oldest.older.is_none());
    let exact = source.exact(&Anchor::Ordinal(1)).await.unwrap().unwrap();
    assert_eq!(exact.mid, "m1");
    assert_eq!(exact.ordinal, Some(1));
    let after = source.newer("m3", 2).await.unwrap();
    assert_eq!(
        after
            .rows
            .iter()
            .map(|row| row.mid.as_str())
            .collect::<Vec<_>>(),
        ["m4", "m5"]
    );
    assert!(source.exact(&Anchor::Ordinal(99)).await.unwrap().is_none());
}

#[tokio::test]
async fn unavailable_host_history_does_not_hide_the_numbered_window() {
    let route = populated(4);
    route.anchor_replies.lock().unwrap().insert(
        "m0".into(),
        Err(ReadError::new(
            "history_unrepresentable",
            "old rows have no recorded time",
        )),
    );
    let source = BrocaSource::new(resolved(), route);
    let page = source.newest(4).await.unwrap();
    assert_eq!(page.rows.len(), 4);
    assert_eq!(page.rows[0].mid, "m0");
    assert_eq!(page.rows[3].mid, "m3");
    assert!(
        page.older.is_some(),
        "unavailable history must not imply reachedStart"
    );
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
        let anchors = |route: &FakeRoute| {
            route
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|call| {
                    call["method"] == "session.history" && call["params"]["form"] == "raw"
                })
                .count()
        };
        assert_eq!(
            anchors(&route),
            0,
            "an anchor on the newest page needs no lookup"
        );
        let mut gap = request.clone();
        gap["claim"] = json!({"heldFloorMessageId":format!("m{}", count - 21),
            "sinceMessageId":format!("m{}", count - 20), "heldVersion":newest["version"]});
        gap["acceptClaims"] = json!(["outside_window"]);
        let gap = app
            .read(crate::app_reader::TRANSCRIPT_PAGE, gap)
            .await
            .unwrap();
        assert_eq!(gap["claim"], "outside_window");
        assert_eq!(anchors(&route), 1, "a gap gets one bounded anchor lookup");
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
    assert_eq!(
        costs[0],
        (8, 16, 9),
        "eight raw reads, sixteen raw entries, eight display echoes and one anchor lookup"
    );
}
