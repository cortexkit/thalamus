use super::{overrides, Event, FromHolder, State};

fn limits(count: usize, bytes: usize) -> overrides::Override {
    serde_json::from_value(serde_json::json!({
        "event_buffer": count,
        "event_buffer_bytes": bytes,
    }))
    .unwrap()
}

fn state() -> State {
    State {
        next_position: 1,
        ..State::default()
    }
}

#[test]
fn event_buffer_evicts_by_bytes_below_the_count_limit() {
    let limits = limits(8, 10);
    let mut state = state();
    for (index, text) in ["aaaa", "bbbb", "cccc", "dddd"].into_iter().enumerate() {
        let position = state.buffer_event(Some(text.into()), &limits);
        assert_eq!(position, index as u64 + 1);
        assert_eq!(state.event_bytes, [4, 8, 8, 8][index]);
        assert_eq!(state.events.front().unwrap().0, [1, 1, 2, 3][index]);
        assert!(state.event_bytes <= 10);
        assert!(state.events.len() < 8);
        assert_eq!(state.events.back(), Some(&(position, Some(text.into()))));
        assert_eq!(
            state.event_bytes,
            state
                .events
                .iter()
                .map(|(_, data)| data.as_ref().map_or(0, Event::len))
                .sum::<usize>()
        );
    }
    assert_eq!(
        state.events.into_iter().collect::<Vec<_>>(),
        [(3, Some("cccc".into())), (4, Some("dddd".into()))]
    );
}

#[test]
fn byte_and_count_evictions_send_the_same_catch_up() {
    let mut by_bytes = state();
    let mut by_count = state();
    for text in ["aaaa", "bbbb", "cccc", "dddd"] {
        by_bytes.buffer_event(Some(text.into()), &limits(8, 8));
        by_count.buffer_event(Some(text.into()), &limits(2, 1024));
    }
    let expected = vec![
        FromHolder::CatchUp {
            next: 3,
            reason: "evicted".into(),
            session_id: None,
        },
        FromHolder::Event {
            position: 3,
            data: "cccc".into(),
        },
        FromHolder::Event {
            position: 4,
            data: "dddd".into(),
        },
    ];
    assert_eq!(by_count.resume_events(Some(1)), expected);
    assert_eq!(by_bytes.resume_events(Some(1)), expected);
}

#[test]
fn an_event_above_the_byte_budget_stays_alone_until_the_next_event() {
    let limits = limits(8, 4);
    let mut state = state();
    state.buffer_event(Some("old".into()), &limits);
    let oversized = "larger than the byte budget".to_owned();
    state.buffer_event(Some(oversized.clone().into()), &limits);
    assert_eq!(state.event_bytes, oversized.len());
    assert_eq!(
        state.events.iter().cloned().collect::<Vec<_>>(),
        [(2, Some(oversized.into()))]
    );

    state.buffer_event(Some("new".into()), &limits);
    assert_eq!(state.event_bytes, 3);
    assert_eq!(
        state.events.into_iter().collect::<Vec<_>>(),
        [(3, Some("new".into()))]
    );
}

#[test]
fn stream_breaks_cost_no_text_bytes_but_still_obey_the_count_limit() {
    let limits = limits(2, 0);
    let mut state = state();
    for _ in 0..3 {
        state.buffer_event(None, &limits);
    }
    assert_eq!(state.event_bytes, 0);
    assert_eq!(
        state.events.iter().cloned().collect::<Vec<_>>(),
        [(2, None), (3, None)]
    );

    state.buffer_event(Some("x".into()), &limits);
    assert_eq!(state.event_bytes, 1);
    assert_eq!(
        state.events.iter().cloned().collect::<Vec<_>>(),
        [(4, Some("x".into()))]
    );
    state.buffer_event(None, &limits);
    assert_eq!(state.event_bytes, 0);
    assert_eq!(state.events.into_iter().collect::<Vec<_>>(), [(5, None)]);
}

#[test]
fn oversized_events_preserve_only_an_unambiguous_small_session_identity() {
    use serde_json::{json, Value};
    for (fields, expected) in [
        (json!({"data": {"sessionID": "ses_a"}}), Some("ses_a")),
        (json!({"properties": {"sessionID": "ses_a"}}), Some("ses_a")),
        (json!({"sessionID": "ses_a"}), Some("ses_a")),
        (
            json!({"data": {"sessionID": "ses_a"}, "sessionID": "ses_a"}),
            Some("ses_a"),
        ),
        (
            json!({"data": {"sessionID": "ses_a"}, "sessionID": "ses_b"}),
            None,
        ),
        (
            json!({"data": {"sessionID": 42}, "sessionID": "ses_a"}),
            None,
        ),
        (json!({"sessionID": ""}), None),
        (json!({"sessionID": "ses_a\nforged log"}), None),
        (json!({"sessionID": "s".repeat(1025)}), None),
        (json!({}), None),
    ] {
        let mut event = fields;
        event["body"] = Value::String("x".repeat(super::EVENT_BYTES));
        let wire = super::forwarded_event_for_test(event.to_string());
        assert!(
            wire.len() < 2048,
            "the discarded body reached the control line"
        );
        let message: FromHolder = serde_json::from_str(&wire).unwrap();
        assert_eq!(
            message,
            FromHolder::CatchUp {
                next: 2,
                reason: "gap".into(),
                session_id: expected.map(str::to_owned),
            }
        );
    }
}
