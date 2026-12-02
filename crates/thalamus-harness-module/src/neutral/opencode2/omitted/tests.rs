use super::*;
use serde_json::json;

#[test]
fn failed_reply_stops_at_the_last_local_tool_that_ran() {
    let row = json!({"type":"assistant", "error":{"type":"api"}, "content":[
        {"type":"text", "text":"before"},
        {"type":"tool", "state":{"status":"completed"}},
        {"type":"tool", "state":{"status":"running"}},
        {"type":"text", "text":"between"},
        {"type":"tool", "time":{"ran":0}, "state":{"status":"error"}},
        {"type":"text", "text":"after"},
        {"type":"tool", "executed":true, "state":{"status":"completed"}},
        {"type":"tool", "state":{"status":"error", "error":{"type":"tool.input.invalid"}}}
    ]});
    assert_eq!(
        replay_omissions(&row),
        [false, false, true, false, false, true, true, true]
    );
}

#[test]
fn failed_reply_without_a_local_tool_that_ran_leaves_out_every_item() {
    let row = json!({"type":"assistant", "finish":"stop", "error":{"type":"api"}, "content":[
        {"type":"text", "text":"before"},
        {"type":"tool", "executed":true, "state":{"status":"completed"}},
        {"type":"tool", "state":{"status":"error", "error":{"type":"tool.input.invalid"}}}
    ]});
    assert_eq!(replay_omissions(&row), [true, true, true]);
}

#[test]
fn an_aborted_reply_does_not_truncate_at_a_tool() {
    let row = json!({"type":"assistant", "finish":"stop", "error":{"type":"aborted"}, "content":[
        {"type":"text", "text":"before"},
        {"type":"tool", "state":{"status":"running"}},
        {"type":"text", "text":"after"}
    ]});
    assert_eq!(replay_omissions(&row), [false, true, false]);
}

#[test]
fn unfinished_reply_keeps_tool_input_errors_but_not_unrun_tool_errors() {
    let row = json!({"type":"assistant", "content":[
        {"type":"reasoning", "text":"before input error"},
        {"type":"tool", "state":{"status":"error", "error":{"type":"tool.input.parse"}}},
        {"type":"reasoning", "text":"trailing"},
        {"type":"text", "text":" \t\u{feff}"},
        {"type":"tool", "state":{"status":"error", "error":{"type":"tool.other"}}}
    ]});
    assert_eq!(replay_omissions(&row), [false, false, true, true, true]);
}

#[test]
fn a_finished_reply_does_not_apply_cut_filters() {
    let mut row = json!({"type":"assistant", "finish":"tool-calls", "content":[
        {"type":"tool", "state":{"status":"running"}},
        {"type":"reasoning", "text":"trailing"},
        {"type":"text", "text":" "}
    ]});
    assert_eq!(replay_omissions(&row), [false, false, false]);
    row.as_object_mut().unwrap().remove("finish");
    row["content"][2]["text"] = json!("\u{0085}");
    assert_eq!(replay_omissions(&row), [true, false, false]);
}

#[test]
fn a_failed_reply_is_settled_once_none_of_its_calls_is_unfinished() {
    let row = |status: &str| {
        json!({"type":"assistant", "finish":"error", "error":{"type":"provider.transport"},
            "content":[
                {"type":"tool", "time":{"ran":1}, "state":{"status":"completed"}},
                {"type":"tool", "state":{"status":status}}
            ]})
    };
    assert!(failed_and_settled(&row("error")));
    for unfinished in ["streaming", "pending", "running"] {
        assert!(!failed_and_settled(&row(unfinished)), "{unfinished}");
    }
    let mut unfailed = row("error");
    unfailed.as_object_mut().unwrap().remove("error");
    assert!(!failed_and_settled(&unfailed));
}
