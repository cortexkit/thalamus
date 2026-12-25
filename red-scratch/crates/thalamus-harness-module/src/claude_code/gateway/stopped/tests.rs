use super::*;
use serde_json::json;

fn part(blocks: &[usize], trims: &[usize]) -> Part {
    Part {
        hash: [0; 32],
        blocks: blocks.to_vec(),
        trims: trims.to_vec(),
    }
}

#[test]
fn a_request_goes_out_as_the_messages_of_the_chat() {
    let body = br#"{"model":"m", "messages":[{"role":"user","content":"first"},{"role":"assistant","content":[{"type":"text","text":"half"}]},{"role":"user","content":[{"type":"text","text":"line one\n"},{"type":"text","text":"[Request interrupted by user]\n"},{"type":"text","text":"third \u00e9","cache_control":{"type":"ephemeral"}}]},{"role":"system","content":"effort"}],"max_tokens":5}"#;
    let cut = Cut {
        unfinished: true,
        parts: vec![part(&[0], &[0]), part(&[2], &[])],
    };
    let out = without_stops(body, &[(2, cut)]).unwrap();
    assert_eq!(
        String::from_utf8(out).unwrap(),
        r#"{"model":"m", "messages":[{"role":"user","content":"first"},{"role":"user","content":[{"type":"text","text":"line one"}]},{"role":"user","content":[{"type":"text","text":"third \u00e9","cache_control":{"type":"ephemeral"}}]},{"role":"system","content":"effort"}],"max_tokens":5}"#
    );
}

#[test]
fn an_answer_that_was_finished_stays() {
    let body = json!({"messages": [
        {"role": "assistant", "content": [{"type": "tool_use", "id": "t", "name": "bash", "input": {}}]},
        {"role": "user", "content": [
            {"type": "tool_result", "tool_use_id": "t", "content": "done"},
            {"type": "text", "text": "[Request interrupted by user]\n"},
            {"type": "text", "text": "third"}]},
    ]});
    let cut = Cut {
        unfinished: false,
        parts: vec![part(&[0], &[]), part(&[2], &[])],
    };
    let out = without_stops(body.to_string().as_bytes(), &[(1, cut)]).unwrap();
    let out: Value = serde_json::from_slice(&out).unwrap();
    let messages = out["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 3);
    assert_eq!(messages[0], body["messages"][0]);
    assert_eq!(messages[1]["content"][0]["content"], "done");
    assert_eq!(
        messages[2]["content"],
        json!([{"type": "text", "text": "third"}])
    );
}

#[test]
fn blocks_that_do_not_fit_the_rows_refuse_the_request() {
    let body = json!({"messages": [{"role": "user", "content": [{"type": "text", "text": "a"}]}]});
    for part in [part(&[3], &[]), part(&[0], &[0])] {
        let cut = Cut {
            unfinished: false,
            parts: vec![part],
        };
        assert!(without_stops(body.to_string().as_bytes(), &[(0, cut)]).is_err());
    }
}
