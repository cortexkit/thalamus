//! What the real-program tests of every harness check alike about a send that went out with
//! a tool result: its receipt names the stored message that holds the result.
use serde_json::Value;

/// The message that `session.send_status`'s answer `status` names for the send `send_id`, as
/// `session.read` with display facts serves it in `page`. It holds the tool's own `words` and
/// tells readers of the send, under the same call as the receipt.
pub(crate) fn named_message<'a>(
    status: &Value,
    page: &'a Value,
    send_id: &str,
    words: &str,
) -> &'a Value {
    let delivered = &status["delivered"];
    assert_eq!(delivered["as"], "step", "{status}");
    let mid = delivered["ref"]
        .as_str()
        .unwrap_or_else(|| panic!("the receipt names no message: {status}"));
    let entry = page["messages"]
        .as_array()
        .unwrap_or_else(|| panic!("{page}"))
        .iter()
        .find(|entry| entry["mid"] == mid)
        .unwrap_or_else(|| panic!("no message {mid} as the receipt names it: {page}"));
    let message = entry["message"].to_string();
    assert!(message.contains(words), "{mid} holds no result: {message}");
    let notice = entry["notices"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|notice| notice["send_id"] == send_id)
        .unwrap_or_else(|| panic!("{mid} tells of no send {send_id}: {entry}"));
    assert!(delivered["call_key"].is_string(), "{status}");
    assert_eq!(notice["call_key"], delivered["call_key"], "{status}");
    &entry["message"]
}
