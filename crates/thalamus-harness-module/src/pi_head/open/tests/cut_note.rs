//! The runner's cut note as Pi keeps a cut answer. The extension hands Pi the answer's
//! text parts in order (`piResult` in pi-extension/thalamus/head/tools.ts), and Pi's
//! stored result, like its display row, reads them concatenated with no separator
//! (`resultContentBytes` in head/events.ts). The note part's own line break is what puts
//! the note on a line of its own there.
use cortexkit_role_llm_runner::tool_result_limit::cut_note;
use serde_json::json;

#[test]
fn pi_reads_the_cut_note_on_its_own_line() {
    let kept = "x".repeat(51_200);
    for failed in [false, true] {
        let mut reply = json!({"content": [{"type": "text", "text": format!("{kept}y")}]});
        if failed {
            reply["isError"] = json!(true);
            reply["errorCode"] = json!("tool_failed");
        }
        let (outcome, cut) = crate::native_tools::cut_reply_for_test(reply, None, None);
        let note = cut_note(&cut.expect("the reply is over the shared limit"));
        let answer = json!(outcome);
        let text: String = answer["result"]["content"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|part| part["text"].as_str())
            .collect();
        assert_eq!(text, format!("{kept}\n{note}"), "failed: {failed}");
    }
}
