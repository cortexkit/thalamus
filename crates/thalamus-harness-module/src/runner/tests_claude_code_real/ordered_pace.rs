use super::*;
use crate::runner::tests_opencode2_real::ordered_pace::feed;
use crate::tests::say_live;

/// An ordered subscriber gets a reply's words as fast as a plain one, whatever blocks the
/// reply has, and so does one that joins in the middle.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_the_ordered_feed_keeps_the_plain_feeds_pace() {
    let rig = Rig::start("real-claude-code-ordered-pace").await;
    rig.runner.set_block_order_for_test(true);
    let routed = rig.route_through_gateway().await;
    let mut problems = Vec::new();
    for case in &feed::CASES {
        let binding = rig.binding(&format!("cc-pace-{}", case.name));
        let plan = say_live::plan(&rig.provider);
        let chat = feed::Chat {
            host: "claude-code",
            runner: &rig.runner,
            reader: &binding,
            model: &routed.upstream,
            live_ids: false,
            calls_last: true,
        };
        let send = json!({"prompt": format!("Answer slowly: {}.", case.name),
            "send_id": format!("pace-{}", case.name), "model": model(), "plan": plan});
        let turn = rig.turn(&binding, send);
        problems.extend(chat.follow(case, case.anthropic(), turn).await);
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}
