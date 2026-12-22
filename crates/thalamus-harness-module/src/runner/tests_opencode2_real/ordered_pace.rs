use super::*;
use crate::claude_code::gateway::tests as stand_in;
use crate::tests::say_live;

pub(crate) mod feed;

/// A rig whose server asks `model` for every reply, over either of its two provider
/// formats: `claude` over Anthropic's, `probe` over OpenAI's chat completions.
async fn rig(label: &str, model: &stand_in::Provider) -> Rig {
    let base = format!("http://{}/v1", model.authority);
    let rig = Rig::start_configured(
        label,
        None,
        Default::default(),
        true,
        None,
        (None, None),
        |_, providers| {
            for name in ["claude", "probe"] {
                providers["provider"][name]["options"]["baseURL"] = json!(base);
            }
        },
    )
    .await;
    rig.runner.set_block_order_for_test(true);
    rig
}

fn claude() -> Value {
    json!({"provider": "claude", "model": "claude-sonnet-4-5"})
}

async fn follow(
    rig: &Rig,
    model: &stand_in::Provider,
    case: &feed::Case,
    provider: Value,
) -> Vec<String> {
    let chat_completions = provider == super::model();
    let (host, replies) = if chat_completions {
        ("opencode2-chat-completions", case.chat_completions())
    } else {
        ("opencode2", case.anthropic())
    };
    let binding = rig.binding(&format!("ses_pace_{host}_{}", case.name));
    let plan = say_live::plan(&rig.provider);
    let chat = feed::Chat {
        host,
        runner: &rig.runner,
        reader: &binding,
        model,
        live_ids: false,
        calls_last: false,
    };
    let send = json!({"prompt": format!("Answer slowly: {}.", case.name),
        "send_id": format!("pace-{}", case.name), "model": provider, "plan": plan});
    chat.follow(case, replies, rig.turn(&binding, send)).await
}

/// An ordered subscriber gets a reply's words as fast as a plain one, whatever blocks the
/// reply has, and so does one that joins in the middle.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_the_ordered_feed_keeps_the_plain_feeds_pace() {
    let model = stand_in::provider().await;
    let rig = rig("oc2-ordered-pace", &model).await;
    let mut problems = Vec::new();
    for case in &feed::CASES {
        problems.extend(follow(&rig, &model, case, claude()).await);
    }
    // OpenCode learns where reasoning starts and ends differently from this format.
    for case in [&feed::REASONING_THEN_TEXT, &feed::REASONING_CALL_THEN_TEXT] {
        problems.extend(follow(&rig, &model, case, super::model()).await);
    }
    rig.running.shutdown().await;
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

/// The same when the first fragments of every text and reasoning item reach the driver
/// before the item's start does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_the_ordered_feed_keeps_pace_when_starts_come_late() {
    let model = stand_in::provider().await;
    let rig = rig("oc2-ordered-late-starts", &model).await;
    let late = &rig.running.driver().late_starts;
    late.after(3);
    let mut problems = Vec::new();
    for case in &feed::CASES {
        problems.extend(follow(&rig, &model, case, claude()).await);
    }
    // Every text and reasoning block of the cases started late.
    assert_eq!(late.overtaken(), 10);
    rig.running.shutdown().await;
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}
