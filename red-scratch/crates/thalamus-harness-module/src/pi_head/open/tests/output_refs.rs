//! A reply that names the output of a tool by the number the model saw before it.
use super::*;
use crate::runner::output_ref_samples::{check, number_before, Cited, NEVER_SHOWN};

/// The app gets the output of the call that the number named in the reply's own request, as the
/// tool gave it. The number before the person's words and one that was never shown name none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_shows_the_output_that_a_reply_names() {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    let f = fixture();
    f.source.compaction.store(true, Ordering::SeqCst);
    attach_to_runner(&f.endpoint.runner, &f.store, &Arc::new(Mc::default()));
    let result = "REFERENCED_OUTPUT";
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": result}]}),
    );
    let mut pi = start_real_pi(&f).await;
    let port = pi.port;
    let runner = f.endpoint.runner.clone();
    let core = head_binding(&pi.session, "prefrontal-core");
    let plan = head_plan(true, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    let call = async |method: &'static str, params: Value| -> Value {
        call_as(&runner, &core, method, params)
            .await
            .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"))
    };
    let adopt = json!({"send_id": format!("adopt:{identity}"), "plan": plan});
    call("session.adopt", adopt).await;
    let asked = "TOOL_TURN for a sample";
    core_turn(&runner, &core, &mut pi, "call", asked).await;
    let requests = captures(port);
    let after = &requests.last().unwrap()["body"]["messages"];
    let (output, prompt) = (number_before(after, result), number_before(after, asked));

    let words = "The tool said this";
    let says = format!("SAYS:{words}: $$tc({output}) $$tc({prompt}) $$tc({NEVER_SHOWN})");
    core_turn(&runner, &core, &mut pi, "cite", &says).await;
    let cited = Cited {
        harness: crate::runner::host::PI,
        words,
        output,
        prompt,
        result,
    };
    check(call, cited).await;
}
