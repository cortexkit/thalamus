//! What a person sees of a chat while Google can't be reached, limits it or refuses it.
use super::*;

async fn error_of(
    module: &Module,
    binding: &crate::runner::Binding,
    run: &Value,
    secs: u64,
) -> Value {
    let status = settle(&module.runner, binding, run, secs).await;
    assert_eq!(status["state"], "error", "{status}");
    status["error"].clone()
}

fn requests_seen(rig: &Rig) -> usize {
    let text = std::fs::read_to_string(rig.out.join("summaries.jsonl")).unwrap_or_default();
    text.lines()
        .filter(|line| serde_json::from_str::<Value>(line).unwrap()["title"] == false)
        .count()
}

/// Trouble that passes: the run says what it waits for and until when, and then goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_says_that_it_waits_for_google_and_goes_on() {
    for (status, reason) in [
        (503, "server_busy"),
        (500, "provider_retry"),
        (429, "rate_limited"),
        (0, "provider_retry"),
    ] {
        let rig = Rig::new();
        let module = rig.start().await;
        let binding = rig.binding();
        let run = module
            .start_run(&binding, "wait", &format!("ANTIGRAVITY_REFUSES:{status}:2"))
            .await;
        crate::runner::host_retry::tests::check_real_wait(
            &module.runner,
            &binding,
            &run,
            "antigravity",
            reason,
            1,
        )
        .await;
        let ended = settle(&module.runner, &binding, &run, 45).await;
        assert_eq!(ended["state"], "completed", "{status}: {ended}");
        assert_ne!(ended["awaits"]["party"], "runner", "{ended}");
        assert_eq!(requests_seen(&rig), 3, "{status}");
        module.stop().await;
    }
}

/// A refusal that no other try would change ends the run at once, and the chat goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_ends_a_refused_run_with_google_s_reason_and_goes_on() {
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    for (at, (prompt, class, code, says)) in [
        (
            "ANTIGRAVITY_REFUSES:400",
            "permanent",
            "provider_error",
            "The stand-in says no.",
        ),
        (
            "ANTIGRAVITY_REFUSES:403",
            "auth_required",
            "provider_error",
            "sign-in",
        ),
        (
            "ANTIGRAVITY_REFUSES:401",
            "auth_required",
            "provider_error",
            "credentials",
        ),
        (
            "ANTIGRAVITY_ENDS:SAFETY:text:always",
            "permanent",
            "content_filter",
            "safety rules",
        ),
        (
            "ANTIGRAVITY_ENDS:SAFETY::always",
            "permanent",
            "content_filter",
            "safety rules",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let started = std::time::Instant::now();
        let run = module
            .start_run(&binding, &format!("refused-{at}"), prompt)
            .await;
        let error = error_of(&module, &binding, &run, 45).await;
        assert_eq!(error["class"], class, "{prompt}: {error}");
        assert_eq!(error["provider_code"], code, "{prompt}: {error}");
        let message = error["message"].as_str().unwrap();
        assert!(message.contains(says), "{prompt}: {error}");
        assert!(started.elapsed() < Duration::from_secs(20), "{prompt}");
        let next = module
            .start_run(
                &binding,
                &format!("next-{at}"),
                "ANTIGRAVITY_SAYS:Still here.",
            )
            .await;
        let ended = settle(&module.runner, &binding, &next, 45).await;
        assert_eq!(ended["state"], "completed", "after {prompt}: {ended}");
    }
    module.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_content_refusal_in_the_stream_ends_the_run_once() {
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let run = module
        .start_run(
            &binding,
            "content-refusal",
            "ANTIGRAVITY_ENDS:SAFETY:text:always",
        )
        .await;
    let status = settle(&module.runner, &binding, &run, 45).await;
    crate::tests::record_refusal("antigravity", &module.runner, &binding, &status).await;
    let error = &status["error"];
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(error["class"], "permanent", "{error}");
    assert_eq!(error["provider_code"], "content_filter", "{error}");
    assert_eq!(error["provider_detail_code"], "SAFETY", "{error}");
    let cause = &error["detail"]["causes"][0];
    assert_eq!(cause["code"], "content_refused", "{error}");
    assert_eq!(cause["values"]["about"], "other", "{error}");
    assert_eq!(requests_seen(&rig), 1);
    module.stop().await;
}

/// Trouble that stays: after the last try the run ends with what Google said last, or with
/// that there is no connection. The agent waits all that time on its one request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_gives_up_on_google_with_a_reason() {
    let busy = async {
        let rig = Rig::new();
        let module = rig.start().await;
        let binding = rig.binding();
        let run = module
            .start_run(&binding, "busy", "ANTIGRAVITY_REFUSES:503")
            .await;
        let error = error_of(&module, &binding, &run, 200).await;
        assert_eq!(error["class"], "transient", "{error}");
        assert_eq!(error["status"], 503, "{error}");
        let message = error["message"].as_str().unwrap();
        assert!(message.contains("The stand-in says no."), "{error}");
        assert_eq!(requests_seen(&rig), 9);
        module.stop().await;
    };
    let away = async {
        let mut rig = Rig::new();
        let module = rig.start().await;
        let binding = rig.binding();
        let first = module
            .start_run(&binding, "first", "ANTIGRAVITY_SAYS:Hello.")
            .await;
        settle(&module.runner, &binding, &first, 45).await;
        rig._upstream.0.kill().unwrap();
        rig._upstream.0.wait().unwrap();
        let run = module
            .start_run(&binding, "away", "ANTIGRAVITY_SAYS:Hello?")
            .await;
        let error = error_of(&module, &binding, &run, 200).await;
        assert_eq!(error["class"], "transient", "{error}");
        let message = error["message"].as_str().unwrap();
        assert!(message.contains("couldn't be reached"), "{error}");
        module.stop().await;
    };
    tokio::join!(busy, away);
}

/// Google may think for long before its first word. The request isn't sent a second time, by
/// the gateway or by the agent. `THALAMUS_ANTIGRAVITY_SILENCE` names another length in seconds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_waits_for_a_late_first_word() {
    let silence = std::env::var("THALAMUS_ANTIGRAVITY_SILENCE")
        .map_or(45, |seconds| seconds.parse::<u64>().unwrap());
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let run = module
        .start_run(&binding, "late", &format!("ANTIGRAVITY_SLOW:{silence}"))
        .await;
    let ended = settle(&module.runner, &binding, &run, silence + 45).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    assert_eq!(requests_seen(&rig), 1, "the request was sent again");
    module.stop().await;
}
