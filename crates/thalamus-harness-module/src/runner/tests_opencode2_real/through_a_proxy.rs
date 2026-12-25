//! A chat on a computer that reaches the internet only through a proxy.
use super::*;
use crate::upstream_tls::proxy_tests::{alone, files_naming, Answers, Proxy, SIGN_IN};

/// One message to a model that only the proxy leads to. Answers how its run ended.
async fn message_through(answers: Answers) -> Value {
    let mut proxy = None;
    let rig = Rig::start_configured(
        "oc2-proxy",
        None,
        Default::default(),
        false,
        None,
        (None, None),
        |root, providers| {
            let address = &mut providers["provider"]["probe"]["options"]["baseURL"];
            let plain = address.as_str().unwrap().split('/').nth(2).unwrap();
            let plain = plain.parse().unwrap();
            let names = ["provider.example"];
            proxy = Some(Proxy::of_this_process(answers, root, &names, plain));
            *address = json!("https://provider.example/v1");
        },
    )
    .await;
    let binding = rig.binding("oc2-proxy");
    let send = json!({"prompt": "Say hello.", "send_id": "proxy", "model": model(),
        "plan": plan(&["prefrontal-core"])});
    let run = rig.start_run_within(&binding, send, 60).await;
    // OpenCode tries a refused request again for about a minute and a half.
    let status = settle(&rig.runner, &binding, &run, 240).await;
    let asked = proxy.unwrap().asked();
    assert!(!asked.is_empty());
    for server in asked {
        assert_eq!(server, "provider.example:443");
    }
    if status["state"] == "completed" {
        // The plan's text is asked for from the module, on this computer.
        let requests = rig.captures();
        let text = Value::from(requests).to_string();
        assert!(text.contains("Frozen OpenCode 2 system"), "{text}");
    }
    assert_eq!(
        files_naming(&rig.root, "pass-word"),
        Vec::<std::path::PathBuf>::new()
    );
    rig.running.shutdown().await;
    status
}

#[test]
#[ignore = "needs OpenCode 2.6.7 in THALAMUS_OPENCODE2_BIN and python3; loopback stand-in model"]
fn real_opencode2_a_chat_goes_through_the_computers_proxy() {
    let name = "runner::tests_opencode2_real::through_a_proxy::\
                real_opencode2_a_chat_goes_through_the_computers_proxy";
    alone(name, async {
        let status = message_through(Answers::To(SIGN_IN)).await;
        assert_eq!(status["state"], "completed", "{status}");
    });
}

#[test]
#[ignore = "needs OpenCode 2.6.7 in THALAMUS_OPENCODE2_BIN and python3; loopback stand-in model"]
fn real_opencode2_a_proxy_that_refuses_ends_the_run_with_its_code() {
    let name = "runner::tests_opencode2_real::through_a_proxy::\
                real_opencode2_a_proxy_that_refuses_ends_the_run_with_its_code";
    alone(name, async {
        let status = message_through(Answers::Refuses(403)).await;
        assert_eq!(status["state"], "error", "{status}");
        assert_eq!(status["error"]["class"], "permanent", "{status}");
        assert_eq!(
            status["error"]["provider_code"], "proxy_refused",
            "{status}"
        );
    });
}
