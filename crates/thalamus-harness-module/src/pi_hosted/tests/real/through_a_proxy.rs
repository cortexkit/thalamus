//! A chat on a computer that reaches the internet only through a proxy.
use super::*;
use crate::tests::say_live;
use crate::upstream_tls::proxy_tests::{alone, files_naming, Answers, Proxy, SIGN_IN};

/// One message to a model that only the proxy leads to. Answers how its run ended.
async fn message_through(answers: Answers) -> Value {
    // The rig names the folder of Pi's extension after a commit. Any name works.
    let rig = rig_with_commit("012345678".into()).await;
    let plain = ([127, 0, 0, 1], rig.mock.1).into();
    let proxy = Proxy::of_this_process(answers, &rig.home, &["provider.example"], plain);
    let mut models = probe_models(rig.mock.1);
    models["providers"]["probe"]["baseUrl"] = json!("https://provider.example/v1");
    let agent = agent_folder(&rig.data, "demo");
    std::fs::write(agent.join("models.json"), models.to_string()).unwrap();

    let plan = say_live::plan(&open_tests::provider(&rig.f));
    open_tests::set_attach_plan(&rig.f, plan.clone());
    let mut settings = rig.settings(open_tests::host(&rig.f));
    // Pi's environment is a closed list, so it has to be told of the certificate.
    let trusted = std::env::var("NODE_EXTRA_CA_CERTS").unwrap();
    let env = &mut settings.hosted.env;
    env.insert("NODE_EXTRA_CA_CERTS".into(), trusted);
    let hosted = start_with(settings);
    until("the hosted head to attach", 60, &rig.stderr, || {
        open_tests::attached(&rig.f, &rig.session)
    })
    .await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt_plan(&runner, plan).await;
    let send = json!({"send_id": "proxy", "prompt": "Say hello."});
    let sent = open_tests::went_out(&runner, &core, &send).await;
    let status = ended(&runner, &core, &sent["run_id"], 60).await;
    // Had Pi's extension asked the module through the proxy, it would be here.
    let asked = proxy.asked();
    assert!(!asked.is_empty());
    for server in asked {
        assert_eq!(server, "provider.example:443");
    }
    assert_eq!(files_naming(&rig.data, "pass-word"), Vec::<PathBuf>::new());
    hosted.shutdown().await;
    status
}

#[test]
#[ignore = "needs the pinned Pi in PI_BIN, Node and python3; loopback stand-in model"]
fn real_pi_a_chat_goes_through_the_computers_proxy() {
    let name = "pi_hosted::tests::real::through_a_proxy::\
                real_pi_a_chat_goes_through_the_computers_proxy";
    alone(name, async {
        let status = message_through(Answers::To(SIGN_IN)).await;
        assert_eq!(status["state"], "completed", "{status}");
    });
}

#[test]
#[ignore = "needs the pinned Pi in PI_BIN, Node and python3; loopback stand-in model"]
fn real_pi_a_proxy_that_refuses_ends_the_run_with_its_code() {
    let name = "pi_hosted::tests::real::through_a_proxy::\
                real_pi_a_proxy_that_refuses_ends_the_run_with_its_code";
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
