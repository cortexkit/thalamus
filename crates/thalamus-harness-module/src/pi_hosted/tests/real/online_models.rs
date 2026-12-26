use super::*;
use crate::pi_hosted::supervise::catalog::repeat_tests::{
    online_package, write_online_list, DEEPSEEK_LOGIN,
};

/// A model that came out after this Pi reaches the module's list while the same Pi runs. What
/// pi.dev answers comes from a file, so its address, its real answers and Pi's four hours
/// between two requests aren't covered here.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs real Pi 1.12.0 (PI_BIN), Node and python3; no credentials or network"]
async fn real_hosted_pi_learns_a_new_model_and_the_module_lists_it() {
    const LATER: &str = "deepseek-released-later";
    let rig = rig_with_commit("012345678".into()).await;
    std::fs::write(
        agent_folder(&rig.data, "demo").join("auth.json"),
        json!({"anthropic": {"type": "api_key", "key": PLACEHOLDER},
            "deepseek": {"type": "api_key", "key": DEEPSEEK_LOGIN}})
        .to_string(),
    )
    .unwrap();
    let online = tempfile::tempdir().unwrap();
    write_online_list(online.path());
    let mut settings = rig.settings(open_tests::host(&rig.f));
    settings.hosted.plugins = Some(vec![online_package(online.path())]);
    settings.hosted.env.remove("PI_OFFLINE");
    settings.hosted.env.insert(
        "ONLINE_MODELS".into(),
        online.path().to_str().unwrap().into(),
    );
    let serves = open_tests::runner(&rig.f).serves.clone();
    let hosted = crate::pi_hosted::supervise::start_with_catalog(settings, Some(serves.clone()));

    // Only the head has a DeepSeek login; a Pi started just for the list has none.
    let deepseek = || {
        let mut answer = json!({});
        serves.describe(&json!({"serves": true}), &mut answer);
        answer["serves"]["harnesses"]["pi"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|entry| entry["provider"] == "deepseek")
            .map(|entry| entry["models"].clone())
    };
    until("the running head's list", 60, &rig.stderr, || {
        deepseek().is_some()
    })
    .await;
    let before = deepseek().unwrap();
    assert!(
        !before.as_array().unwrap().contains(&json!(LATER)),
        "{before}\n{}",
        std::fs::read_to_string(online.path().join("asked")).unwrap_or_default()
    );
    let pi = head_holder(&rig.data).host.unwrap().identity;

    std::fs::write(online.path().join("online"), "").unwrap();
    until(
        "the new model in the module's list",
        60,
        &rig.stderr,
        || deepseek().is_some_and(|models| models.as_array().unwrap().contains(&json!(LATER))),
    )
    .await;
    assert_eq!(
        head_holder(&rig.data).host.unwrap().identity,
        pi,
        "the model came with another Pi process"
    );
    let asked = std::fs::read_to_string(online.path().join("asked")).unwrap();
    assert!(
        asked.contains(&format!(
            "{} https://pi.dev/api/models/providers/deepseek",
            pi.pid
        )),
        "{asked}"
    );
    hosted.shutdown().await;
}
