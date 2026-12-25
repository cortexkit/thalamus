use super::*;
use crate::runner::{
    tests_message_hooks_real::{
        a_hook_is_taken_away_during_a_run, a_word_that_a_module_took_out_is_nowhere, log_to_a_file,
        nobody_is_asked,
    },
    tests_pre_tool_real::Chat,
};

struct Shared {
    runner: std::sync::Arc<crate::runner::Runner>,
    store: std::sync::Arc<cortexkit_store::SqliteStore>,
    provider: std::sync::Arc<crate::runner::test_fakes::FakeProvider>,
    port: u16,
}

impl Shared {
    fn of(rig: &Rig) -> Self {
        Self {
            runner: open_tests::runner(&rig.f),
            store: open_tests::sqlite(&rig.f),
            provider: open_tests::provider(&rig.f),
            port: rig.mock.1,
        }
    }

    fn chat<'a>(
        &'a self,
        owner: &'a crate::runner::Binding,
        requests: &'a dyn Fn() -> Vec<Value>,
    ) -> Chat<'a> {
        Chat {
            runner: &self.runner,
            store: &self.store,
            provider: &self.provider,
            owner,
            plan: open_tests::head_plan(false, false, false),
            model: json!({"provider": "probe", "model": "probe"}),
            prompt: "TOOL_TURN Please run the sample command.",
            tool: ("aft", "bash", "command"),
            requests,
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, real Pi (PI_BIN), Node and python3"]
async fn real_pi_a_word_that_a_module_took_out_is_nowhere() {
    let log = log_to_a_file();
    let rig = rig_with_commit("012345679".into()).await;
    let (hosted, owner) = super::on_demand::start_sessions(&rig);
    let shared = Shared::of(&rig);
    let folders = [rig._dir.path().to_owned(), log.folder()];
    // Pi keeps each chat in a file of JSON lines.
    let own = |file: &Path| file.extension().is_some_and(|ending| ending == "jsonl");
    let requests = || open_tests::captures(shared.port);
    let chat = shared.chat(&owner, &requests);
    a_word_that_a_module_took_out_is_nowhere(chat, &folders, &own).await;
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, real Pi (PI_BIN), Node and python3"]
async fn real_pi_a_hook_taken_away_during_a_run_is_not_asked_after_a_restart() {
    let mut rig = rig_with_commit("012345679".into()).await;
    let port = rig.mock.1;
    let requests = move || open_tests::captures(port);
    let (hosted, owner) = super::on_demand::start_sessions(&rig);
    let shared = Shared::of(&rig);
    let mc = a_hook_is_taken_away_during_a_run(shared.chat(&owner, &requests)).await;
    drop(shared);
    rig.go_away(hosted).await;
    rig.generation
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let hosted = super::on_demand_restart::boot(&rig);
    let shared = Shared::of(&rig);
    nobody_is_asked(shared.chat(&owner, &requests), mc).await;
    hosted.shutdown().await;
}
