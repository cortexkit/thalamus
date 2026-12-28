//! Records what a reader sees while a running turn takes another model, from the tests with
//! the real programs. Off unless `THALAMUS_MODEL_CHANGE_SAMPLES` names a folder, relative to
//! the repository's root.
use crate::runner::{subscribe::Subscription, Binding, Runner};
use serde_json::{json, Value};

pub(crate) struct Samples {
    folder: std::path::PathBuf,
    binding: Binding,
    watch: Subscription,
}

impl Samples {
    /// Watch the session from here on. The test's own name is the folder's.
    pub(crate) async fn begin(runner: &Runner, binding: &Binding) -> Option<Self> {
        let folder = std::env::var_os("THALAMUS_MODEL_CHANGE_SAMPLES")?;
        let test = std::thread::current()
            .name()?
            .rsplit("::")
            .next()?
            .to_owned();
        let root = std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."));
        let folder = root.join(folder).join(test);
        std::fs::create_dir_all(&folder).unwrap();
        let watch = runner.subscribe(binding, &json!({})).await.unwrap();
        Some(Self {
            folder,
            binding: binding.clone(),
            watch,
        })
    }

    fn write(&self, name: &str, body: &Value) {
        let text = format!("{}\n", serde_json::to_string_pretty(body).unwrap());
        std::fs::write(self.folder.join(format!("{name}.json")), text).unwrap();
    }

    async fn call(&self, runner: &Runner, name: &str, method: &str, params: Value) {
        let request = json!({"method": method, "params": params}).to_string();
        let answer = match Box::pin(runner.dispatch(&self.binding, request.as_bytes())).await {
            Ok(answer) => serde_json::from_str(&answer).unwrap(),
            Err(refusal) => json!({"refused": format!("{refusal:?}")}),
        };
        self.write(name, &answer);
    }

    /// While the choice waits for the turn's next request.
    pub(crate) async fn waiting(&self, runner: &Runner, costs: &Value, run: &Value) {
        self.write("1-session.model_change_costs", costs);
        self.call(runner, "2-session.head-waiting", "session.head", json!({}))
            .await;
        let run = json!({"run_id": run});
        self.call(runner, "3-run.status-waiting", "run.status", run)
            .await;
    }

    /// After the turn's end.
    pub(crate) async fn ended(mut self, runner: &Runner, run: &Value) {
        let mut frames = Vec::new();
        loop {
            let page = runner.poll(&mut self.watch).unwrap();
            let gap = page
                .iter()
                .any(|frame| frame["event"]["type"] == "display_gap");
            if page.is_empty() {
                break;
            }
            frames.extend(page);
            // Claude Code can rewrite its newest messages in the middle of a turn. A reader
            // attaches again then; what was told since is in the reads below.
            if gap {
                break;
            }
        }
        self.write("4-frames", &json!(frames));
        self.call(runner, "5-session.head-after", "session.head", json!({}))
            .await;
        let run = json!({"run_id": run});
        self.call(runner, "6-run.status-after", "run.status", run)
            .await;
        let rows = json!({"form": "display", "limit": 50});
        self.call(runner, "7-session.history", "session.history", rows)
            .await;
        let read = json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true});
        self.call(runner, "8-session.read", "session.read", read)
            .await;
    }
}
