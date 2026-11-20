//! Supervised test build: normal wire startup and storage, with a scripted Pi observation.
mod sample;

use serde_json::json;
use std::{path::PathBuf, time::Duration};
use thalamus_harness_module::{cli, management::SessionScope, wire, Error};

#[tokio::main]
async fn main() -> Result<(), Error> {
    let cli::Command::Run(connection) = cli::parse(std::env::args_os().skip(1))? else {
        return Err("fixture requires --subc <connection-file>".into());
    };
    let trigger =
        PathBuf::from(std::env::var_os("SESSION_EVENTS_TRIGGER").ok_or("trigger missing")?);
    wire::run_with_session_events(
        connection,
        thalamus_harness_module::user_path(),
        move |publisher| {
            tokio::spawn(async move {
                let (binding, event, observation) = sample::sample();
                let scope: SessionScope = serde_json::from_value(json!({
                    "owner":"reserved:prefrontal-core", "ref":"carrier", "epoch":1
                }))
                .unwrap();
                let mut injected = 0;
                loop {
                    let requested = std::fs::read_to_string(&trigger)
                        .ok()
                        .and_then(|s| s.parse::<u64>().ok())
                        .unwrap_or(0);
                    while injected < requested {
                        publisher.observe(
                            Some(&binding),
                            Some(scope.clone()),
                            Some("agent-a".into()),
                            &event,
                            &observation,
                        );
                        injected += 1;
                    }
                    let snapshot = trigger.with_extension("snapshot");
                    let pending = trigger.with_extension("pending");
                    std::fs::write(&pending, publisher.snapshot().to_string()).unwrap();
                    std::fs::rename(&pending, &snapshot).unwrap();
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            });
        },
    )
    .await
}
