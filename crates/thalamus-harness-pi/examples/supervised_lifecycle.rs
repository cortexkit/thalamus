//! Operator preflight for the lifecycle-only driver; never sends a model turn.
use std::{path::PathBuf, time::Duration};
use thalamus_harness_pi::{
    host::{BridgeLaunch, HostConfig},
    supervised::PiSessionDriver,
};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.len() != 5 {
        return Err("usage: supervised_lifecycle <pi-cli.js> <node-binary> <staged-index.mjs> <project-root> <private-state-root>".into());
    }
    let state = PathBuf::from(&args[4]);
    let config = HostConfig {
        executable: PathBuf::from(&args[0]),
        node: PathBuf::from(&args[1]),
        project_dir: PathBuf::from(&args[3]),
        launch_dir: state.join("unused"),
        session_dir: state.join("sessions"),
        inventory_dir: state.join("inventory"),
        // No provider credential is provisioned for a lifecycle-only preflight.
        provider: "openai".into(),
        model: "gpt-4o-mini".into(),
        models: serde_json::json!({}),
        system: None,
        disabled_builtins: vec![],
        retry: None,
    };
    let bridge = BridgeLaunch {
        extension: PathBuf::from(&args[2]),
        url: "http://127.0.0.1:9".into(),
        token: "lifecycle-preflight-only".into(),
    };
    let driver = PiSessionDriver::start(
        config,
        "lifecycle-preflight".into(),
        state,
        bridge,
        Duration::from_secs(10),
    )
    .await?;
    println!("READY {}", serde_json::to_string(driver.binding())?);
    // A harness script can hold the owner alive or kill it here to verify stdin-EOF cleanup.
    std::io::stdin().read_line(&mut String::new())?;
    driver.shutdown().await?;
    println!("STOPPED");
    Ok(())
}
