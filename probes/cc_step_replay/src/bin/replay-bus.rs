//! Keep a private broker and test signer alive for the Python corpus driver's daemon.
use cortexkit_bus_testkit::{BusOptions, BusServer};
use serde_json::json;
use std::{io::Write, path::PathBuf, time::Duration};

#[tokio::main]
async fn main() {
    let connection = PathBuf::from(std::env::args_os().nth(1).expect("connection-file path"));
    let bus = BusServer::start(BusOptions::default())
        .await
        .expect("private bus bootstrap");
    println!("{}", json!({"ckbus_env":bus.ckbus_env(),"url":bus.url}));
    std::io::stdout().flush().unwrap();
    tokio::time::timeout(Duration::from_secs(60), async {
        while !connection.is_file() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("private daemon connection file");
    let signer = bus.trust.signer.clone();
    let task = tokio::spawn(async move {
        bus_subc_client_rs::serve_with(&connection, signer.manifest(), signer).await
    });
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).unwrap();
        tokio::select! {_=terminate.recv()=>{},_=tokio::signal::ctrl_c()=>{}}
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await.unwrap();
    task.abort();
    drop(bus);
}
