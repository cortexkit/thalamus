//! Runs OpenCode 2 once on the copy of an OpenCode 1 chat, so that it converts the chat.
use super::Opencode2Host;
use crate::{
    host_db,
    runner::{
        move_hosts::{Conversion, NotConverted},
        Refusal,
    },
};
use rusqlite::OptionalExtension;
use serde_json::Value;
use std::path::{Path, PathBuf};
use thalamus_harness_opencode::host::convert::{self, ConvertError};

impl Opencode2Host {
    /// Use the program that a server started now would run. It runs apart from this host's
    /// server, on folders of its own.
    pub(crate) async fn convert(&self, conversion: Conversion) -> Result<PathBuf, NotConverted> {
        // Held until the conversion has ended: an installed version may not be deleted under
        // it.
        let found = self.launch_config().await.map_err(refused)?;
        let stop = conversion.stop;
        let proxy = self
            .proxy_variables(&mut Default::default(), &Value::Null)
            .await;
        convert::convert(
            convert::Conversion {
                executable: found.config.executable.clone(),
                folder: conversion.folder,
                database: conversion.database,
                limit: conversion.limit,
                proxy,
            },
            completed,
            stop.wait(),
        )
        .await
        .map_err(|error| match error {
            ConvertError::Stopped => NotConverted::Stopped,
            ConvertError::TimedOut => NotConverted::TimedOut,
            ConvertError::Failed(reason) => NotConverted::Failed(reason),
        })
    }
}

fn refused(reply: Value) -> NotConverted {
    let text = |name: &str| reply[name].as_str().unwrap_or_default().to_owned();
    NotConverted::Refused(Refusal::new(
        &text("error"),
        &text("message"),
        reply
            .get("detail")
            .filter(|detail| !detail.is_null())
            .cloned(),
    ))
}

/// Whether OpenCode has converted every chat of the store. It writes this down last, long
/// after it answers its first request. While it still sets the store up there is nothing to
/// read, which is a no.
fn completed(database: &Path) -> bool {
    let record = host_db::open_readonly(database).and_then(|db| {
        db.read(|conn| {
            Ok(conn
                .query_row(
                    "SELECT value FROM kv WHERE key='migration.v1-v2'",
                    [],
                    |row| row.get::<_, String>(0),
                )
                .optional()?)
        })
    });
    record
        .ok()
        .flatten()
        .and_then(|value| serde_json::from_str::<Value>(&value).ok())
        .is_some_and(|value| value["phase"] == "completed")
}
