use super::{DoorError, Worker};
use rusqlite::{params, OptionalExtension};
use serde::Deserialize;
use serde_json::Value;
use std::{collections::BTreeSet, time::Duration};
use tokio::sync::{mpsc, Notify};

const JOURNAL: &str = "internal.fleet_identity_watch";

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Notice {
    Changes { token: String, removed: Vec<Agent> },
    Resync { token: String },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Agent {
    agent_id: String,
}

#[derive(Deserialize)]
struct Fleet {
    agents: Vec<Agent>,
}

impl Worker {
    pub(super) async fn watch_fleet(&self, due: &Notify, changed: &Notify) {
        loop {
            let result = self.watch_once(due, changed).await;
            if let Err(error) = result {
                tracing::debug!(target: "agent_streams", %error, "closed-copy fleet watch will reconnect");
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
    }

    async fn watch_once(&self, due: &Notify, changed: &Notify) -> Result<(), crate::Error> {
        let token = self.store.with_read(|conn| {
            conn.query_row(
                "SELECT reply FROM runner_move_reply WHERE cut_id=?1 AND op=?1",
                [JOURNAL],
                |row| row.get::<_, String>(0),
            )
            .optional()
        })?;
        if self.queued_agents()?.is_empty() {
            changed.notified().await;
            return Ok(());
        }
        let (sender, mut inbox) = mpsc::channel(8);
        let watch = self.resolver.watch_fleet(token, sender);
        tokio::pin!(watch);
        let mut ended = None;
        loop {
            tokio::select! {
                result = &mut watch, if ended.is_none() => ended = Some(result),
                notice = inbox.recv() => {
                    let Some(notice) = notice else {
                        ended.unwrap_or(Ok(()))?;
                        return Err("fleet watch ended".into());
                    };
                    let resync = self.apply_notice(notice).await?;
                    due.notify_one();
                    if resync { return Ok(()); }
                }
                _ = changed.notified() => {
                    if self.queued_agents()?.is_empty() { return Ok(()); }
                }
            }
        }
    }

    fn queued_agents(&self) -> Result<BTreeSet<String>, crate::Error> {
        Ok(self.store.with_read(|conn| {
            conn.prepare(
                "SELECT DISTINCT d.agent_id FROM harness_runner_stream_discard d
             JOIN runner_move_freeze f ON f.session_ref=d.session_ref
             JOIN runner_move_cut c ON c.cut_id=f.cut_id WHERE c.step='released' AND d.confirmed=0",
            )?
            .query_map([], |row| row.get(0))?
            .collect()
        })?)
    }

    pub(super) async fn apply_notice(&self, value: Value) -> Result<bool, crate::Error> {
        let (token, agents, resync) = match serde_json::from_value(value)? {
            Notice::Changes { token, removed } => (
                token,
                removed
                    .into_iter()
                    .map(|agent| agent.agent_id)
                    .collect::<BTreeSet<_>>(),
                false,
            ),
            Notice::Resync { token } => {
                let fleet: Fleet = serde_json::from_value(self.resolver.fleet().await?)?;
                let live = fleet
                    .agents
                    .into_iter()
                    .map(|agent| agent.agent_id)
                    .collect::<BTreeSet<_>>();
                (
                    token,
                    self.queued_agents()?.difference(&live).cloned().collect(),
                    true,
                )
            }
        };
        if token.is_empty() {
            return Err(
                DoorError::malformed("agent.fleet_identity_watch", "notice has no token").into(),
            );
        }
        let now = super::sql_time((self.clock)());
        self.store.with_conn_fenced(|tx| {
            for agent in agents {
                tx.execute("UPDATE harness_runner_stream_discard SET due_at_ms=?2
                    WHERE agent_id=?1 AND confirmed=0 AND first_deleted_at_ms IS NULL
                    AND session_ref IN (SELECT f.session_ref FROM runner_move_freeze f JOIN runner_move_cut c ON c.cut_id=f.cut_id WHERE c.step='released')",
                    params![agent, now])?;
            }
            // Save the watch token in the same commit that schedules retirement checks.
            tx.execute("INSERT OR IGNORE INTO runner_move_cut VALUES (?1,'[]','none')", [JOURNAL])?;
            tx.execute("INSERT INTO runner_move_reply VALUES (?1,?1,'null',?2)
                ON CONFLICT(cut_id,op) DO UPDATE SET reply=excluded.reply", params![JOURNAL, token])?;
            Ok(())
        })?;
        Ok(resync)
    }
}
