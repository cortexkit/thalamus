//! Ending the runs of an ended OpenCode 2 server through the server that follows it,
//! and recording that they are still to end ([`super::ending`]).

use super::*;
use crate::runner::held_ends::{NextHost, PromptDisposition};

/// Withdraw message `message` from the inbox of session `session` on `client`'s server,
/// where OpenCode 2 keeps a handed prompt until a run takes it, if it waits there.
/// Answers whether it waited there, or `None` when the server doesn't hold the session.
async fn withdraw_parked(
    client: &Client,
    session: &str,
    message: &str,
) -> Result<Option<bool>, crate::Error> {
    let Some(inbox) = client
        .request("GET", &format!("/api/session/{session}/inbox"), None)
        .await?
    else {
        return Ok(None);
    };
    let parked = inbox
        .as_array()
        .ok_or("inbox list unreadable")?
        .iter()
        .any(|item| item["id"] == message);
    if parked {
        client
            .request(
                "DELETE",
                &format!("/api/session/{session}/inbox/{message}"),
                None,
            )
            .await?;
    }
    Ok(Some(parked))
}

/// Whether message `message` waits in the inbox of session `session` on `client`'s server,
/// handed and not yet run, read without changing it. An error when the server doesn't hold
/// the session or couldn't be asked.
pub(super) async fn waits_parked(
    client: &Client,
    session: &str,
    message: &str,
) -> Result<bool, crate::Error> {
    let inbox = client
        .request("GET", &format!("/api/session/{session}/inbox"), None)
        .await?
        .ok_or("session_unknown")?;
    Ok(inbox
        .as_array()
        .ok_or("inbox list unreadable")?
        .iter()
        .any(|item| item["id"] == message))
}

/// The server that follows an ended one, reached before the ended one's runs end
/// ([`Opencode2Host::end_runs`]). It opens the ended server's data folder: a message the
/// ended server stored is stored here, and a prompt it was handed and never ran still waits
/// in its session's inbox, where this server would run it at the session's next wake.
struct NextServer(Arc<Client>);

#[async_trait::async_trait]
impl NextHost for NextServer {
    async fn withdraw_unstored(
        &self,
        session: &str,
        message: &str,
    ) -> Result<PromptDisposition, String> {
        withdraw_unstored(&self.0, session, message).await
    }
}

/// Find the prompt in history or prove it is neither stored nor waiting to run.
pub(super) async fn withdraw_unstored(
    client: &Client,
    session: &str,
    message: &str,
) -> Result<PromptDisposition, String> {
    let stored = || async {
        client
            .message(session, message)
            .await
            .map(|found| found.is_some())
            .map_err(|error| error.to_string())
    };
    if stored().await? {
        return Ok(PromptDisposition::Stored);
    }
    // An unknown session cannot prove that the server never stored the prompt.
    let Some(parked) = withdraw_parked(client, session, message)
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(PromptDisposition::Unknown);
    };
    // Read again once it is withdrawn: anything that woke the session in between,
    // such as a person's attached terminal, would have run the prompt and stored it.
    if stored().await? {
        return Ok(PromptDisposition::Stored);
    }
    if parked {
        tracing::info!(target: "opencode2", %session, message_id = %message, "withdrew a handed prompt the server never ran");
    }
    Ok(PromptDisposition::Withdrawn)
}

/// The holders folders of the module instances whose endings fail
/// ([`Opencode2Host::fail_endings_for_test`]).
#[cfg(test)]
static FAILING_ENDINGS: Mutex<std::collections::BTreeSet<PathBuf>> =
    Mutex::new(std::collections::BTreeSet::new());

impl Opencode2Host {
    /// `client`, which reaches the running server, to hand out; or, while the runs of an
    /// ended server are still to end ([`ending`]), the duty to end them through `client`
    /// first, claimed for this caller, or a wait for the caller that claimed it. Until
    /// then the server is handed to nobody else: nothing reaches its sessions before each
    /// prompt the ended server left waiting in them has been withdrawn. An ending that
    /// names a holder not proven gone ends nothing: the server is Unknown, as when a
    /// holder doesn't answer.
    pub(super) fn hand_out(&self, client: Arc<Client>) -> Result<Reached, Value> {
        if let Some(wait) = self.ending_open() {
            return Ok(wait);
        }
        match ending::read(&self.ending_path()) {
            Ok(None) => Ok(Reached::Client(client)),
            Ok(Some(ended))
                if thalamus_harness::process_identity::proven_gone(&ended.holder) =>
            {
                Ok(self.claim_or_wait(&ended.holder, |claim| Reached::EndRuns {
                    holder: ended.holder.clone(),
                    reason: ended.reason.clone(),
                    client,
                    claim,
                }))
            }
            Ok(Some(ended)) => Err(self.mark_unknown(format!(
                "the runs of an ended server are recorded still to end, but its holder {} isn't proven gone",
                ended.holder.pid
            ))),
            Err(error) => Err(self.mark_unknown(format!(
                "whether an ended server's runs are still to end can't be read: {error}"
            ))),
        }
    }

    /// Where the ending of the server's runs is recorded ([`ending`]).
    pub(super) fn ending_path(&self) -> PathBuf {
        ending::path(&self.holders_dir, self.role.holder_id())
    }

    /// Record that the runs of the server `holder` kept are to end with `reason` once the
    /// next server is reached ([`ending`]): before anything replaces that holder's record,
    /// which is the evidence of its end. Refused when it can't be recorded; the runs then
    /// stay open, and the next caller records it again.
    pub(super) fn record_ending(
        &self,
        holder: &thalamus_harness::process_identity::ProcessIdentity,
        reason: &str,
    ) -> Result<(), Value> {
        if self.runs_ended_for.lock().unwrap().as_ref() == Some(holder) {
            return Ok(());
        }
        ending::record(
            &self.ending_path(),
            &ending::Ending {
                holder: holder.clone(),
                reason: reason.to_owned(),
            },
        )
        .map_err(|error| {
            tracing::warn!(target: "opencode2", %error, "the ended OpenCode 2 server's end couldn't be recorded");
            refusal(
                "host_unavailable",
                format!("the ended OpenCode 2 server's end couldn't be recorded: {error}"),
            )
        })
    }

    /// Clear the ending and publish the replacement together under the server lock.
    /// A task cancelled while acquiring the lock leaves the ending for the next attempt.
    pub(super) async fn finish_ending(
        &self,
        holder: thalamus_harness::process_identity::ProcessIdentity,
        client: &Arc<Client>,
    ) -> Result<(), Value> {
        let mut server = self.server.lock().await;
        ending::clear(&self.ending_path(), &holder).map_err(|error| {
            tracing::warn!(target: "opencode2", %error, "the ended server's runs ended, but their record couldn't be removed");
            refusal(
                "host_unavailable",
                format!("the ended OpenCode 2 server's record couldn't be removed: {error}"),
            )
        })?;
        *self.runs_ended_for.lock().unwrap() = Some(holder);
        let Some(current) = server.as_mut().filter(|current| {
            Arc::ptr_eq(&current.held.client, client) && current.held.ended().is_none()
        }) else {
            return Ok(());
        };
        self.publish_ready(current);
        drop(server);
        self.wake_after_ending();
        Ok(())
    }

    /// Publish the now-ready attachment while it is still current.
    pub(super) fn publish_ready(&self, current: &mut Server) {
        current.ready = true;
        publish_endpoint(
            &self.server_key(),
            Some(Reach::Held(current.held.endpoint.clone())),
        );
        self.mark_known();
    }

    pub(super) fn wake_after_ending(&self) {
        self.finish_drain();
        if let Some(runner) = self.runner.get().and_then(std::sync::Weak::upgrade) {
            runner.host_ready();
        }
        if let Some(driver) = self.driver.get().and_then(std::sync::Weak::upgrade) {
            driver.server_ready();
            for native in self.catch_up_sessions() {
                driver.wake(&native);
            }
        }
    }

    /// End the runs on the ended server `interrupted` with `reason`, from its holder's
    /// evidence (`crate::runner::held_ends`), withdrawing through `client`, which reaches
    /// the next server, each prompt the ended one left waiting and never stored.
    pub(super) async fn end_runs(&self, reason: &str, client: &Arc<Client>) -> Result<(), Value> {
        #[cfg(test)]
        if FAILING_ENDINGS.lock().unwrap().contains(&self.holders_dir) {
            return Err(refusal(
                "host_unavailable",
                "this instance stopped before ending the ended server's runs",
            ));
        }
        #[cfg(test)]
        if let Some(seam) = self.seams.end_runs.get() {
            return seam(reason.to_owned()).await;
        }
        let Some(runner) = self.runner.get().and_then(std::sync::Weak::upgrade) else {
            return Ok(());
        };
        let next = NextServer(client.clone());
        runner
            .end_held_runs_through(
                &self.held_host(),
                reason,
                Some(&next),
            )
            .await
            .map(|_| ())
            .map_err(|error| {
                tracing::warn!(target: "opencode2", %error, reason, "the ended server's runs couldn't be ended; tried again");
                refusal(
                    "host_unavailable",
                    format!("the runs on the ended OpenCode 2 server couldn't be ended: {error}"),
                )
            })
    }

    /// The link to the server's holder `record` names broke with no `exit`. A holder whose
    /// pid and start time are proven gone is lost: once its keeper has stopped the server
    /// and the server is proven gone too, the server's runs end `holder_lost`, recorded
    /// here to end once the next server is reached. A server not proven gone by then keeps
    /// its runs open, and is Unknown until its record is Gone, when they end `holder_lost`
    /// too. A holder not proven gone may answer again: the next acquire adopts it or leaves
    /// it Unknown.
    pub(super) async fn holder_lost(
        &self,
        record: &thalamus_holder::record::HolderRecord,
    ) -> Result<Option<Reached>, Value> {
        use thalamus_holder::classify::{holder_lost, HOLDER_LOSS_BOUND};
        let Some(gone) = holder_lost(record, HOLDER_LOSS_BOUND).await else {
            return Ok(None);
        };
        *self.lost_holder.lock().unwrap() = Some(record.holder.identity.clone());
        if !gone {
            return Ok(None);
        }
        if let Ok(secrets) = self.secrets() {
            secrets.revoke_relay(&record.host_id);
        }
        self.record_ending(
            &record.holder.identity,
            crate::runner::held_ends::HOLDER_LOST,
        )?;
        Ok(Some(Reached::Again))
    }

    /// Under the server's lock: a claim for this caller on the ending of `holder`'s server
    /// (`then` makes it what the caller does under it), or, while another caller has
    /// claimed an ending, a wait for it. Two callers each ending the runs could otherwise
    /// end runs that the replacement took in between, since the ending is scoped to
    /// the server's store, not to an individual holder process.
    pub(super) fn claim_or_wait(
        &self,
        holder: &thalamus_harness::process_identity::ProcessIdentity,
        then: impl FnOnce(tokio::sync::watch::Sender<()>) -> Reached,
    ) -> Reached {
        let mut ending = self.ending.lock().unwrap();
        if let Some(open) = ending.as_ref().filter(|ending| ending.open()) {
            if open.holder != *holder {
                // Not expected: a new holder starts only once no ending is open.
                tracing::warn!(target: "opencode2", ending = open.holder.pid, holder = holder.pid,
                    "another holder's runs are being ended; this one's end once that is over");
            }
            return Reached::Wait(open.done.clone());
        }
        let (claim, done) = tokio::sync::watch::channel(());
        *ending = Some(Ending {
            holder: holder.clone(),
            done,
        });
        then(claim)
    }

    /// Under the server's lock: a wait for the ending another caller has claimed, if one
    /// is open. No server starts while one is, so the ending can't reach a new server's
    /// runs.
    pub(super) fn ending_open(&self) -> Option<Reached> {
        self.ending
            .lock()
            .unwrap()
            .as_ref()
            .filter(|ending| ending.open())
            .map(|ending| Reached::Wait(ending.done.clone()))
    }

    /// While `failing`, every ending of an ended server's runs fails for the module
    /// instances whose holders live in `holders_dir`, as for an instance that dies after
    /// reaching the next server and before those runs end. Set before the instance starts:
    /// its start reaches the server.
    #[cfg(test)]
    pub(crate) fn fail_endings_for_test(holders_dir: &std::path::Path, failing: bool) {
        let mut failing_endings = FAILING_ENDINGS.lock().unwrap();
        if failing {
            failing_endings.insert(holders_dir.to_owned());
        } else {
            failing_endings.remove(holders_dir);
        }
    }
}
