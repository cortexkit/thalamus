//! A fork host for the shared runner's stand-in host ([`crate::runner::stand_in`]), so
//! tests can prepare forks on a stand-in session. It creates nothing and asks no question;
//! it decides a fork's base from the head's rows as OpenCode 2 does, and names the head's
//! model, a read a test can hold open to change the session while `session.fork_prepare`
//! waits on the host.
use super::*;

#[derive(Default)]
pub(crate) struct StandInForks {
    forks: Arc<Forks>,
    /// Pause the next model read: it says it was asked, then waits to be let go.
    pub pause_next_model: std::sync::Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
}

#[async_trait::async_trait]
impl ForkHost for StandInForks {
    fn forks(&self) -> &Arc<Forks> {
        &self.forks
    }

    fn fork_session(&self, id: &str) -> String {
        format!("ses_fork{id}")
    }

    fn question_entry(&self, ask_id: &str) -> String {
        ask_id.to_owned()
    }

    async fn session_model(&self, _session: &SessionRecord, _head: &str) -> Option<Value> {
        let pause = self.pause_next_model.lock().unwrap().take();
        if let Some((asked, resume)) = pause {
            let _ = asked.send(());
            let _ = resume.await;
        }
        Some(json!({"providerID": "anthropic", "id": "claude-opus-5-5"}))
    }

    /// The stand-in stores OpenCode 2 rows, so a served base is decided as OpenCode 2
    /// decides it.
    async fn served_base(
        &self,
        runner: &Runner,
        session: &SessionRecord,
        at: &str,
    ) -> Result<(), Refusal> {
        super::opencode2::served_through(runner, session, at).await
    }

    async fn prepare(
        &self,
        _runner: &Runner,
        _session: &SessionRecord,
        _record: &ForkRecord,
    ) -> Result<(), Refusal> {
        Ok(())
    }

    fn flight(
        &self,
        _runner: &Runner,
        _fork: &ForkRecord,
        _ask_id: &str,
        _question: &str,
        _record: &FlightRecord,
    ) -> Arc<Flight> {
        unreachable!("the stand-in's forks take no questions")
    }

    async fn turn(
        &self,
        _runner: &Runner,
        _fork: &ForkRecord,
        _flight: &Arc<Flight>,
        _question: &str,
    ) -> Result<ForkReply, Refusal> {
        unreachable!("the stand-in's forks take no questions")
    }

    async fn resume(
        &self,
        _runner: &Runner,
        _fork: &ForkRecord,
        _ask_id: &str,
        _ask: &AskRecord,
        _record: &FlightRecord,
        _claim: &mut state::Claim,
    ) -> Result<(Arc<Flight>, Result<ForkReply, Refusal>), Refusal> {
        unreachable!("the stand-in's forks take no questions")
    }

    async fn end(&self, _runner: &Runner, _fork: &ForkRecord) -> bool {
        true
    }
}
