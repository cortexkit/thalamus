//! A fork host for the shared runner's stand-in host ([`crate::runner::stand_in`]), so
//! tests can prepare forks on a stand-in session. It sends nothing to a provider;
//! it decides a fork's base from the head's rows as OpenCode 2 does, and names the head's
//! model, a read a test can hold open to change the session while `session.fork_prepare`
//! waits on the host.
use super::*;

#[derive(Default)]
pub struct StandInForks {
    forks: Arc<Forks>,
    /// Simulate a host that reports its first reply and asks to send a continuation.
    pub(super) two_steps: std::sync::atomic::AtomicBool,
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
        runner: &Runner,
        fork: &ForkRecord,
        ask_id: &str,
        _question: &str,
        record: &FlightRecord,
    ) -> Arc<Flight> {
        runner.fork_flight(fork, ask_id, record)
    }

    async fn turn(
        &self,
        runner: &Runner,
        fork: &ForkRecord,
        flight: &Arc<Flight>,
        _question: &str,
    ) -> Result<ForkReply, Refusal> {
        let session = runner.session(&fork.session_ref)?.expect("the head exists");
        let harness = &session.harness;
        let grant = || runner.fork_step_for(harness, &fork.fork_id, &flight.run_id);
        let first = grant().await;
        if let Some(code) = first["refused"].as_str() {
            // A host may report only a failed turn for a wait; the runner names the reason then.
            return match flight.refusal() {
                Some(refusal) if !crate::runner::spend_wait::is_wait_error(code) => Err(refusal),
                _ => Ok(ForkReply::failed(RunUsage::new())),
            };
        }
        assert!(self.two_steps.load(std::sync::atomic::Ordering::Relaxed));
        assert_eq!(first["step"], 1);
        let mut usage = cortexkit_role_llm_runner::run::StepUsage::unreported();
        usage.input_tokens = Some(8);
        assert!(runner.fork_step_report(
            harness,
            &fork.fork_id,
            &flight.run_id,
            1,
            "test-provider",
            "test-model",
            usage,
            None,
            true,
        )?);
        let second = grant().await;
        assert!(second.get("refused").is_some(), "{second}");
        // A host can echo the refusal code without knowing the budget owner's detail.
        flight.refuse(Refusal::new(
            second["refused"].as_str().unwrap(),
            "step refused",
            None,
        ));
        Ok(ForkReply::failed(RunUsage::new()))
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
