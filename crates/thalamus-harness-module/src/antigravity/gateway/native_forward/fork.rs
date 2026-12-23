//! A fork's request in the agent's own form. It counts no step of the chat: the fork's
//! place in its own trajectory is the number of model turns its contents hold, as for a
//! chat this process hasn't seen before.
use super::*;

impl<C: Connect + Clone + Send + Sync + 'static> NativeForward<C> {
    pub(super) async fn fork(&self, fork: ForkCall<'_>) -> Result<Response<Body>, Refusal> {
        let call = &fork.call;
        let user_agent = call
            .user_agent
            .cloned()
            .ok_or_else(|| Refusal::invalid("the chat's request carried no user agent"))?;
        let token = self
            .tokens
            .token(call.account, call.record_version, call.fresh)
            .await?
            .header()?;
        let model_enum = match self.model_enum(call, &user_agent, &token).await {
            Ok(model_enum) => model_enum,
            Err(refused) => return Ok(*refused),
        };
        let body = native::enveloped(
            call.project,
            call.route_id,
            &model_enum,
            fork.body.contents(),
            |name| fork.body.member(name),
            &Conversation::for_fork(call.session_ref, fork.trajectory),
            Step {
                at_ms: fork.at_ms,
                index: fork.body.model_turns(),
            },
        )?;
        let response = self
            .post(
                GENERATE_PATH,
                &user_agent,
                &token,
                &Bytes::from(body),
                Some(&call.catalog),
            )
            .await?
            .ok_or_else(generate::upstream_unavailable)?;
        Ok(decoded(response))
    }
}
