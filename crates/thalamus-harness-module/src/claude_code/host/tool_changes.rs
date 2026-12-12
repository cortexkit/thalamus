//! How a plan change that changes a Claude Code session's tools reaches its running
//! process: what a request's tools say the process took, putting a change on the
//! process in the request that reaches it, and taking a change back off.
use super::*;

/// A tool's description and schema, as a model request carries it.
pub(super) type Definition = (Value, Value);

/// The plan tools a main-thread request offers, as Claude Code `sent` it: by the names the
/// model sees, each with its description and schema. Claude Code's own placeholder is left
/// out; a tool from elsewhere keeps its name.
pub(super) fn offered_tools(sent: &Value) -> std::collections::BTreeMap<String, Definition> {
    sent["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|tool| {
            let name = tool["name"].as_str()?;
            if name == gateway::PLACEHOLDER_TOOL {
                return None;
            }
            let name = tool_names::model_name(name).unwrap_or(name);
            Some((
                name.to_owned(),
                (tool["description"].clone(), tool["input_schema"].clone()),
            ))
        })
        .collect()
}

/// The plan tool definitions `tools`, as the MCP server lists them and so as Claude Code
/// offers them to the model.
pub(super) fn plan_tools(tools: &Value) -> std::collections::BTreeMap<String, Definition> {
    tools
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(mcp::listed)
        .filter_map(|tool| {
            Some((
                tool["name"].as_str()?.to_owned(),
                (tool["description"].clone(), tool["inputSchema"].clone()),
            ))
        })
        .collect()
}

/// Whether every plan tool `tools` offers is one `listed` names: a process that listed
/// `listed` calls each of them by a name it knows.
pub(super) fn keeps_names(tools: &Value, listed: &Value) -> bool {
    let listed = plan_tools(listed);
    plan_tools(tools)
        .keys()
        .all(|name| listed.contains_key(name))
}

/// Whether the request carries exactly the names of the runner's offered plan.
pub(super) fn offers_plan_tools(sent: &Value, tools: &Value) -> bool {
    offered_tools(sent).keys().eq(plan_tools(tools).keys())
}

/// Whether a request offering `offered` shows its process took the change to `tools`: it
/// offers every one of the change's names, so it can call each of them. Claude Code keeps
/// a removed tool in later requests, even one an earlier change removed; the gateway
/// takes such a tool out of the request and renders definitions from the applied plan
/// (`gateway::render_tool_definitions`), so only the change's names are verified here.
fn took(offered: &std::collections::BTreeMap<String, Definition>, tools: &Value) -> bool {
    plan_tools(tools)
        .keys()
        .all(|name| offered.contains_key(name))
}

impl ClaudeCodeHost {
    pub(super) async fn confirm_installed_tools(
        &self,
        runner: &Runner,
        session: &Session,
        generation: u64,
        tools: &Value,
    ) -> Result<(), crate::runner::Refusal> {
        let reference = &session.reference;
        runner
            .confirm_surface(reference, generation, true, "")
            .await?;
        *session.installing.lock().unwrap_or_else(|p| p.into_inner()) = None;
        if let Some(launched) = session
            .launched
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_mut()
        {
            launched.tools = tools.clone();
        }
        if let Some(mcp) = self.mcp() {
            let id = session.id.to_string();
            mcp.lane.register_plan(&id, &plan_id(tools));
            // A lane frozen before confirmation must read the plan again.
            mcp.lane.plan_changed(&id);
        }
        tracing::info!(target: "claude_code", session = %reference, generation,
            "the run's first request offers the plan change's tools; the change is in effect");
        Ok(())
    }

    /// The first request of a run that starts with `change`'s tools put on the process
    /// ([`ClaudeCodeHost::install_tools`]): what its tools say of them.
    /// - It offers them: the change goes in effect, and the request is rendered from it.
    /// - It offers the plan in effect's tools, for an `optional` change: the process
    ///   didn't take the change, so the run goes ahead on the plan in effect, the MCP
    ///   server and the tool lane go back to it, and the change stays pending.
    /// - Otherwise nothing may go out on these tools: the run ends `error` with
    ///   `host_relaunch_failed` before any request reaches the provider, the process is
    ///   started again (on the change's tools for a `required` change, on the plan in
    ///   effect's for an `optional` one) and the run's send goes to it again as a new run
    ///   (`Host::redelivers_aborted_start`). Answers why the request is held.
    pub(super) async fn installed_tools(
        &self,
        runner: &Runner,
        session: &Arc<Session>,
        request: &gateway::MainRequest<'_>,
        change: Installing,
    ) -> Result<Option<String>, crate::runner::Refusal> {
        let reference = &session.reference;
        let offered = offered_tools(request.sent);
        if took(&offered, &change.tools) {
            self.confirm_installed_tools(runner, session, change.generation, &change.tools)
                .await?;
            return Ok(None);
        }
        let previous = offered.keys().eq(plan_tools(&change.previous).keys());
        if !change.required && previous {
            self.put_back(session, &change);
            runner
                .confirm_surface(
                    reference,
                    change.generation,
                    false,
                    "the run's first model request offered the tools in effect, not the change's",
                )
                .await?;
            tracing::info!(target: "claude_code", session = %reference, generation = change.generation,
                "Claude Code didn't take an optional plan change's tools; the run goes ahead on the plan in effect");
            return Ok(None);
        }
        let why = format!(
            "the run's first model request offers tools {:?}, not those of the plan being applied",
            offered.keys().collect::<Vec<_>>()
        );
        if change.required {
            // The process starts again on the change's tools before the send goes again.
            if let Some(installing) = session
                .installing
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .as_mut()
            {
                installing.relaunch = true;
            }
            runner
                .confirm_surface(reference, change.generation, false, &why)
                .await?;
        } else {
            // The process starts again on the plan in effect's tools.
            self.put_back(session, &change);
            if let Some(launched) = session
                .launched
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .as_mut()
            {
                launched.tools = Value::Null;
            }
            runner.abort_run_start(reference, &why).await?;
            runner
                .confirm_surface(reference, change.generation, false, &why)
                .await?;
        }
        Ok(Some(why))
    }

    /// Take `change`'s tools off `session`: the MCP server lists the plan in effect's
    /// tools again and the session's calls run in a lane of them, and Claude Code is told
    /// its tools changed, without waiting for it to ask for them.
    pub(super) fn put_back(&self, session: &Session, change: &Installing) {
        *session.installing.lock().unwrap_or_else(|p| p.into_inner()) = None;
        let Some(tools) = self.mcp() else {
            return;
        };
        let claude_session = session.id.to_string();
        tools
            .lane
            .register_plan(&claude_session, &plan_id(&change.previous));
        if tokio::runtime::Handle::try_current().is_ok() {
            tokio::spawn(async move {
                tools
                    .server
                    .list_changed(&claude_session, mcp::RELIST_WAIT)
                    .await;
            });
        }
    }

    /// Put `tools`, which keep every name the process lists and are now in effect, on
    /// `session` for the request being rendered: the session's calls run in a lane of
    /// them, and Claude Code is told its tools changed. Nothing waits for it to ask for the
    /// list: it calls a kept name as before, and the lane refuses a removed one
    /// (`tool_not_selected`). Once it has asked, its launch is recorded as listing them.
    pub(super) fn install_in_request(&self, session: &Arc<Session>, tools: &Value) {
        let Some(mcp) = self.mcp() else {
            return;
        };
        let claude_session = session.id.to_string();
        mcp.lane.register_plan(&claude_session, &plan_id(tools));
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let (session, tools) = (session.clone(), tools.clone());
        runtime.spawn(async move {
            if mcp
                .server
                .list_changed(&claude_session, mcp::RELIST_WAIT)
                .await
            {
                if let Some(launched) = session
                    .launched
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .as_mut()
                {
                    launched.tools = tools;
                }
            }
        });
    }
}

impl ClaudeCodeHost {
    /// Put a due change's tools on the process before the next prompt. The MCP server
    /// lists the new definitions, and future calls are dispatched using them. For an
    /// in-place update, Claude Code gets up to [`mcp::RELIST_WAIT`] to ask for the
    /// new list. If it doesn't ask, or the change requires a fresh process, restart that
    /// session with `--resume`. If startup fails, the MCP list goes back to the effective
    /// plan; the runner decides whether the next prompt can use it.
    pub(super) async fn install_plan_tools(&self, key: &str, offer: &Value) -> Result<(), String> {
        let Some(session) = self.session(key) else {
            return Ok(());
        };
        let generation = offer["generation"].as_u64().unwrap_or_default();
        let tools = offer["tools"].clone();
        let runner = self.runner().ok_or("the runner isn't attached")?;
        let previous = runner
            .surface_on_record(&session.reference)
            .map_err(|refusal| refusal.message)?["tools"]
            .clone();
        let mcp = self.mcp().ok_or("the MCP server isn't running")?;
        let change = {
            let mut installing = session.installing.lock().unwrap_or_else(|p| p.into_inner());
            match installing.as_ref() {
                Some(current) if current.generation == generation && current.tools == tools => {}
                _ => {
                    let relaunch = offer["required"] == true;
                    // Tests of first-request verification make MCP answer the relist
                    // with the old definitions, so they must take the relist path.
                    #[cfg(test)]
                    let stale = STALE_LISTS.lock().unwrap().contains(&session.reference);
                    #[cfg(test)]
                    let relaunch = relaunch && !stale;
                    *installing = Some(Installing {
                        generation,
                        required: offer["required"] == true,
                        tools: tools.clone(),
                        previous,
                        relaunch,
                        #[cfg(test)]
                        stale,
                    })
                }
            }
            installing.clone().expect("set above")
        };
        // A session whose process never started starts on the change's tools. One whose
        // process stopped is started again on them now, so a process that can't take them
        // is known before the next prompt.
        if session.running().is_none() {
            let launched_before = session
                .launched
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_some();
            if !launched_before {
                return Ok(());
            }
            if let Some(installing) = session
                .installing
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .as_mut()
            {
                installing.relaunch = true;
            }
        }
        let change = session
            .installing
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .unwrap_or(change);
        let lists = session
            .launched
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .map(|launched| launched.tools.clone());
        if !change.relaunch && lists.as_ref() == Some(&tools) {
            return Ok(());
        }
        let claude_session = session.id.to_string();
        mcp.lane.register_plan(&claude_session, &plan_id(&tools));
        if !change.relaunch {
            #[cfg(test)]
            let suppressed = SUPPRESSED_RELISTS
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains(&session.reference);
            #[cfg(not(test))]
            let suppressed = false;
            if !suppressed
                && mcp
                    .server
                    .list_changed(&claude_session, mcp::RELIST_WAIT)
                    .await
            {
                if let Some(launched) = session
                    .launched
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .as_mut()
                {
                    launched.tools = tools;
                }
                tracing::info!(target: "claude_code", session = %session.reference, generation,
                    "Claude Code asked for a plan change's tools; no restart");
                return Ok(());
            }
            tracing::info!(target: "claude_code", session = %session.reference, generation,
                "Claude Code didn't ask for a plan change's tools; it is started again on them");
            if let Some(installing) = session
                .installing
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .as_mut()
            {
                installing.relaunch = true;
            }
        }
        match self.ensure_running(&session).await {
            Ok(_) => Ok(()),
            Err(error) => {
                tracing::warn!(target: "claude_code", session = %session.reference, generation, %error,
                    "Claude Code couldn't be started again on a plan change's tools; the plan in effect's stay");
                self.put_back(&session, &change);
                Err(format!("relaunch_failed: {error}"))
            }
        }
    }
}
