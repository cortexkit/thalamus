//! Records how a reader sees moved history beside a new, ordered reply.
use super::{completed_read, declared, error, request, through, write_sample};
use crate::{
    claude_code,
    host::Host,
    native, pi,
    rig::{Instance, Subject},
    route::Route,
};
use cortexkit_role_harness::HarnessError;
use cortexkit_role_llm_runner::{live::LiveSubscribeRequest, subscribe::SubscribeFrom};
use cortexkit_role_llm_runner_conformance::{LlmRunnerSubject, Script, ScriptedPart, ScriptedTurn};
use serde_json::{json, Value};
use std::{path::Path, time::Duration};
use tokio::time::timeout;

const SESSION: &str = "ses_block_order_history";
const HISTORY: &str = "Reply from moved history.";
const LIVE: &str = "Reply from the live turn.";
const READ: &str = "session.read";

pub(super) async fn capture(
    subject: &Subject,
    receiver: &Instance,
    receiving_session: &str,
    opts: &LiveSubscribeRequest,
    dir: &Path,
) -> Result<(), HarnessError> {
    let turns =
        [HISTORY, LIVE].map(|text| ScriptedTurn::new(vec![ScriptedPart::Text(text.into())]));
    subject
        .install_script(
            SESSION,
            Script {
                turns: turns.into(),
            },
        )
        .await?;
    let mut fields = Value::Object(subject.send_fields(SESSION, true));
    if subject.host == Host::Pi {
        fields["plan"]["readers"] = json!(["conformance-owner"]);
    }
    let plan = &fields["plan"];
    let configured = json!({"send_id":"history-start","plan":plan,"model":fields["model"]});
    let stamp = subject.owner_stamp();
    let scratch_root = std::env::var_os("THALAMUS_CONFORMANCE_SCRATCH")
        .ok_or_else(|| error("no kit scratch folder"))?;
    let scratch = tempfile::Builder::new()
        .prefix("move-")
        .tempdir_in(scratch_root)
        .map_err(error)?;
    let source = subject.launch_with_events(scratch.path(), false).await?;
    let source_route = subject.session_route(&source, SESSION, &stamp).await?;
    if subject.host == Host::Pi {
        subject.list_pi_head(&source, SESSION, plan.as_object().unwrap(), None, None)?;
    } else {
        request(&source_route, "harness.host_start", configured.clone()).await?;
    }
    adopt(&source_route, plan, subject.host, &source.root).await?;

    let mut opts = opts.clone();
    opts.from = Some(SubscribeFrom::Start);
    let opts = serde_json::to_value(opts).map_err(error)?;
    let seed = turn(
        subject,
        &source,
        &source_route,
        &opts,
        "seed",
        "Write a reply to move.",
        None,
    )
    .await?;
    let history_mid = assistant(&seed, HISTORY)?["mid"]
        .as_str()
        .ok_or_else(|| error("seed reply has no mid"))?;

    match subject.host {
        Host::OpenCode2 => {
            native::stage_moved_history(
                &source.root,
                &receiver.root,
                SESSION,
                receiving_session,
                &subject.native_read_grants,
            )
            .await?
        }
        Host::Pi => {
            let record = native::session(&source.root, SESSION)?;
            let journal = pi::journal_path(&source.root, &record)?;
            subject.list_pi_head(
                receiver,
                SESSION,
                plan.as_object().unwrap(),
                None,
                Some(&journal),
            )?;
        }
        Host::ClaudeCode => {
            claude_code::stage_moved_journal(&source.root, &receiver.root, SESSION)?
        }
    }
    drop(source_route);
    drop(source);

    let route = subject.session_route(receiver, SESSION, &stamp).await?;
    declared(&route).await?;
    if subject.host != Host::Pi {
        request(&route, "harness.host_start", configured).await?;
    }
    adopt(&route, plan, subject.host, &receiver.root).await?;
    let history_ordinal = timeout(Duration::from_secs(60), async {
        loop {
            let page = request(&route, READ, json!({"include_display_facts":true})).await?;
            if let Ok(history) = assistant(&page, HISTORY) {
                if history["mid"] != history_mid || history.get("part_orders").is_some() {
                    return Err(error(format!(
                        "expected the moved reply without orders: {history}"
                    )));
                }
                return ordinal(history);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .map_err(|_| error("the moved reply was not taken in before any live send"))??;

    let after = turn(
        subject,
        receiver,
        &route,
        &opts,
        "live",
        "Write a new reply.",
        Some(LIVE),
    )
    .await?;
    let live = assistant(&after, LIVE)?;
    let limit = ordinal(live)?
        .checked_sub(history_ordinal)
        .filter(|span| *span > 0)
        .ok_or_else(|| error("live reply is not after history"))?
        + 1;
    // Request just the reader's span of interest, without the host's system rows.
    let page = request(
        &route,
        READ,
        json!({"from_ordinal":history_ordinal, "limit":limit,
        "include_display_facts":true,"media":"descriptors"}),
    )
    .await?;
    let history = assistant(&page, HISTORY)?;
    if history["mid"] != history_mid
        || history.get("part_orders").is_some()
        || assistant(&page, LIVE)? != live
    {
        return Err(error(format!(
            "expected the same unordered history and ordered reply: {page}"
        )));
    }
    write_sample(dir, subject.host, "history-session.read", &page)
}

async fn adopt(route: &Route, plan: &Value, host: Host, root: &Path) -> Result<(), HarnessError> {
    if host == Host::Pi {
        timeout(Duration::from_secs(60), async {
            loop {
                if native::session(root, SESSION)
                    .is_ok_and(|record| record["awaiting_adopt"] == true)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .map_err(|_| error("the listed Pi journal was not attached as an unadopted head"))?;
    }
    request(
        route,
        "session.adopt",
        json!({"send_id":"history-adopt","plan":plan}),
    )
    .await?;
    Ok(())
}

async fn turn(
    subject: &Subject,
    handle: &Instance,
    route: &Route,
    opts: &Value,
    send_id: &str,
    prompt: &str,
    check_live: Option<&str>,
) -> Result<Value, HarnessError> {
    let mut recording = subject
        .session_route(handle, SESSION, &subject.owner_stamp())
        .await?
        .record(opts.clone())
        .await?;
    request(
        route,
        "session.send",
        json!({"send_id":send_id,"prompt":prompt}),
    )
    .await?;
    let mut frames = Vec::new();
    through(&mut recording, &mut frames, "run start", |frames| {
        frames
            .iter()
            .any(|frame| frame["event"]["type"] == "run_started")
    })
    .await?;
    if let Some(text) = check_live {
        let text_delta = |frame: &Value| {
            frame["event"]["type"] == "text_delta" && frame["event"]["delta"] == text
        };
        through(
            &mut recording,
            &mut frames,
            "the live reply's text",
            |frames| frames.iter().any(text_delta),
        )
        .await?;
        let live_id = frames
            .iter()
            .find(|frame| text_delta(frame))
            .and_then(|frame| frame["event"]["live_id"].as_str())
            .map(str::to_owned);
        // Pi announces blocks by live ID. The durable message start relates that
        // ID to the message ID the reader sees, after the streamed text arrives.
        let message_start = |frame: &Value| {
            frame["event"]["type"] == "message_started"
                && live_id
                    .as_deref()
                    .is_some_and(|id| frame["event"]["live_id"] == id)
        };
        if live_id.is_some() {
            through(
                &mut recording,
                &mut frames,
                "the live ID's durable message start",
                |frames| frames.iter().any(message_start),
            )
            .await?;
        }
        let page = completed_read(route, &frames).await?;
        let reply = assistant(&page, text)?;
        if live_id.is_some()
            && !frames
                .iter()
                .any(|frame| message_start(frame) && frame["event"]["mid"] == reply["mid"])
        {
            return Err(error("the live ID did not resolve to the assistant reply"));
        }
        let orders = reply["part_orders"]
            .as_array()
            .filter(|orders| !orders.is_empty())
            .ok_or_else(|| error("live reply has no part orders"))?;
        if !orders.iter().all(|part| {
            frames.iter().any(|frame| {
                let event = &frame["event"];
                event["type"] == "block_started"
                    && event["order"] == part["order"]
                    && match live_id.as_deref() {
                        Some(id) => event["live_id"] == id,
                        None => event["mid"] == reply["mid"],
                    }
            })
        }) {
            return Err(error(format!(
                "the live reply's orders were not announced: {reply}"
            )));
        }
        Ok(page)
    } else {
        completed_read(route, &frames).await
    }
}

fn assistant<'a>(page: &'a Value, text: &str) -> Result<&'a Value, HarnessError> {
    page["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|row| row["role"] == "assistant" && row["message"].to_string().contains(text))
        .ok_or_else(|| error(format!("no assistant reply with {text:?}: {page}")))
}

fn ordinal(row: &Value) -> Result<u64, HarnessError> {
    row["ordinal"]
        .as_u64()
        .ok_or_else(|| error("reply has no ordinal"))
}
