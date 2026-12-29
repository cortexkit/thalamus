//! Classify the structured reasons the runner has already established. Error text and raw
//! provider responses are not facts that can appear in the cause values.
use super::{RunnerCause as C, Thing};
use crate::runner::{Refusal, SendRecord};
use cortexkit_causes::Started;
use cortexkit_role_llm_runner::causes::{
    CauseFolder, ContentPolicy as Content, FileKind, PlanWindow as Window,
};
use cortexkit_role_llm_runner::errors::{run_error_classes, CAUSE_SWITCHED_OFF};
use serde_json::Value;

fn name(value: &Value) -> Option<String> {
    let value = value.as_str()?;
    (!value.is_empty()
        && value.chars().count() <= cortexkit_causes::MAX_VALUE_TEXT_CHARS
        && !value.chars().any(char::is_control))
    .then(|| value.to_owned())
}

fn thing(value: &Value) -> Option<Thing> {
    Thing::new(value.as_str()?).ok()
}

fn count(value: &Value) -> Option<u64> {
    value
        .as_u64()
        .filter(|n| *n <= cortexkit_causes::MAX_SAFE_INTEGER)
}

fn window(value: &Value) -> Option<Window> {
    Some(match value.as_str()? {
        "five_hour" | "5h" => Window::FiveHour,
        "seven_day" | "7d" => Window::SevenDay,
        "monthly" => Window::Monthly,
        _ => Window::Other,
    })
}

fn part(detail: &Value) -> Option<C> {
    let part = thing(&detail["provider"])?;
    Some(if detail["reason"] == "refused" {
        C::PartRefused { part }
    } else {
        C::PartNotAnswering { part }
    })
}

/// A used-up limit, or nothing: the owner of the budget also refuses for reasons in which the
/// limit may have room left, and "the limit is used up" would be wrong for those.
fn spending_limit(reason: Option<&str>, until: Option<u64>) -> Option<C> {
    let used_up = cortexkit_role_budget::RefuseReason::LimitReached;
    reason
        .is_none_or(|reason| reason == used_up.as_str())
        .then_some(C::SpendingLimit { until })
}

pub(super) fn wait_cause(wait: &Value, facts: &super::waits::Facts<'_>) -> Option<C> {
    let provider = || Thing::new(facts.provider?).ok();
    Some(match wait["reason"].as_str() {
        _ if facts.held => C::ChatOnHold,
        Some("agent_asleep" | "session_hold") => C::ChatOnHold,
        Some("account_limit") if facts.routing_refusal => C::WaitsForAccount,
        Some("account_limit") => C::WaitsForPlan {
            provider: provider(),
            until: facts.reset,
        },
        Some("auth_required") if wait["person"]["cause"] == "key_refused" => C::KeyRefused {
            provider: provider(),
        },
        Some("auth_required") => C::WaitsForSignIn {
            provider: provider(),
        },
        Some("concurrency_full") => C::WaitsForPlace,
        Some("account_selection_unavailable") => C::PartNotAnswering {
            part: Thing::new(facts.part?).ok()?,
        },
        Some("rate_limited" | "server_busy") => C::ProviderBusy {
            provider: provider(),
        },
        Some("provider_retry") => run_cause(facts.attempt_error?, None, None)?,
        Some("restart" | "runner_restart") => C::Restarting,
        Some("spend_check") => C::SpendingCheckAway,
        Some("spending_unsettled") => C::SpendingUnsettled,
        Some("spend_limit") => {
            let limit = facts.spending?;
            if limit.card_id.is_some() {
                C::SpendingApprovalPending
            } else {
                spending_limit(
                    limit.limit.reason.as_ref().map(|reason| reason.as_str()),
                    Some(limit.limit.resets_at_ms),
                )?
            }
        }
        _ => return None,
    })
}

pub(in crate::runner) fn send_refusal(refusal: Refusal, program: &str) -> Refusal {
    // `model_list_waits` requires a recorded automatic retry; `model_list_changed`
    // requires an ended turn. A refused send has neither.
    if !super::enabled()
        || refusal
            .causes
            .as_ref()
            .is_some_and(|entries| entries.own.is_some())
        || refusal.code == "catalog_withdrawn"
    {
        return refusal;
    }
    let detail = refusal.detail.as_ref().unwrap_or(&Value::Null);
    let error = serde_json::json!({"provider_code": refusal.code, "cause":detail["cause"], "detail": detail});
    let Some(cause) = run_cause(&error, None, Some(program)) else {
        return refusal;
    };
    // At this boundary a refusal can come from intake or a replay. Only a site with
    // evidence about the attempted send may replace Unknown with No.
    let started = refusal
        .causes
        .as_ref()
        .and_then(|entries| entries.proof.clone())
        .unwrap_or_else(|| Started::UNKNOWN.into());
    let mut refusal = refusal.with_cause(cause, Some(started));
    if let Some(tls) = connection_cause(&error) {
        refusal
            .causes
            .as_mut()
            .unwrap()
            .origin
            .insert(0, tls.to_json_value());
    }
    refusal
}

pub(super) fn connection_cause(error: &Value) -> Option<cortexkit_causes::Cause> {
    use cortexkit_tls::Fault;
    let fault = match error["provider_code"].as_str()? {
        "tls_expired" => Fault::Expired,
        "tls_untrusted" => Fault::Untrusted,
        "tls_wrong_host" => Fault::WrongHost,
        "proxy_wants_sign_in" => Fault::ProxyWantsSignIn,
        "proxy_refused" => Fault::ProxyRefused,
        "proxy_unreachable" => Fault::ProxyUnreachable,
        _ => return None,
    };
    Some(fault.cause(error["detail"]["host"].as_str()))
}

/// A missing route alone says nothing about effort. Match the entire local
/// rejection against the failed run, never the chat's current selection.
pub(super) fn effort_refusal(
    error: &Value,
    selected: &Value,
    harness: Option<&str>,
) -> Option<cortexkit_causes::Cause> {
    use cortexkit_causes::{Cause, Group, Value as Fact};
    let program = harness?;
    if program != crate::runner::host::OPENCODE2
        || error["provider_code"] != "provider.no-route"
        || error["class"] != "permanent"
        || !error["status"].is_null()
        || error.pointer("/detail/causes").is_some()
    {
        return None;
    }
    let provider = name(&selected["provider"])?;
    let model = name(&selected["model"])?;
    let effort = name(&selected["variant"])?;
    if error["message"] != format!("Variant unavailable for {provider}/{model}: {effort}") {
        return None;
    }
    let cause = Cause::new("effort_unavailable", Group::SETTINGS)
        .with_module("thalamus-harness")
        .with_value("program", Fact::thing(program))
        .with_value("provider", Fact::thing(provider))
        .with_value("model", Fact::thing(model))
        .with_value("effort", Fact::name(effort));
    cause.check().ok()?;
    Some(cause)
}

pub(in crate::runner) fn run_cause(
    error: &Value,
    chosen: Option<&Value>,
    harness: Option<&str>,
) -> Option<C> {
    let detail = &error["detail"];
    let provider = thing(&error["provider"])
        .or_else(|| thing(&detail["provider"]))
        .or_else(|| thing(&chosen?["provider"]));
    let model = || thing(&detail["model"]).or_else(|| thing(&chosen?["model"]));
    let program = || thing(&detail["subject"]["harness"]).or_else(|| Thing::new(harness?).ok());
    let status = error["status"].as_u64();
    let why = error["cause"].as_str().or_else(|| detail["cause"].as_str());
    let code = match error["class"].as_str() {
        // The runner's own word for a run that no program took. Its code says nothing.
        Some(run_error_classes::HOST_UNAVAILABLE) if why == Some(CAUSE_SWITCHED_OFF) => {
            CAUSE_SWITCHED_OFF
        }
        _ => error["provider_code"].as_str()?,
    };
    let cause = match code {
        "account_limit_exhausted" => C::PlanUsedUp {
            provider,
            until: count(&error["resets_at_ms"]),
            window: window(&error["limit_window"]),
        },
        "auth_required" | "provider.auth" if why == Some("key_refused") => {
            C::KeyRefused { provider }
        }
        // Not a matter of signing in, and the common list has no word for it yet. Routing's own
        // entry says it.
        "auth_required" if why == Some(crate::routing::KEYS_WITHHELD) => return None,
        "auth_required" | "provider.auth" => C::SignInEnded { provider },
        "provider_not_signed_in" => C::NoSignIn {
            provider: provider?,
        },
        "model_unknown" => C::ModelMissing {
            model: model()?,
            provider,
        },
        "model_retired" => C::ModelRetired {
            model: model()?,
            provider,
        },
        "billing_exhausted" | "insufficient_quota" => C::CreditUsedUp { provider },
        "access_terminated_error" => C::AccessEnded { provider },
        "concurrency_full" => C::PlacesTaken,
        "account_selection_refused" => C::NoAccountYet,
        "account_selection_final" if why == Some("spending_placement_changed") => {
            C::SpendingPlacementChanged
        }
        "account_selection_final" | "routing_decision_refused" => C::NoAccountFits { provider },
        // No word for a wait that ended because the check stayed away: `SpendingCheckAway`
        // says that it's tried again by itself.
        "spending_unsettled" => C::SpendingUnsettled,
        "spend_limit_reached" if detail["card_id"].is_string() => C::SpendingApprovalPending,
        "spend_limit_reached" => spending_limit(
            detail["limit"]["reason"].as_str(),
            count(&detail["limit"]["resets_at_ms"]),
        )?,
        // A terminal refusal is not a recorded wait, even when a later send can go through.
        "catalog_withdrawn" => C::ModelListChanged,
        "overloaded" | "overloaded_error" => C::ProviderBusy { provider },
        "provider_error"
        | "provider.rate-limit"
        | "provider.internal"
        | "provider.invalid-request" => match (
            status,
            error["provider_detail_code"].as_str(),
            error["class"].as_str(),
        ) {
            (_, Some("key_refused"), _) => C::KeyRefused { provider },
            (_, _, Some("auth_required")) => C::SignInEnded { provider },
            (Some(429 | 529), _, _) | (_, Some("overloaded" | "overloaded_error"), _) => {
                C::ProviderBusy { provider }
            }
            (Some(500..=599), _, _) => C::ProviderHasAFault { provider },
            (Some(400..=499), _, _) => C::ProviderRefused { provider },
            (None, Some("provider.transport"), _) => C::ProviderUnreachable { provider },
            _ => return None,
        },
        "response_deadline" | "reasoning_deadline" => C::ProviderSilent { provider },
        "provider.transport" => C::ProviderUnreachable { provider },
        "content_filter" | "cyber_policy" | "bio_policy" | "misalignment_policy_violation" => {
            C::ContentRefused {
                provider,
                about: Some(match code {
                    "cyber_policy" => Content::Security,
                    "bio_policy" => Content::Biology,
                    "content_filter" => error["message"]
                        .as_str()
                        .and_then(crate::neutral::content_refusal::parse)
                        .unwrap_or(Content::Other),
                    _ => Content::Other,
                }),
            }
        }
        "tls_expired"
        | "tls_untrusted"
        | "tls_wrong_host"
        | "proxy_wants_sign_in"
        | "proxy_refused"
        | "proxy_unreachable" => C::ProviderUnreachable { provider },
        "context_overflow" => C::ChatTooLong { model: model() },
        "context_ceiling" => C::ChatAtItsCeiling,
        "output_limit" | "output_ceiling" | "output_limit_reached" => {
            C::AnswerTooLong { model: model() }
        }
        "media_limit_exceeded" => C::TooMuchAttached {
            limit: count(&detail["limit"]),
        },
        "too_large" => C::MessageTooLong {
            limit: count(&detail["limit"]),
        },
        "media_too_large" => C::FileTooLarge {
            size: count(&detail["size"]),
            limit: count(&detail["limit"]),
        },
        "attachment_unreadable" => C::FileUnreadable,
        "media_kind_unsupported" | "unsupported_media" | "media_unsupported" => {
            C::FileKindNotRead {
                model: model(),
                kind: detail["mime"].as_str().map(|mime| {
                    match mime.split('/').next().unwrap_or_default() {
                        "image" => FileKind::Picture,
                        "audio" => FileKind::Sound,
                        "video" => FileKind::Video,
                        _ if mime == "application/pdf" => FileKind::Pdf,
                        _ => FileKind::Other,
                    }
                }),
            }
        }
        "session_moving" => C::ChatMoving,
        "session_held_elsewhere" => C::ChatElsewhere {
            place: thing(&detail["holder"]),
        },
        "session_restoring" if detail["reason"] == "needs_folder" => C::FolderMissing {
            folder: CauseFolder::new(detail["folder"].as_str()?).ok()?,
        },
        "session_restoring" if detail["reason"] == "needs_owner" => C::ChatWithoutFonso,
        "invalid_params" if detail["problem"] == "workdir_missing" => C::FolderMissing {
            folder: CauseFolder::new(detail["path"].as_str()?).ok()?,
        },
        "session_left" => C::ChatSwitched { program: None },
        "expired" => C::ChatDeleted,
        "needs_owner" => C::ChatWithoutFonso,
        "needs_folder" => C::FolderMissing {
            folder: CauseFolder::new(detail["folder"].as_str()?).ok()?,
        },
        "send_retracted" => C::MessageWithdrawn,
        "send_already_started" | "send_not_retractable" => C::MessageAlreadyStarted,
        "outcome_unknown" => C::MessageUncertain,
        "harness_not_installed" => C::ProgramNotThere {
            program: program()?,
        },
        "switched_off" => C::ProgramOff {
            program: program()?,
        },
        "harness_broken" if why == Some("switched_off") => C::ProgramOff {
            program: program()?,
        },
        "harness_broken" | "host_unavailable" | "host_relaunch_failed" => C::ProgramBroken {
            program: program()?,
        },
        "host_policy_refused" => C::ProgramNotAllowed {
            program: program()?,
        },
        "host_exited" | "holder_lost" | "keeper_lost" | "host_gone_at_start" => {
            C::ProgramEnded { program: program() }
        }
        "fetch_unavailable" | "pre_user_unavailable" => return part(detail),
        "compaction_unavailable" => C::MemoryUnavailable,
        "restart_expired" | "restart_loop" => C::CutByRestart,
        "tool_loop" => C::RepeatsItself {
            tool: name(&detail["tool"]),
        },
        "max_steps_reached" | "max_steps" | "step_limit" => C::StepsUsedUp {
            limit: count(&detail["limit"]),
        },
        "budget_exhausted" => C::TimeUsedUp,
        "stop_all_turn_not_ended" => C::StopNotFinished {
            chats: count(&detail["chats"]),
        },
        "stop_all_superseded" => C::StopTooOld,
        "scope_ended" => C::WorkEnded,
        "host_refused" => match why? {
            "attachment_unreadable" => C::FileUnreadable,
            "host_policy_refused" => C::ProgramNotAllowed {
                program: program()?,
            },
            "host_configuration_invalid" | "host_version_unsupported" => C::ProgramBroken {
                program: program()?,
            },
            _ => return None,
        },
        "step_refused" if error["reason"] != "step_refused" => {
            return run_cause(
                &serde_json::json!({ "provider_code": error["reason"] }),
                chosen,
                harness,
            )
        }
        _ => return None,
    };
    Some(cause)
}

pub(in crate::runner) fn send_outcome(
    send: &SendRecord,
    run: Option<&super::super::RunRecord>,
    program: &str,
    mut reply: Value,
) -> Value {
    if !super::enabled() {
        return reply;
    }
    let outcome = if let Some(not_delivered) = &send.not_delivered {
        if not_delivered.reason == "spend_limit_reached"
            || run
                .and_then(|run| run.error.as_ref())
                .is_some_and(|error| error["provider_code"] == "spend_limit_reached")
        {
            return reply;
        }
        let finer = run
            .and_then(|run| run.error.as_ref())
            .and_then(|error| error.pointer("/detail/causes"));
        if let Some(causes) = finer {
            let mut causes = causes.clone();
            if causes[0]["module"] == "llm-runner" {
                causes[0]["started"] = Started::NO.into();
            }
            reply["causes"] = causes;
            return reply;
        }
        let off = run
            .and_then(|run| run.error.as_ref())
            .filter(|error| error["cause"] == CAUSE_SWITCHED_OFF)
            .and_then(|error| run_cause(error, None, Some(program)));
        let not_delivered = || C::MessageNotDelivered {
            program: Thing::new(program).ok(),
        };
        Some((off.unwrap_or_else(not_delivered), Started::NO))
    } else if send.state == super::super::SendState::Expired {
        Some((C::MessageExpired, Started::NO))
    } else if send
        .delivered
        .as_ref()
        .is_some_and(|receipt| receipt.r#as == "unknown")
    {
        Some((C::MessageUncertain, Started::UNKNOWN))
    } else {
        None
    };
    if let Some(causes) =
        outcome.and_then(|(cause, started)| super::Entries::new(cause, Some(started.into())).json())
    {
        reply["causes"] = causes;
    }
    reply
}
