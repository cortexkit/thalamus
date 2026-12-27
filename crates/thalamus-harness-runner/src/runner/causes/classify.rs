//! Classify the structured reasons the runner has already established. Error text and raw
//! provider responses are not facts that can appear in the cause values.
use super::{Content, FileKind, RunnerCause as C, Thing, Window};
use crate::runner::{Refusal, SendRecord};
use cortexkit_causes::Started;
use serde_json::Value;

fn name(value: &Value) -> Option<String> {
    let value = value.as_str()?;
    (!value.is_empty()
        && value.chars().count() <= cortexkit_causes::MAX_VALUE_TEXT_CHARS
        && !value.chars().any(char::is_control))
    .then(|| value.to_owned())
}

fn thing(value: &Value) -> Option<Thing> {
    name(value).map(Thing)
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
    refusal.with_cause(cause, Some(started))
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
    let program =
        || thing(&detail["subject"]["harness"]).or_else(|| harness.map(|id| Thing(id.into())));
    let status = error["status"].as_u64();
    let why = error["cause"].as_str().or_else(|| detail["cause"].as_str());
    let code = error["provider_code"].as_str()?;
    let cause = match code {
        "account_limit_exhausted" => C::PlanUsedUp {
            provider,
            until: count(&error["resets_at_ms"]),
            window: window(&error["limit_window"]),
        },
        "auth_required" | "provider.auth" if why == Some("key_refused") => {
            C::KeyRefused { provider }
        }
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
        "spend_limit_reached" if detail["card_id"].is_string() => C::SpendingApprovalPending,
        "spend_limit_reached" => C::SpendingLimit {
            until: detail["limit"]["reason"]
                .is_null()
                .then(|| count(&detail["limit"]["resets_at_ms"]))
                .flatten(),
        },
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
            folder: name(&detail["folder"])?,
        },
        "session_restoring" if detail["reason"] == "needs_owner" => C::ChatWithoutFonso,
        "invalid_params" if detail["problem"] == "workdir_missing" => C::FolderMissing {
            folder: name(&detail["path"])?,
        },
        "session_left" => C::ChatSwitched { program: None },
        "expired" | "session_released" => C::ChatDeleted,
        "needs_owner" => C::ChatWithoutFonso,
        "needs_folder" => C::FolderMissing {
            folder: name(&detail["folder"])?,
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
        Some((
            C::MessageNotDelivered {
                program: Some(Thing(program.into())),
            },
            Started::NO,
        ))
    } else if send.state == super::super::SendState::Expired {
        Some((C::MessageExpired, Started::NO))
    } else if send
        .delivered
        .as_ref()
        .is_some_and(|receipt| receipt.r#as == "unknown")
    {
        Some((C::MessageUncertain, Started::UNKNOWN))
    } else if send.send_awaits.as_ref().is_some_and(|wait| {
        wait.reason == Some(cortexkit_role_llm_runner::run::RunReason::AuthRequired)
    }) {
        let provider = send
            .model
            .as_ref()
            .map(|model| Thing(model.provider.clone()));
        Some((C::WaitsForSignIn { provider }, Started::NO))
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
