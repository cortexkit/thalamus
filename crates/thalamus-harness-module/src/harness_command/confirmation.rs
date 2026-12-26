//! What a person reads when CortexKit couldn't ask whether it's them.
//!
//! The crate `subc-control` has sentences for some of these refusals
//! (`operator_prompt::refusal_sentence_in`). Those are parts of a sentence, made for a
//! program that goes on after them, and none is about the pause after a declined question. So
//! this command has whole ones of its own.

/// The sentence for a refusal's `detail`; `None` for a reason without one of its own.
pub(super) fn sentence(detail: Option<&serde_json::Value>) -> Option<String> {
    let detail = detail?;
    let sentence = match detail.get("reason")?.as_str()? {
        "operator_prompt_setup_required" => {
            "\"Verify it's you\" isn't set up on this computer. Run `ck setup operator-prompt`, then run this command again."
        }
        "root_user" => {
            "\"Verify it's you\" can't work while the CortexKit service runs as root. Run the service as your own user."
        }
        "no_presence" if cfg!(target_os = "linux") => {
            "Nothing here could ask whether it's you. Type the command yourself in a terminal, or at this computer's desktop."
        }
        "no_presence" => {
            "This computer can't show the \"Verify it's you\" prompt, for example because its screen is locked."
        }
        // No program can close the password window of Windows, so a question that ran out of
        // time stays there until the person closes it.
        "provider_stuck" => {
            "An earlier \"Verify it's you\" question is still open on this computer's screen, maybe behind another window. Close it there, then run this command again."
        }
        // The service doesn't ask again right after somebody said no.
        "backoff" => return Some(paused(detail.get("retry_after_ms").and_then(|ms| ms.as_u64()))),
        _ => return None,
    };
    Some(sentence.into())
}

fn paused(retry_after_ms: Option<u64>) -> String {
    let wait = match retry_after_ms.map(|ms| ms.div_ceil(1000).max(1)) {
        Some(1) => "one second".into(),
        Some(seconds @ ..=90) => format!("{seconds} seconds"),
        Some(seconds) => format!("{} minutes", seconds.div_ceil(60)),
        None => "a minute".into(),
    };
    format!(
        "You weren't asked this time: the last \"Verify it's you\" question was declined a moment ago, and CortexKit pauses before it asks again. Wait {wait}, then run this command again."
    )
}
