//! What a person reads when CortexKit couldn't ask whether it's them.
//!
//! The crate `subc-control` has these sentences for every CortexKit program, in its version
//! 0.52.11 as `operator_prompt::refusal_sentence_in`. That version needs a newer
//! `subc-protocol` than this workspace pins, so the sentences are written here until the pin
//! moves; the library then replaces this file.

/// The sentence for a refusal's `detail.reason`; `None` for a reason without one of its own.
pub(super) fn sentence(detail: Option<&serde_json::Value>) -> Option<&'static str> {
    Some(match detail?.get("reason")?.as_str()? {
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
        _ => return None,
    })
}
