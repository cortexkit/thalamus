//! Wire-request → compaction identity extraction.
//!
//! The compaction session KEY is the wire `X-Claude-Code-Session-Id` header.
//! Verified against Claude Code live: it is restart-stable (identical across a
//! fresh session, `claude -c`, and `claude --resume <id>`) and equals the name of
//! Claude Code's transcript JSONL file, so it identifies one conversation for its
//! whole life.
//!
//! `project_root` (the working directory) is only the SCOPE component — the
//! project a conversation belongs to — NOT the per-conversation key. Keying on
//! project_root alone would collide two Claude Code windows open on the same repo
//! (same directory, different conversations) onto one compaction state.
//!
//! The extracted `{session_id, project_root}` becomes the identity the proxy
//! stamps when it opens its downstream route to the compaction transform: the
//! session-id is the store key (aligned 1:1 with a conversation), the
//! project_root is the scope.

/// The header Claude Code stamps on every request in a conversation. Stable
/// across resume; equals the transcript filename.
pub const SESSION_ID_HEADER: &str = "x-claude-code-session-id";

/// The harness label stamped into BindIdentity for CC traffic.
pub const HARNESS_CLAUDE_CODE: &str = "claude-code";

/// The compaction identity extracted from an intercepted request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestIdentity {
    /// The wire session-id — the compaction KEY threaded into BindIdentity.session.
    pub session_id: String,
    /// The project root (working directory) — the SCOPE component. `None` when the
    /// system prompt did not carry a "Primary working directory" line (e.g. a
    /// title-generation sub-request), in which case the request is not a
    /// compaction candidate.
    pub project_root: Option<String>,
}

/// The maximum accepted session-id length. Claude Code's id is a 36-char UUID; the
/// bound is generous headroom while still rejecting an unbounded value that would be
/// used verbatim as a store key.
const MAX_SESSION_ID_LEN: usize = 128;

/// Extract the session-id from request headers. Header names are matched
/// case-insensitively (hyper lowercases, but callers may pass raw pairs).
///
/// The value becomes the LKG/mid store key, so it is VALIDATED, not trusted: a
/// well-formed id is a bounded run of `[A-Za-z0-9._-]` (covers CC's UUID and any
/// reasonable id). A value that is empty, over [`MAX_SESSION_ID_LEN`], or carries
/// other characters is rejected (`None`) rather than used as a key — an unvalidated
/// id from a crafted local request could otherwise poison another session's stored
/// state or inject unexpected bytes into a store key.
pub fn session_id_from_headers<'a, I>(headers: I) -> Option<String>
where
    I: IntoIterator<Item = (&'a str, &'a str)>,
{
    for (name, value) in headers {
        if name.eq_ignore_ascii_case(SESSION_ID_HEADER) {
            let trimmed = value.trim();
            if is_valid_session_id(trimmed) {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

/// A session-id is a non-empty, length-bounded run of unreserved id characters
/// (`[A-Za-z0-9._-]`). This is what CC sends (a UUID) and it keeps a crafted value
/// from injecting arbitrary bytes into a store key.
fn is_valid_session_id(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= MAX_SESSION_ID_LEN
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// Extract the project root from the decoded request body's system prompt.
///
/// Claude Code's system prompt carries a line `- Primary working directory: <path>`.
/// We scan the `system` blocks' text for it. This is a heuristic on CC's prompt
/// shape, so it is fallible by design: a request without the line (title-gen,
/// or a future prompt change) yields `None`, and the caller treats that request
/// as non-compactable rather than guessing.
pub fn project_root_from_system(body: &serde_json::Value) -> Option<String> {
    let system = body.get("system")?;
    let texts: Vec<&str> = match system {
        // The Messages API allows `system` as a plain string or an array of
        // content blocks; handle both.
        serde_json::Value::String(s) => vec![s.as_str()],
        serde_json::Value::Array(blocks) => blocks
            .iter()
            .filter_map(|b| b.get("text").and_then(|t| t.as_str()))
            .collect(),
        _ => return None,
    };
    for text in texts {
        if let Some(root) = scan_working_directory(text) {
            return Some(root);
        }
    }
    None
}

/// Find `Primary working directory: <path>` in a block of text, returning the
/// trimmed path.
fn scan_working_directory(text: &str) -> Option<String> {
    const MARKER: &str = "Primary working directory:";
    for line in text.lines() {
        if let Some(idx) = line.find(MARKER) {
            let after = line[idx + MARKER.len()..].trim();
            if !after.is_empty() {
                return Some(after.to_string());
            }
        }
    }
    None
}

/// Extract the full compaction identity from an intercepted request's headers and
/// decoded body. Returns `None` when there is no session-id (not a CC request we
/// can key), otherwise a [`RequestIdentity`] whose `project_root` may still be
/// `None` for non-compactable sub-requests.
pub fn extract_identity<'a, I>(headers: I, body: &serde_json::Value) -> Option<RequestIdentity>
where
    I: IntoIterator<Item = (&'a str, &'a str)>,
{
    let session_id = session_id_from_headers(headers)?;
    let project_root = project_root_from_system(body);
    Some(RequestIdentity {
        session_id,
        project_root,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn extracts_session_id_case_insensitively() {
        let headers = [("X-Claude-Code-Session-Id", "abc-123"), ("accept", "*/*")];
        assert_eq!(
            session_id_from_headers(headers),
            Some("abc-123".to_string())
        );
    }

    #[test]
    fn empty_session_id_is_none() {
        let headers = [("x-claude-code-session-id", "   ")];
        assert_eq!(session_id_from_headers(headers), None);
    }

    #[test]
    fn missing_session_id_is_none() {
        let headers = [("accept", "*/*")];
        assert_eq!(session_id_from_headers(headers), None);
    }

    #[test]
    fn real_cc_uuid_session_id_is_accepted() {
        let headers = [(
            "x-claude-code-session-id",
            "1b38334b-be45-480d-8673-4fcf7f36a77b",
        )];
        assert_eq!(
            session_id_from_headers(headers),
            Some("1b38334b-be45-480d-8673-4fcf7f36a77b".to_string())
        );
    }

    #[test]
    fn malformed_session_id_is_rejected() {
        // A store key must not carry path separators, spaces, or control bytes that a
        // crafted local request could use to collide or poison another session.
        for bad in [
            "../other-session",
            "a b c",
            "sess/../../etc",
            "sess\nid",
            "sess\u{0}id",
            "s;drop",
        ] {
            let headers = [("x-claude-code-session-id", bad)];
            assert_eq!(
                session_id_from_headers(headers),
                None,
                "malformed session id must be rejected: {bad:?}"
            );
        }
    }

    #[test]
    fn overlong_session_id_is_rejected() {
        let long = "a".repeat(MAX_SESSION_ID_LEN + 1);
        let headers = [("x-claude-code-session-id", long.as_str())];
        assert_eq!(session_id_from_headers(headers), None);
    }

    #[test]
    fn extracts_project_root_from_array_system() {
        let body = json!({
            "system": [
                { "type": "text", "text": "You are Claude." },
                { "type": "text", "text": "Env:\n- Primary working directory: /private/tmp/foo\n- Other: x" }
            ]
        });
        assert_eq!(
            project_root_from_system(&body),
            Some("/private/tmp/foo".to_string())
        );
    }

    #[test]
    fn extracts_project_root_from_string_system() {
        let body = json!({ "system": "- Primary working directory: /home/u/proj" });
        assert_eq!(
            project_root_from_system(&body),
            Some("/home/u/proj".to_string())
        );
    }

    #[test]
    fn no_working_directory_line_is_none() {
        let body = json!({ "system": [{ "type": "text", "text": "no cwd here" }] });
        assert_eq!(project_root_from_system(&body), None);
    }

    #[test]
    fn full_identity_extraction() {
        let headers = [("x-claude-code-session-id", "sess-9")];
        let body = json!({
            "system": [{ "type": "text", "text": "- Primary working directory: /w/p" }]
        });
        let id = extract_identity(headers, &body).unwrap();
        assert_eq!(id.session_id, "sess-9");
        assert_eq!(id.project_root, Some("/w/p".to_string()));
    }

    #[test]
    fn identity_without_session_id_is_none() {
        let body = json!({ "system": "- Primary working directory: /w/p" });
        assert!(extract_identity([("accept", "*/*")], &body).is_none());
    }

    #[test]
    fn identity_without_project_root_still_has_session() {
        // Title-gen sub-request: has session-id, no working-directory line.
        let headers = [("x-claude-code-session-id", "sess-title")];
        let body = json!({ "system": [{ "type": "text", "text": "Generate a title." }] });
        let id = extract_identity(headers, &body).unwrap();
        assert_eq!(id.session_id, "sess-title");
        assert_eq!(id.project_root, None);
    }
}
