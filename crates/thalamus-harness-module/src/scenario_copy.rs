//! Operator-only copies of frozen histories on the shared OpenCode server.

use crate::sqlite_integer::read_u64;
use serde::Deserialize;
use serde_json::Value;

pub(crate) const OPERATION: &str = "scenario.copy";

pub(crate) fn copied_rows(database: &std::path::Path, session: &str) -> Result<(u64, u64), String> {
    let reader = crate::host_db::open_readonly(database).map_err(|error| error.to_string())?;
    reader
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT COUNT(*), COALESCE(MAX(seq), 0) FROM session_message WHERE session_id=?1",
                [session],
                |row| Ok((read_u64(row, 0)?, read_u64(row, 1)?)),
            )?)
        })
        .map_err(|error| error.to_string())
}

pub(crate) fn is_copy(body: &[u8]) -> bool {
    serde_json::from_slice::<Value>(body)
        .ok()
        .is_some_and(|body| body["method"] == OPERATION)
}

pub(crate) async fn serve(
    runner: Option<&crate::runner::Runner>,
    principal: Option<&subc_protocol::Principal>,
    scoped: bool,
    body: &[u8],
) -> Result<Value, (&'static str, String)> {
    crate::agent_streams::admit_operator(OPERATION, principal, scoped)?;
    #[derive(Deserialize)]
    struct Body {
        params: Request,
    }
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Request {
        session: String,
    }
    let request = serde_json::from_slice::<Body>(body)
        .map_err(|error| ("invalid_request", format!("{OPERATION}: {error}")))?
        .params;
    if request.session.is_empty() {
        return Err(("invalid_request", "session must not be empty".into()));
    }
    let runner = runner.ok_or_else(|| ("unavailable", "the runner is unavailable".into()))?;
    runner.copy_scenario(&request.session).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use subc_protocol::Principal;

    #[tokio::test]
    async fn scenario_copy_reuses_operator_admission() {
        let body = br#"{"method":"scenario.copy","params":{"session":"ses_frozen"}}"#;
        assert!(is_copy(body));
        assert!(!is_copy(br#"{"method":"session.send"}"#));
        let module = Principal::Reserved {
            module_id: "prefrontal-core".into(),
        };
        for (principal, scoped) in [
            (Some(&module), false),
            (None, false),
            (Some(&Principal::Direct), true),
        ] {
            assert_eq!(
                serve(None, principal, scoped, body).await.unwrap_err().0,
                "caller_forbidden"
            );
        }
        assert_eq!(
            serve(None, Some(&Principal::Direct), false, body)
                .await
                .unwrap_err()
                .0,
            "unavailable"
        );
    }

    #[tokio::test]
    async fn scenario_copy_rejects_invalid_requests() {
        for body in [
            r#"{"params":{}}"#,
            r#"{"params":{"session":""}}"#,
            r#"{"params":{"session":7}}"#,
            r#"{"params":{"session":"ses_a","source":"/export.json"}}"#,
            "not JSON",
        ] {
            assert_eq!(
                serve(None, Some(&Principal::Direct), false, body.as_bytes())
                    .await
                    .unwrap_err()
                    .0,
                "invalid_request"
            );
        }
    }

    #[test]
    fn scenario_copy_reads_actual_count_and_max_sequence() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("opencode.db");
        let db = rusqlite::Connection::open(&path).unwrap();
        db.execute_batch(
            "CREATE TABLE session_message(session_id TEXT, seq INTEGER);
            INSERT INTO session_message VALUES ('ses_copy',2),('ses_copy',19),('ses_other',99);",
        )
        .unwrap();
        drop(db);
        assert_eq!(copied_rows(&path, "ses_copy").unwrap(), (2, 19));
        assert_eq!(copied_rows(&path, "ses_empty").unwrap(), (0, 0));
    }
}
