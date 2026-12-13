use serde_json::Value;
use std::time::Duration;

/// A decided row copied from the payer store, including the raw `usage_json` column.
pub(crate) async fn payer_row(payer: &crate::payer::Payer, id: &str, kind: &str) -> Value {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let row = payer.store().with_read(|conn| {
                use rusqlite::OptionalExtension;
                conn.query_row(
                    "SELECT json_object('seq', seq, 'attempt_id', attempt_id, 'harness', harness,
                        'session', session, 'request_kind', request_kind, 'step_ref', step_ref,
                        'recorded_at_ms', recorded_at_ms, 'provider', provider, 'model', model,
                        'charge_basis', charge_basis, 'auth_selection', auth_selection,
                        'account_ref', account_ref, 'outcome', outcome, 'provider_request_id', provider_request_id,
                        'provider_response_id', provider_response_id, 'usage_json', usage_json,
                        'admission_id', admission_id, 'run_id', run_id, 'turn_id', turn_id)
                     FROM payer_record WHERE (attempt_id=?1 OR provider_response_id=?1) AND request_kind=?2",
                    [id, kind], |row| row.get::<_, String>(0),
                ).optional()
            }).unwrap();
            if let Some(row) = row {
                return serde_json::from_str(&row).unwrap();
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.unwrap_or_else(|_| panic!("the {kind} payer row for {id} did not settle"))
}
