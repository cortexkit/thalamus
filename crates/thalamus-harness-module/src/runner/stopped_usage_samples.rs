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

/// Write `row` as pretty JSON to `name` in `dir`, creating `dir` when it is missing.
pub(crate) fn write_sample(dir: impl AsRef<std::path::Path>, name: &str, row: &Value) {
    let dir = dir.as_ref();
    std::fs::create_dir_all(dir).unwrap();
    let text = serde_json::to_string_pretty(row).unwrap();
    std::fs::write(dir.join(name), format!("{text}\n")).unwrap();
}

/// The part numbers that `request` showed the model are the ones the module gives the same
/// parts in `entries`, a full `session.entries` page read after the request was answered.
#[track_caller]
pub(crate) fn assert_numbers_agree(request: &str, entries: &Value) {
    let shown: Vec<u64> = request
        .split('\u{a7}')
        .filter_map(|text| text.parse().ok())
        .collect();
    let given: Vec<u64> = entries["entries"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|entry| entry["parts"].as_array().into_iter().flatten())
        .filter_map(|part| part["tag"].as_u64())
        .collect();
    assert!(
        !shown.is_empty() && given.starts_with(&shown),
        "the request shows {shown:?}, the module gave {given:?}: {request}"
    );
    let wanted: Vec<u64> = (given[0]..given[0] + given.len() as u64).collect();
    assert_eq!(given, wanted, "a number is missing");
}

/// Record what a reader and the model get of a chat with a stopped reply on `harness`, one
/// file per page, when `THALAMUS_STOPPED_REPLY_SAMPLES` names a folder. `scratch` is the
/// test's own folder, whose name changes with every run.
pub(crate) fn record_stopped_reply(
    harness: &str,
    scratch: &std::path::Path,
    pages: &[(&str, &Value)],
) {
    let Some(dir) = std::env::var_os("THALAMUS_STOPPED_REPLY_SAMPLES") else {
        return;
    };
    for (name, page) in pages {
        // A harness also names its own folders after the path, with dashes.
        let path = scratch.to_string_lossy();
        let text = page
            .to_string()
            .replace(&*path, "/scratch")
            .replace(&path.replace('/', "-"), "-scratch");
        // A path inside the test's own folder names no person, also one through the `home`
        // that the harness has there. So those paths aren't searched for personal data.
        let outside: String = text
            .split("/scratch")
            .enumerate()
            .map(|(at, piece)| {
                let path = |c: char| c.is_alphanumeric() || "/._-".contains(c);
                if at == 0 {
                    piece
                } else {
                    piece.trim_start_matches(path)
                }
            })
            .collect();
        let found = crate::runner::tests::private(&outside);
        assert_eq!(found, None, "personal data in {harness}-{name}");
        let mut page: Value = serde_json::from_str(&text).unwrap();
        // Some frames of a subscription carry no event.
        if let Some(events) = page.as_array_mut() {
            events.retain(|event| !event.is_null());
        }
        write_sample(&dir, &format!("{harness}-{name}.json"), &page);
    }
}

/// The payer row the runner's intake makes of `report`, a row-less billing report (one
/// whose row kind is its own `request_kind`, such as `keep_warm`) sent for the host
/// session `native` of `harness`, read back whole from a fresh runner and payer store.
pub(crate) async fn intake_row(report: &Value, harness: &str, native: &str) -> Value {
    use crate::payer::report::{Read, Report};
    use crate::StoreAssembly;
    let Read::Billing(read) = Report::read(report) else {
        panic!("not a billing report: {report}");
    };
    let dir = tempfile::tempdir().unwrap();
    let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    let store = crate::runner::store::Store::open(db).unwrap();
    let payer = crate::payer::Payer::open(dir.path(), None).unwrap();
    *store.payer.write().unwrap() = Some(payer.clone());
    let session = serde_json::json!({
        "harness": harness, "session": "s", "host": {"native_id": native},
        "owner": {"principal": {"kind": "reserved", "module_id": "astrocyte-test"}},
    });
    store
        .write("sample", |tx| tx.put_session(&session, 1))
        .unwrap();
    store
        .write("sample", |tx| tx.take_billing(&read, 1_000, None))
        .unwrap();
    assert_eq!(store.payer_drain(&payer).unwrap(), 1);
    payer_row(&payer, &read.attempt_id, &read.request_kind).await
}
