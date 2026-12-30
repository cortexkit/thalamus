//! Versions up to 0.1.4 served a hosted Pi's call under the runner's name for the session, while
//! the tool's provider had been given the journal's. A reader that keeps what the provider wrote
//! about a call, such as a message that the agent sent with a tool, never found it. Calls now
//! have the provider's key everywhere ([`crate::runner::call_identity::CallKeys::pi`]). This
//! renames the few stored facts that hold a served key, once per store
//! ([`super::display_rules`], rule 9).
use super::{decode, encode, params, Error, Store, Tx};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// For each hosted Pi session, the runner's name for it and the name in Pi's journal, where the
/// two differ.
pub(super) struct Names(BTreeMap<String, String>);

impl Names {
    /// `key` as its provider knows it, when a version up to 0.1.4 served it.
    fn renamed(&self, key: &str) -> Option<String> {
        let (session, rest) = key.split_once('/')?;
        Some(format!("{}/{rest}", self.0.get(session)?))
    }

    /// Rename the `call_key`s in `facts` that carry the runner's name, and answer whether any did.
    fn rename(&self, facts: &mut Value) -> bool {
        let mut changed = false;
        match facts {
            Value::Object(members) => {
                for (name, value) in members {
                    let new = (name == "call_key")
                        .then(|| self.renamed(value.as_str()?))
                        .flatten();
                    match new {
                        Some(new) => {
                            *value = new.into();
                            changed = true;
                        }
                        None => changed |= self.rename(value),
                    }
                }
            }
            Value::Array(items) => {
                for item in items {
                    changed |= self.rename(item);
                }
            }
            _ => {}
        }
        changed
    }
}

impl Store {
    /// Rename the calls of this store's hosted Pi sessions, also those that a session took to
    /// another harness. Returns the sessions whose messages are shown differently now. A chat
    /// that has left keeps the old names in its copy here, which nobody reads.
    pub(super) fn rename_pi_calls(&self) -> Result<BTreeSet<String>, Error> {
        let sessions: Vec<(String, String, String)> = self.db.with_read(|c| {
            c.prepare(
                "SELECT session_ref, json_extract(record,'$.session'),
                        json_extract(record,'$.content.session')
                 FROM harness_runner_session
                 WHERE json_extract(record,'$.harness') = ?1
                   AND json_extract(record,'$.content.session')
                       <> json_extract(record,'$.session')",
            )?
            .query_map([crate::runner::host::PI], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })?
            .collect()
        })?;
        let mut changed = BTreeSet::new();
        if sessions.is_empty() {
            return Ok(changed);
        }
        let mut names = Names(BTreeMap::new());
        for (reference, runner, journal) in sessions {
            names.0.insert(runner, journal);
            changed.insert(reference);
        }
        changed.retain(|reference| {
            let renamed = self.change_at_open(reference, |tx| tx.rename_output_refs(&names));
            renamed.is_some()
        });
        let brought: Vec<(String, String, String, String)> = self.db.with_read(|c| {
            c.prepare(
                "SELECT session_ref, kind, id, facts FROM harness_runner_imported_display
                 WHERE instr(facts, '\"call_key\"') > 0",
            )?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
            .collect()
        })?;
        for (reference, kind, id, facts) in brought {
            let Ok(mut facts) = serde_json::from_str(&facts) else {
                continue;
            };
            if names.rename(&mut facts) {
                let renamed = self.change_at_open(&reference, |tx| {
                    tx.tx.execute(
                        "UPDATE harness_runner_imported_display SET facts=?4
                         WHERE session_ref=?1 AND kind=?2 AND id=?3",
                        params![tx.session_ref, kind, id, encode(&facts)?],
                    )
                });
                if renamed.is_some() {
                    changed.insert(reference);
                }
            }
        }
        Ok(changed)
    }
}

impl Tx<'_> {
    /// The output references of a reply are stored under the key of the call that names them,
    /// and each names the key of the call whose output it is.
    fn rename_output_refs(&self, names: &Names) -> rusqlite::Result<()> {
        use cortexkit_role_llm_runner::output_refs::{records_digest, Descriptor, Record};
        let sets: Vec<(String, String, String)> = self
            .tx
            .prepare(
                "SELECT set_id, descriptor, records FROM harness_runner_output_ref_set
                 WHERE session_ref=?1",
            )?
            .query_map([self.session_ref], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })?
            .collect::<rusqlite::Result<_>>()?;
        let new = |key: &mut Option<String>| {
            let renamed = key.as_deref().and_then(|key| names.renamed(key));
            let changed = renamed.is_some();
            if changed {
                *key = renamed;
            }
            changed
        };
        for (set_id, descriptor, records) in sets {
            let mut descriptor: Descriptor = decode(&descriptor)?;
            let mut records: Vec<Record> = decode(&records)?;
            let mut changed = new(&mut descriptor.call_key);
            for record in &mut records {
                changed |= new(&mut record.call_key);
            }
            if !changed {
                continue;
            }
            descriptor.digest = records_digest(&records);
            self.tx.execute(
                "UPDATE harness_runner_output_ref_set SET call_key=?3, descriptor=?4, records=?5
                 WHERE session_ref=?1 AND set_id=?2",
                params![
                    self.session_ref,
                    set_id,
                    descriptor.call_key.as_deref().unwrap_or(""),
                    encode(&descriptor)?,
                    encode(&records)?
                ],
            )?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::StoreAssembly;
    use cortexkit_role_llm_runner::output_refs::{records_digest, Descriptor, Record};
    use serde_json::json;

    /// A chat that has left stays frozen for good. It once kept the module from starting.
    #[test]
    fn a_chat_that_has_left_is_left_out_and_holds_up_no_start() {
        let dir = tempfile::tempdir().unwrap();
        let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
        let record = |name: &str| {
            json!({"lineage": format!("lin_{name}"), "session": name, "harness": "pi",
                "content": {"harness": "pi", "session": "journal", "file": "chat.jsonl"},
                "expired_at": null})
        };
        let names = ["ses_a_here", "ses_b_left", "ses_c_here"];
        let store = Store::open(db.clone()).unwrap();
        for name in names {
            store
                .write(name, |tx| tx.put_session(&record(name), 1))
                .unwrap();
        }
        db.with_conn_fenced(|tx| {
            tx.execute_batch(
                "UPDATE harness_runner_display_rules SET applied=8;
                 INSERT INTO runner_move_cut VALUES ('cut','[]','none');
                 INSERT INTO runner_move_freeze VALUES ('ses_b_left','cut','ses_b_left','journal');",
            )
        })
        .unwrap();
        drop(store);
        let store = Store::open(db).unwrap();
        assert!(store.write("ses_b_left", |_| Ok(())).is_err());
        let versions = || {
            names.map(|name| {
                let record = store.read(name, |tx| tx.session::<Value>()).unwrap();
                record.unwrap()["history_version"].as_u64().unwrap()
            })
        };
        let before = versions();
        assert_eq!(store.raise_history_for_display_rules(2).unwrap(), 2);
        assert_eq!(versions(), [before[0] + 1, before[1], before[2] + 1]);
        assert_eq!(store.raise_history_for_display_rules(3).unwrap(), 0);
    }

    #[test]
    fn older_pi_calls_get_their_providers_key_once() {
        let dir = tempfile::tempdir().unwrap();
        let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
        db.with_conn_fenced(|tx| {
            tx.execute("UPDATE harness_runner_display_rules SET applied=8", [])
        })
        .unwrap();
        let store = Store::open(db).unwrap();
        let session = |name: &str, harness: &str, journal: Option<&str>| {
            json!({"lineage": format!("lin_{name}"), "session": name, "harness": harness,
                "content": journal.map(|id| json!({"harness": "pi", "session": id, "file": "chat.jsonl"})),
                "expired_at": null})
        };
        for (name, harness, journal) in [
            ("ses_pi", "pi", Some("journal")),
            // A chat that Pi itself has named needs nothing.
            ("own", "pi", Some("own")),
            // The first chat's messages went on here.
            ("ses_later", "opencode2", None),
            ("ses_other", "opencode2", None),
        ] {
            store
                .write(name, |tx| {
                    tx.put_session(&session(name, harness, journal), 1)
                })
                .unwrap();
        }
        let reference = |key: &str| {
            let mut record = Record::unresolved("ref", None, "gone");
            record.call_key = Some(key.into());
            record
        };
        let records = [reference("ses_pi/a/call_1"), reference("msg/other")];
        let mut set = Descriptor::new("set".to_owned(), "b", "rich-ui/1", &records);
        set.call_key = Some("ses_pi/b/call_2".into());
        store
            .write("ses_pi", |tx| {
                tx.tx.execute(
                    "INSERT INTO harness_runner_output_ref_set VALUES (?1,?2,?3,?4,?5,?6)",
                    params![
                        "ses_pi",
                        set.set_id,
                        "b",
                        set.call_key,
                        encode(&set)?,
                        encode(&records)?
                    ],
                )
            })
            .unwrap();
        let brought = |key: &str| {
            json!([{"call": {"tool_call_id": "call_1", "call_key": key},
                    "time": {"tool_call_id": "call_1", "call_key": key}},
                   {"call": {"tool_call_id": "call_1", "call_key": key}}])
        };
        for (session, id, key) in [
            ("ses_later", "m1", "ses_pi/a/call_1"),
            ("ses_other", "m1", "msg_a/call_1"),
        ] {
            store
                .write(session, |tx| {
                    tx.tx.execute(
                        "INSERT INTO harness_runner_imported_display VALUES (?1,'calls',?2,?3)",
                        params![session, id, encode(&brought(key))?],
                    )
                })
                .unwrap();
        }
        let version = |session: &str| {
            let record = store.read(session, |tx| tx.session::<Value>()).unwrap();
            record.unwrap()["history_version"].as_u64().unwrap()
        };
        let versions = || ["ses_pi", "own", "ses_later", "ses_other"].map(version);
        let before = versions();

        assert_eq!(store.raise_history_for_display_rules(2).unwrap(), 2);
        let raised = versions();
        assert_eq!(
            raised,
            [before[0] + 1, before[1], before[2] + 1, before[3]],
            "readers look again where a key changed, and nowhere else"
        );
        let (sets, records) = store
            .read("ses_pi", |tx| {
                Ok((
                    tx.output_ref_descriptors("b")?,
                    tx.output_ref_records("set")?,
                ))
            })
            .unwrap();
        let records = records.unwrap();
        assert_eq!(sets[0].call_key.as_deref(), Some("journal/b/call_2"));
        assert_eq!(records[0].call_key.as_deref(), Some("journal/a/call_1"));
        assert_eq!(records[1].call_key.as_deref(), Some("msg/other"));
        assert_eq!(sets[0].digest, records_digest(&records));
        let kept = |session: &str| {
            store
                .read(session, |tx| {
                    tx.tx.query_row(
                        "SELECT facts FROM harness_runner_imported_display WHERE session_ref=?1",
                        [session],
                        |r| decode::<Value>(&r.get::<_, String>(0)?),
                    )
                })
                .unwrap()
        };
        assert_eq!(kept("ses_later"), brought("journal/a/call_1"));
        assert_eq!(kept("ses_other"), brought("msg_a/call_1"));
        assert_eq!(store.raise_history_for_display_rules(3).unwrap(), 0);
        assert_eq!(versions(), raised);
    }
}
