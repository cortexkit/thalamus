//! Legacy fold-boundary hook cuts and their durable MID migration chain.
//!
//! These records remain readable for existing MID stores. The module's
//! Claude Code step lane serves new compaction requests through [`crate::hook_cut`],
//! which installs an exact frozen replacement instead of choosing a fold-boundary cut.
//!
//! The durable cut record ([`CutRecord`]) has its own migration namespace so a binary
//! that predates it ignores it instead of refusing the store. A record is `issued` when
//! a cut is recorded and `applied` once a request arrives carrying the boundary and the
//! expected kept tail. The MID store consults it when resolving a pass (see
//! [`crate::MidStore::resolve_and_assign_fps_cut_aware`]).

use cortexkit_store::Migration;
use rusqlite::{params, Connection};

use crate::mid::assign::mid_for_ordinal;

/// The migration namespace for cut records.
///
/// A namespace of its own rather than a new version of the MID chain: a binary refuses a
/// MID schema newer than it knows, so adding a MID version would make rolling back to the
/// previous binary fail to open the store at all. Unknown namespaces are ignored by older
/// binaries, which then simply never strip a boundary.
pub const HOOK_CUT_NAMESPACE: &str = "hook_cut";

pub(crate) const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "
        CREATE TABLE hook_cut_record (
            conversation_key        TEXT NOT NULL,
            cut_seq                 INTEGER NOT NULL,
            state                   TEXT NOT NULL,
            boundary_text           TEXT NOT NULL,
            folded_through_ordinal  INTEGER NOT NULL,
            kept_start_index        INTEGER NOT NULL,
            kept_start_ordinal      INTEGER NOT NULL,
            row_version             INTEGER NOT NULL,
            created_at_ms           INTEGER NOT NULL,
            updated_at_ms           INTEGER NOT NULL,
            PRIMARY KEY (conversation_key, cut_seq)
        );
    ",
}];

/// The highest `hook_cut` migration version this build applies.
pub fn highest_migration_version() -> u32 {
    MIGRATIONS.iter().map(|m| m.version).max().unwrap_or(0)
}

/// Where a cut is in its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CutState {
    /// The gateway answered the hook with this cut; no request carrying it has arrived.
    Issued,
    /// A request arrived carrying the boundary and the kept tail, and the pins were
    /// re-based onto the post-cut array.
    Applied,
}

impl CutState {
    fn as_str(self) -> &'static str {
        match self {
            CutState::Issued => "issued",
            CutState::Applied => "applied",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value {
            "issued" => Some(CutState::Issued),
            "applied" => Some(CutState::Applied),
            _ => None,
        }
    }
}

/// One cut, as recorded for a conversation key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CutRecord {
    /// Increases by one per cut issued for the key; the newest record has the highest.
    pub cut_seq: u64,
    pub state: CutState,
    /// The exact text of the boundary message the gateway told the hook to put first.
    /// These bytes are how a later request is recognised as carrying this cut.
    pub boundary_text: String,
    /// The ordinal of the last message the cut removed. Its MID is sent to Magic Context
    /// as `folded_through` on every pass after the cut.
    pub folded_through_ordinal: u64,
    /// The position in the pinned array (as of the cut) where the kept tail starts.
    pub kept_start_index: usize,
    /// The ordinal pinned at `kept_start_index` when the cut was issued. Checked again at
    /// application, so a pass that rewrote the pins in between cannot be mistaken for the
    /// array the cut was computed against.
    pub kept_start_ordinal: u64,
    /// Magic Context's pass row version that served the boundary the cut was taken from.
    pub row_version: u64,
}

impl CutRecord {
    /// The MID sent to Magic Context as `folded_through`.
    pub fn folded_through_mid(&self) -> String {
        mid_for_ordinal(self.folded_through_ordinal)
    }
}

/// The boundary message text for a cut.
///
/// Plain text, because a hook cannot attach metadata to a message. It names the cut and
/// the last message folded, which also makes every cut's text distinct: the text is the
/// only thing that identifies a request as carrying this particular cut. The model never
/// reads it, since Magic Context's rendered array replaces everything before the kept tail.
pub fn boundary_text(cut_seq: u64, folded_through_mid: &str) -> String {
    format!(
        "[Thalamus compaction cut {cut_seq}] The conversation before this point, through \
         message {folded_through_mid}, is held in Magic Context's history and is not repeated here."
    )
}

pub(crate) fn load_records(conn: &Connection, key: &str) -> rusqlite::Result<Vec<CutRecord>> {
    let mut statement = conn.prepare(
        "SELECT cut_seq, state, boundary_text, folded_through_ordinal, kept_start_index, \
                kept_start_ordinal, row_version \
         FROM hook_cut_record WHERE conversation_key = ?1 ORDER BY cut_seq ASC",
    )?;
    let rows = statement.query_map(params![key], |row| {
        let state: String = row.get(1)?;
        let state = CutState::parse(&state).ok_or_else(|| {
            rusqlite::Error::FromSqlConversionFailure(
                1,
                rusqlite::types::Type::Text,
                Box::new(std::io::Error::other(format!(
                    "unknown cut state {state:?}"
                ))),
            )
        })?;
        Ok(CutRecord {
            cut_seq: row.get::<_, i64>(0)? as u64,
            state,
            boundary_text: row.get(2)?,
            folded_through_ordinal: row.get::<_, i64>(3)? as u64,
            kept_start_index: row.get::<_, i64>(4)? as usize,
            kept_start_ordinal: row.get::<_, i64>(5)? as u64,
            row_version: row.get::<_, i64>(6)? as u64,
        })
    })?;
    rows.collect()
}

/// Record a newly issued cut, replacing any earlier cut that was issued and never applied.
///
/// Applied records stay: until the new cut is applied, requests still carry the previous
/// boundary and must keep having it stripped.
pub(crate) fn insert_issued(
    conn: &Connection,
    key: &str,
    record: &CutRecord,
    now_ms: i64,
) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM hook_cut_record WHERE conversation_key = ?1 AND state = 'issued'",
        params![key],
    )?;
    conn.execute(
        "INSERT INTO hook_cut_record (conversation_key, cut_seq, state, boundary_text, \
            folded_through_ordinal, kept_start_index, kept_start_ordinal, row_version, \
            created_at_ms, updated_at_ms) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?9)",
        params![
            key,
            record.cut_seq as i64,
            record.state.as_str(),
            record.boundary_text,
            record.folded_through_ordinal as i64,
            record.kept_start_index as i64,
            record.kept_start_ordinal as i64,
            record.row_version as i64,
            now_ms,
        ],
    )?;
    Ok(())
}

/// Mark a cut applied and retire every older record, which no request can carry again.
pub(crate) fn mark_applied(
    conn: &Connection,
    key: &str,
    cut_seq: u64,
    now_ms: i64,
) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE hook_cut_record SET state = 'applied', updated_at_ms = ?3 \
         WHERE conversation_key = ?1 AND cut_seq = ?2",
        params![key, cut_seq as i64, now_ms],
    )?;
    conn.execute(
        "DELETE FROM hook_cut_record WHERE conversation_key = ?1 AND cut_seq < ?2",
        params![key, cut_seq as i64],
    )?;
    Ok(())
}

/// What a pass's first message means for the cut records of its conversation key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LeadingCut {
    /// The first message is not a boundary this key knows: resolve as usual.
    None,
    /// The first message is the boundary of the newest, still-issued cut: try to apply it.
    ApplyIssued(CutRecord),
    /// The first message is the boundary of the cut in force: strip it and continue.
    Applied(CutRecord),
}

/// Classify a pass by its first message's exact text against the key's records.
///
/// A stale `issued` record (one the hook was given but whose array never arrived, for
/// instance because Claude Code discarded the compaction) is harmless: it is consulted
/// only when a request's first message is byte-identical to its boundary text, which only
/// a Claude Code that installed that cut sends. Any other request resolves exactly as if
/// the record did not exist, and the applied cut before it, if any, keeps governing.
pub(crate) fn classify_leading(records: &[CutRecord], leading_text: Option<&str>) -> LeadingCut {
    let Some(text) = leading_text else {
        return LeadingCut::None;
    };
    if let Some(newest) = records.last() {
        if newest.state == CutState::Issued && newest.boundary_text == text {
            return LeadingCut::ApplyIssued(newest.clone());
        }
    }
    match records.iter().rev().find(|r| r.state == CutState::Applied) {
        Some(applied) if applied.boundary_text == text => LeadingCut::Applied(applied.clone()),
        _ => LeadingCut::None,
    }
}

/// Inputs for recording a cut, checked again inside the store transaction.
#[derive(Debug, Clone)]
pub struct IssueCut {
    /// The pinned ordinals the cut was computed against, in order.
    pub expected_ordinals: Vec<u64>,
    pub kept_start_index: usize,
    pub row_version: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    mod store_tests {
        use std::sync::Arc;

        use super::super::*;
        use crate::mid::assign::{content_fingerprint, MessageFps};
        use crate::{MidStore, PassFps};
        use cortexkit_store::{Isolation, SqliteStore, StorageBackend, StorageDescriptor};

        fn descriptor(label: &str) -> StorageDescriptor {
            let dir = crate::test_scratch_dir(&format!("hook-cut-{label}"));
            std::fs::create_dir_all(&dir).unwrap();
            StorageDescriptor {
                module_id: "thalamus".to_string(),
                storage_namespace: "thalamus".to_string(),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: dir.join("store.db").to_string_lossy().into_owned(),
                },
            }
        }

        fn open(descriptor: &StorageDescriptor) -> (Arc<SqliteStore>, MidStore) {
            let shared = Arc::new(cortexkit_store::open_sqlite(descriptor).unwrap());
            let mids = MidStore::from_shared(Arc::clone(&shared)).unwrap();
            (shared, mids)
        }

        fn fps(texts: &[&str]) -> Vec<MessageFps> {
            texts
                .iter()
                .map(|t| {
                    let content_fp =
                        content_fingerprint(&serde_json::json!({"role": "user", "content": t}));
                    MessageFps {
                        identity_fp: Some(format!("id-{content_fp}")),
                        content_fp,
                    }
                })
                .collect()
        }

        fn resolve(
            mids: &MidStore,
            agent: Option<&str>,
            texts: &[&str],
        ) -> crate::mid::store::ResolvedLineage {
            let current = fps(texts);
            mids.resolve_and_assign_fps_cut_aware(
                "sess",
                agent,
                PassFps {
                    fps: &current,
                    leading_text: texts.first().copied(),
                },
                1_000,
                None,
                None,
            )
            .unwrap()
            .0
        }

        const PRE: &[&str] = &["u0", "a0", "u1", "a1", "u2", "a2", "u3"];

        /// Issue a cut that keeps PRE[3..] (removes u0 a0 u1), against the current pins.
        fn issue(mids: &MidStore, key: &str, kept_start_index: usize) -> Result<CutRecord, String> {
            let expected: Vec<u64> = mids.pins(key).unwrap().iter().map(|p| p.ordinal).collect();
            mids.issue_cut(
                key,
                &IssueCut {
                    expected_ordinals: expected,
                    kept_start_index,
                    row_version: 9,
                },
                2_000,
            )
            .unwrap()
        }

        fn post_cut<'a>(boundary: &'a str, rest: &[&'a str]) -> Vec<&'a str> {
            let mut texts = vec![boundary];
            texts.extend_from_slice(rest);
            texts
        }

        #[test]
        fn an_issued_cut_records_its_metadata_and_pinned_boundary() {
            let (_shared, mids) = open(&descriptor("issued"));
            let before = resolve(&mids, None, PRE);
            let key = &before.conversation_key;
            let record = issue(&mids, key, 3).unwrap();
            let records = mids.cut_records(key).unwrap();
            assert_eq!(records.len(), 1);
            assert_eq!(records[0], record);
            assert_eq!(record.state, CutState::Issued);
            assert_eq!(record.row_version, 9);
            assert_eq!(record.kept_start_index, 3);
            assert_eq!(record.kept_start_ordinal, before.assigned[3].ordinal);
            assert_eq!(record.folded_through_ordinal, before.assigned[2].ordinal);
            assert_eq!(
                record.boundary_text,
                boundary_text(record.cut_seq, &mid_for_ordinal(before.assigned[2].ordinal))
            );
        }

        #[test]
        fn a_cut_keeps_kept_mids_and_reports_folded_through_on_every_later_pass() {
            for agent in [None, Some("agent-7")] {
                let (_shared, mids) = open(&descriptor("keep"));
                let before = resolve(&mids, agent, PRE);
                assert_eq!(before.folded_through, None, "no cut, no folded_through");
                let key = before.conversation_key.clone();
                let record = issue(&mids, &key, 3).unwrap();
                assert_eq!(record.folded_through_ordinal, before.assigned[2].ordinal);

                let first = resolve(
                    &mids,
                    agent,
                    &post_cut(&record.boundary_text, &["a1", "u2", "a2", "u3", "a3", "u4"]),
                );
                assert!(first.boundary_stripped);
                assert!(!first.switched, "a cut is not a lineage switch");
                assert_eq!(first.epoch, before.epoch, "a cut does not move the epoch");
                assert_eq!(first.conversation_key, key);
                assert_eq!(
                    first.assigned[..4],
                    before.assigned[3..],
                    "kept messages keep their MIDs"
                );
                assert_eq!(first.assigned.len(), 6);
                assert_eq!(first.folded_through, Some(record.folded_through_ordinal));
                assert_eq!(mids.cut_records(&key).unwrap()[0].state, CutState::Applied);

                let later = resolve(
                    &mids,
                    agent,
                    &post_cut(
                        &record.boundary_text,
                        &["a1", "u2", "a2", "u3", "a3", "u4", "a4", "u5"],
                    ),
                );
                assert!(later.boundary_stripped);
                assert_eq!(later.assigned[..6], first.assigned[..]);
                assert_eq!(later.folded_through, Some(record.folded_through_ordinal));
                for pass in [&first, &later] {
                    assert!(
                        pass.assigned
                            .iter()
                            .all(|a| a.ordinal > record.folded_through_ordinal),
                        "every MID sent after the cut is past folded_through"
                    );
                    assert!(pass
                        .assigned
                        .windows(2)
                        .all(|w| w[0].ordinal < w[1].ordinal));
                }
            }
        }

        /// The same passes against two stores, one holding a stale issued cut and one
        /// holding none, must resolve identically when the pass does not match the cut.
        #[test]
        fn a_stale_issued_record_and_a_non_matching_pass_change_nothing() {
            let (_a_store, with_record) = open(&descriptor("stale-a"));
            let (_b_store, control) = open(&descriptor("stale-b"));
            let key = resolve(&with_record, None, PRE).conversation_key;
            resolve(&control, None, PRE);
            let record = issue(&with_record, &key, 3).unwrap();

            // A pass that is not the cut's array: the boundary text leads, but the kept
            // tail is not what the cut described.
            let wrong_tail = post_cut(&record.boundary_text, &["a1", "other", "a2"]);
            // And an ordinary append that never saw the cut at all.
            let append = [PRE, &["a3", "u4"]].concat();
            for texts in [wrong_tail, append] {
                let got = resolve(&with_record, None, &texts);
                let want = resolve(&control, None, &texts);
                assert_eq!(
                    got, want,
                    "the stale record changed resolution of {texts:?}"
                );
                assert!(!got.boundary_stripped);
                assert_eq!(got.folded_through, None);
                assert_eq!(
                    with_record.pins(&got.conversation_key).unwrap(),
                    control.pins(&want.conversation_key).unwrap()
                );
            }
            assert_eq!(
                with_record.cut_records(&key).unwrap()[0].state,
                CutState::Issued,
                "a pass that did not carry the cut leaves it issued"
            );
        }

        #[test]
        fn the_cut_survives_a_store_reopen_and_folded_through_continues() {
            let descriptor = descriptor("reopen");
            let (key, record, kept) = {
                let (_shared, mids) = open(&descriptor);
                let key = resolve(&mids, None, PRE).conversation_key;
                let record = issue(&mids, &key, 3).unwrap();
                let first = resolve(
                    &mids,
                    None,
                    &post_cut(&record.boundary_text, &["a1", "u2", "a2", "u3"]),
                );
                (key, record, first.assigned)
            };
            let (_shared, mids) = open(&descriptor);
            let after = resolve(
                &mids,
                None,
                &post_cut(&record.boundary_text, &["a1", "u2", "a2", "u3", "a3"]),
            );
            assert_eq!(after.conversation_key, key);
            assert!(after.boundary_stripped);
            assert_eq!(after.folded_through, Some(record.folded_through_ordinal));
            assert_eq!(after.assigned[..4], kept[..]);
        }

        #[test]
        fn a_cut_that_folds_nothing_new_is_declined() {
            let (_shared, mids) = open(&descriptor("progress"));
            let key = resolve(&mids, None, PRE).conversation_key;
            let record = issue(&mids, &key, 3).unwrap();
            resolve(
                &mids,
                None,
                &post_cut(&record.boundary_text, &["a1", "u2", "a2", "u3"]),
            );
            // Pins are now [a1 u2 a2 u3], all past folded_through. Keeping from index 0
            // removes nothing and is refused; keeping from index 2 removes a1 and u2.
            assert!(issue(&mids, &key, 0).is_err());
            let next = issue(&mids, &key, 2).unwrap();
            assert_eq!(next.cut_seq, 2);
            assert!(next.folded_through_ordinal > record.folded_through_ordinal);
        }

        #[test]
        fn a_pass_between_choosing_and_recording_a_cut_declines_it() {
            let (_shared, mids) = open(&descriptor("race"));
            let key = resolve(&mids, None, PRE).conversation_key;
            let stale: Vec<u64> = mids.pins(&key).unwrap().iter().map(|p| p.ordinal).collect();
            resolve(&mids, None, &[PRE, &["a3", "u4"]].concat());
            let answer = mids
                .issue_cut(
                    &key,
                    &IssueCut {
                        expected_ordinals: stale,
                        kept_start_index: 3,
                        row_version: 1,
                    },
                    3_000,
                )
                .unwrap();
            assert!(answer.is_err());
            assert!(mids.cut_records(&key).unwrap().is_empty());
        }

        /// The migration namespaces this build applies and the highest version of each,
        /// read back from the store's own schema table after every store has opened.
        #[test]
        fn the_build_applies_these_migration_chains() {
            let (shared, _mids) = open(&descriptor("chains"));
            crate::DeferredCommandStore::from_shared(Arc::clone(&shared)).unwrap();
            crate::descent_edge::DescentEdgeStore::from_shared(Arc::clone(&shared)).unwrap();
            crate::SteerLedger::from_shared(Arc::clone(&shared)).unwrap();
            crate::mid::cc_step_state::StepLedger::from_shared(Arc::clone(&shared)).unwrap();
            crate::hook_cut::CutJournal::from_shared(Arc::clone(&shared)).unwrap();
            crate::mid::provider_context::ProviderContexts::from_shared(Arc::clone(&shared))
                .unwrap();
            crate::UsageStore::new()
                .attach_persistence(Arc::clone(&shared))
                .unwrap();
            let chains: Vec<(String, u32)> = shared
                .with_conn(|conn| {
                    let mut statement = conn.prepare(
                        "SELECT namespace, MAX(version) FROM cortexkit_schema_version \
                         GROUP BY namespace ORDER BY namespace",
                    )?;
                    let rows = statement.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
                    rows.collect()
                })
                .unwrap();
            for (namespace, version) in &chains {
                println!("migration namespace {namespace}: highest version {version}");
            }
            assert_eq!(
                chains,
                vec![
                    ("cc_hook_cut_step".to_string(), 1),
                    ("cc_step_provider_context".to_string(), 1),
                    (
                        "cc_step_state".to_string(),
                        crate::mid::cc_step_state::MIGRATIONS
                            .iter()
                            .map(|m| m.version)
                            .max()
                            .unwrap()
                    ),
                    ("cc_usage_token_ratio".to_string(), 1),
                    ("deferred_commands".to_string(), chains[4].1),
                    ("descent_edges".to_string(), chains[5].1),
                    (HOOK_CUT_NAMESPACE.to_string(), highest_migration_version()),
                    ("mid".to_string(), 4),
                    (
                        crate::steer_ledger::STEER_NAMESPACE.to_string(),
                        crate::steer_ledger::highest_migration_version(),
                    ),
                ],
                "the MID chain must stay at 4 so an older binary can still open the store"
            );
            // What a deploy is told this build applies must be what it actually applies:
            // the placement check trusts `migration_chains`, not the store.
            let reported: Vec<(String, u32)> = crate::migration_chains()
                .into_iter()
                .map(|(namespace, version)| (namespace.to_string(), version))
                .collect();
            assert_eq!(
                reported, chains,
                "migration_chains() must list exactly the chains a fresh store records"
            );
        }
    }

    #[test]
    fn a_stale_issued_record_only_answers_its_own_boundary() {
        let applied = CutRecord {
            cut_seq: 1,
            state: CutState::Applied,
            boundary_text: boundary_text(1, "ccm-3"),
            folded_through_ordinal: 3,
            kept_start_index: 4,
            kept_start_ordinal: 4,
            row_version: 1,
        };
        let issued = CutRecord {
            cut_seq: 2,
            state: CutState::Issued,
            boundary_text: boundary_text(2, "ccm-9"),
            ..applied.clone()
        };
        let records = vec![applied.clone(), issued.clone()];
        assert_eq!(
            classify_leading(&records, Some(&applied.boundary_text)),
            LeadingCut::Applied(applied.clone())
        );
        assert_eq!(
            classify_leading(&records, Some(&issued.boundary_text)),
            LeadingCut::ApplyIssued(issued)
        );
        assert_eq!(classify_leading(&records, Some("hello")), LeadingCut::None);
        assert_eq!(classify_leading(&records, None), LeadingCut::None);
    }
}
