//! A boundary over a [`Source`] reads every entry only when it rebuilds its plan; an
//! unchanged prefix reads the appended suffix, and view intake reads the view's
//! witnesses. The plans equal those built from the complete slice.
use super::*;
use crate::compaction::source::Source;
use std::{borrow::Cow, cell::RefCell};

/// A complete list of entries that records what each read asked for.
#[derive(Default)]
struct Counting {
    entries: Vec<Transcript>,
    rebuilds: Cell<usize>,
    suffix_entries: Cell<usize>,
    witnesses: RefCell<Vec<u64>>,
}
impl Counting {
    fn take(&self) -> (usize, usize, Vec<u64>) {
        (
            self.rebuilds.replace(0),
            self.suffix_entries.replace(0),
            std::mem::take(&mut *self.witnesses.borrow_mut()),
        )
    }
}
impl Source for Counting {
    fn first(&self) -> Option<u64> {
        Source::first(&self.entries[..])
    }
    fn len(&self) -> usize {
        self.entries.len()
    }
    fn mid_at_index(&self, index: usize) -> Result<Option<String>, store::Error> {
        self.entries[..].mid_at_index(index)
    }
    fn mid_at(&self, ordinal: u64) -> Result<Option<String>, store::Error> {
        self.entries[..].mid_at(ordinal)
    }
    fn entry_at(&self, ordinal: u64) -> Result<Option<Cow<'_, Transcript>>, store::Error> {
        self.witnesses.borrow_mut().push(ordinal);
        self.entries[..].entry_at(ordinal)
    }
    fn suffix(&self, from: usize) -> Result<Cow<'_, [Transcript]>, store::Error> {
        self.suffix_entries
            .set(self.suffix_entries.get() + self.entries.len() - from);
        self.entries[..].suffix(from)
    }
    fn rebuild_snapshot(&self) -> Result<Cow<'_, [Transcript]>, store::Error> {
        self.rebuilds.set(self.rebuilds.get() + 1);
        self.entries[..].rebuild_snapshot()
    }
}

fn entry(n: u64) -> Transcript {
    Transcript {
        ordinal: n,
        mid: format!("m{n}"),
        role: "user".into(),
        completed_turn: true,
        parts: vec![Part {
            key: format!("p{n}"),
            bytes: format!("text{n}"),
        }],
    }
}

fn source_step<'a>(
    source: &'a Counting,
    ledger: &'a TagLedger,
    host: &'a Host,
) -> store::SourceStep<'a, Host, Counting> {
    store::SourceStep {
        lineage: "lineage",
        source,
        ledger,
        render_tags: true,
        provider: "test",
        render_assistant_text_tags: false,
        harness: host,
        signed_policy: SignedPolicy::StripCompletedOrDefer,
        revert_below: 2,
    }
}

#[test]
fn a_warm_boundary_reads_only_the_suffix_and_intake_only_witnesses() {
    let dir = scratch();
    let db = open(dir.path());
    let ledger = crate::test_support::ledger(db.clone()).unwrap();
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    let host = Host::default();
    let mut source = Counting {
        entries: (0..3).map(entry).collect(),
        ..Counting::default()
    };
    let base = Plan::default();
    // The first boundary after open rebuilds once.
    assert_eq!(
        engine
            .step_from(source_step(&source, &ledger, &host))
            .unwrap(),
        Boundary::Initial
    );
    engine
        .prepare_initial_from(source_step(&source, &ledger, &host), base.clone())
        .unwrap();
    assert_eq!(source.take().0, 1);
    // One appended entry: no rebuild, one suffix entry.
    source.entries.push(entry(3));
    assert_eq!(
        engine
            .step_from(source_step(&source, &ledger, &host))
            .unwrap(),
        Boundary::Initial
    );
    let warm = engine
        .prepare_initial_from(source_step(&source, &ledger, &host), base.clone())
        .unwrap();
    let (rebuilds, suffix, _) = source.take();
    assert_eq!((rebuilds, suffix), (0, 1));
    // The same plan as a fresh engine builds from the complete slice.
    let fresh_dir = scratch();
    let fresh_db = open(fresh_dir.path());
    let fresh_ledger = crate::test_support::ledger(fresh_db.clone()).unwrap();
    let fresh = crate::test_support::engine(fresh_db, SESSION).unwrap();
    let complete = |engine: &Engine, ledger: &TagLedger| {
        engine
            .prepare_initial(
                Step {
                    lineage: "lineage",
                    transcript: &source.entries,
                    ledger,
                    render_tags: true,
                    provider: "test",
                    render_assistant_text_tags: false,
                    harness: &host,
                    signed_policy: SignedPolicy::StripCompletedOrDefer,
                    revert_below: 2,
                },
                base.clone(),
            )
            .unwrap()
    };
    assert_eq!(warm, complete(&fresh, &fresh_ledger));
    // Intake reads the coverage end and each edited message, nothing else.
    let view = CompactionView::new(
        SESSION,
        1,
        "lineage",
        MessageRef {
            ordinal: 3,
            mid: "m3".into(),
        },
        vec![
            ViewRange::replace(0, 1, "[]"),
            ViewRange::keep_with_edits(1, 4, vec![PartEdit::drop(2, "m2", "p2")]),
        ],
    );
    let disposition = engine
        .intake_from(&ViewReady::for_view(&view), &view, "lineage", &source, 2)
        .unwrap();
    assert_eq!(disposition, ViewDisposition::Apply);
    let (rebuilds, suffix, mut witnesses) = source.take();
    witnesses.sort_unstable();
    witnesses.dedup();
    assert_eq!((rebuilds, suffix, witnesses), (0, 0, vec![2, 3]));
    // Applying it rebuilds deliberately; the next append is warm again.
    let Boundary::View { plan: applied, .. } = engine
        .step_from(source_step(&source, &ledger, &host))
        .unwrap()
    else {
        panic!("the view did not apply")
    };
    assert_eq!(source.take().0, 1);
    source.entries.push(entry(4));
    let Boundary::View { plan, .. } = engine
        .step_from(source_step(&source, &ledger, &host))
        .unwrap()
    else {
        panic!("the view stopped applying")
    };
    let (rebuilds, suffix, _) = source.take();
    assert_eq!((rebuilds, suffix), (0, 1));
    assert_eq!(plan.edits.len(), applied.edits.len());
}
