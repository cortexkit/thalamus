//! The indexed reads checked against the whole-history computation they replaced
//! (`reference.rs`), in lockstep: two readers of the same session file, one naming and
//! reading the history through the settled indexes ([`SettledIndex`], [`HistoryView`]),
//! the other by walking the whole history as the reader did before, must give the same
//! ids, entries, rows and request bytes.
//!
//! The inputs are generated hash paths, set into the readers directly (repeats across
//! boundaries, assistant answers that share a body, unlinked blobs, `exclude`), and
//! session files: the captured Claude Code session, the compacted sessions the other
//! tests use, and generated ones.
use super::compaction_tests::{self as files, SessionFile, MARKER};
use super::*;

/// A small deterministic generator (SplitMix64), so a failing case is named by its seed.
pub(crate) struct Gen(u64);

impl Gen {
    pub(crate) fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xD1B5_4A32_D192_ED03)
    }

    pub(crate) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A number below `n` (0 when `n` is 0).
    pub(crate) fn below(&mut self, n: usize) -> usize {
        if n == 0 {
            0
        } else {
            (self.next() % n as u64) as usize
        }
    }

    /// True `percent` times in a hundred.
    pub(crate) fn chance(&mut self, percent: u64) -> bool {
        self.next() % 100 < percent
    }
}

/// Whether two settled entries share an id.
fn repeats_an_id(settled: &[Settled]) -> bool {
    let mut seen = std::collections::HashSet::new();
    settled.iter().any(|entry| !seen.insert(entry.mid.as_str()))
}

/// The settled histories of `indexed` and `whole` compared: `false` when the whole
/// history names two settled messages alike, which the indexed reader refuses to read
/// on (a repeated id can't be found by position), so nothing further compares.
fn settled_alike(indexed: &Journal, whole: &Journal, label: &str) -> bool {
    let written = |journal: &Journal| {
        let settled = journal.settled.as_ref().map_err(Clone::clone)?;
        Ok::<_, JournalError>(journal.written(settled))
    };
    match (&written(indexed), &written(whole)) {
        (Ok(kept), Ok(reference)) => {
            assert_eq!(kept, reference, "{label}: the settled history");
            true
        }
        (Err(JournalError::Unresolved(why)), Ok(reference))
            if repeats_an_id(reference) && why.contains("names two messages") =>
        {
            false
        }
        (Err(kept), Err(reference)) => {
            assert_eq!(kept, reference, "{label}: the settled history");
            true
        }
        (kept, reference) => panic!(
            "{label}: the settled history: {:?} against {:?}",
            kept.as_ref().map(Vec::len),
            reference.as_ref().map(Vec::len)
        ),
    }
}

/// Two readers of one session file: `indexed` reads it as the module does, `whole` by
/// the whole-history computation.
pub(crate) struct Lockstep {
    pub(crate) indexed: Journal,
    pub(crate) whole: Journal,
    gen: Gen,
    /// How many checks found a settled history naming two messages alike.
    pub(crate) repeated_ids: usize,
    /// How many reads each check compared.
    pub(crate) compared: usize,
}

impl Lockstep {
    pub(crate) fn new(path: &Path, seed: u64) -> Self {
        Self {
            indexed: Journal::new(path),
            whole: Journal::new(path).whole_path(),
            gen: Gen::new(seed),
            repeated_ids: 0,
            compared: 0,
        }
    }

    pub(crate) fn refresh(&mut self) {
        let indexed = self.indexed.refresh();
        let whole = self.whole.refresh();
        assert_eq!(indexed, whole, "the readers' refreshes");
    }

    /// Positions of a history of `len` entries to read at: all of them up to `all`, else
    /// its ends, the places around each of the two newest boundaries, and `all` others.
    fn places(&mut self, len: usize, all: usize) -> Vec<usize> {
        if len <= all {
            return (0..len).collect();
        }
        let mut places = vec![0, 1, len / 2, len - 2, len - 1];
        for boundary in self.whole.boundaries.iter().rev().take(2) {
            places.extend([boundary.at.saturating_sub(1), boundary.at, boundary.at + 1]);
        }
        for _ in 0..all {
            places.push(self.gen.below(len));
        }
        places.retain(|at| *at < len);
        places.sort_unstable();
        places.dedup();
        places
    }

    /// Every read the indexed reader serves from its indexes, compared with the whole
    /// history's answer: the settled history and the newest request's ids, the entries,
    /// the transcript after each of `places` (every entry up to `all` entries), the rows
    /// of some entries, which entries some requests' messages are, the messages each
    /// marker cut off, and the ids prompts land in.
    pub(crate) fn check(&mut self, label: &str, all: usize) {
        if !settled_alike(&self.indexed, &self.whole, label) {
            self.repeated_ids += 1;
            return;
        }
        assert_eq!(
            self.indexed.latest_mids, self.whole.latest_mids,
            "{label}: the newest request's ids"
        );
        for with_reply in [false, true] {
            let label = format!("{label} (with_reply {with_reply})");
            let label = label.as_str();
            let reference = self.whole.reference_entries(with_reply);
            assert_eq!(
                self.indexed.entries(with_reply),
                reference,
                "{label}: entries"
            );
            self.compared += 1;
            let entries = reference.unwrap_or_default();
            let places = self.places(entries.len(), all);
            let mut afters: Vec<Option<String>> = vec![None, Some("nowhere".into())];
            afters.extend(places.iter().map(|at| Some(entries[*at].mid.clone())));
            afters.extend(
                self.whole
                    .boundaries
                    .iter()
                    .map(|boundary| Some(boundary.uuid.clone())),
            );
            for after in &afters {
                assert_eq!(
                    self.indexed.transcript(with_reply, after.as_deref()),
                    self.whole
                        .reference_transcript(with_reply, after.as_deref()),
                    "{label}: the transcript after {after:?}"
                );
                self.compared += 1;
            }
            let mut mids: Vec<&str> = places.iter().map(|at| entries[*at].mid.as_str()).collect();
            mids.push("nowhere");
            for wanted in [&mids[..], &mids[..mids.len().min(2)], &[]] {
                assert_eq!(
                    self.indexed.transcript_rows(with_reply, wanted),
                    self.whole.reference_transcript_rows(with_reply, wanted),
                    "{label}: the rows of {wanted:?}"
                );
                self.compared += 1;
            }
            for hashes in self.requests(&entries, &places) {
                assert_eq!(
                    self.indexed.known(with_reply, &hashes),
                    self.whole.reference_known(with_reply, &hashes),
                    "{label}: the entries of a request of {} messages",
                    hashes.len()
                );
                self.compared += 1;
            }
        }
        self.check_markers(label, all);
        self.check_landings(label, all);
    }

    /// Requests' message hashes to find in the history: stretches of it from some of
    /// `places`, each with a message the history doesn't hold yet after it, the history's
    /// newest messages as a request after a marker carries them, one starting with a
    /// message it doesn't hold, a hash in capitals, and none.
    fn requests(&mut self, entries: &[EntryRef], places: &[usize]) -> Vec<Vec<String>> {
        let unknown = hex(&[0xEE; 32]);
        let hashes: Vec<String> = entries
            .iter()
            .map(|entry| entry.body_hash.clone())
            .collect();
        let mut requests = vec![Vec::new(), vec![unknown.clone()]];
        for &at in places.iter().take(8) {
            let end = (at + 1 + self.gen.below(8)).min(hashes.len());
            let mut stretch = hashes[at..end].to_vec();
            requests.push(stretch.clone());
            stretch.push(unknown.clone());
            requests.push(stretch.clone());
            // A stretch that lines up only in part: its second message changed.
            if stretch.len() > 2 {
                stretch[1] = unknown.clone();
                requests.push(stretch);
            }
        }
        let newest = hashes.len().saturating_sub(700);
        let mut tail = hashes[newest..].to_vec();
        tail.push(unknown.clone());
        requests.push(tail);
        if let Some(first) = hashes.first() {
            requests.push(vec![first.to_uppercase()]);
            requests.push(vec![format!("+{}", &first[1..])]);
        }
        requests
    }

    /// The messages each marker cut off, from the start and after some entries.
    fn check_markers(&mut self, label: &str, all: usize) {
        let markers: Vec<String> = self
            .whole
            .markers()
            .into_iter()
            .map(str::to_owned)
            .chain(["no such marker".to_owned()])
            .collect();
        let entries = self.whole.reference_entries(true).unwrap_or_default();
        let places = self.places(entries.len(), all);
        let mut cuts: Vec<Option<&str>> = vec![None, Some("nowhere")];
        cuts.extend(places.iter().map(|at| Some(entries[*at].mid.as_str())));
        for marker in &markers {
            for cut in &cuts {
                assert_eq!(
                    self.indexed.marker_messages(marker, *cut),
                    self.whole.reference_marker_messages(marker, *cut),
                    "{label}: what marker {marker} cut off after {cut:?}"
                );
                self.compared += 1;
            }
        }
    }

    /// The id each message of some requests is named by when a prompt lands in it.
    fn check_landings(&mut self, label: &str, all: usize) {
        let requests = self.whole.request_count();
        for index in self.places(requests, all) {
            let (Ok(indexed), Ok(whole)) = (self.indexed.path_of(index), self.whole.path_of(index))
            else {
                continue;
            };
            let segment = self.whole.index.request(index).segment;
            let shown = self.whole.shown(&whole, segment);
            assert_eq!(self.indexed.shown(&indexed, segment), shown);
            for at in self.places(shown.len(), all) {
                assert_eq!(
                    self.indexed.history_mid(segment, &shown, at),
                    self.whole.history_mid(segment, &shown, at),
                    "{label}: the id message {at} of request {index} lands in"
                );
                self.compared += 1;
            }
        }
    }
}

/// Read `text` a line at a time with both readers, checking after each line at `all`
/// places of the history ([`Lockstep::check`]). Answers how many checks found a settled
/// history naming two messages alike, and how many reads were compared.
pub(crate) fn check_by_line(text: &str, label: &str, seed: u64, all: usize) -> (usize, usize) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    std::fs::write(&path, "").unwrap();
    let mut readers = Lockstep::new(&path, seed);
    let mut written = String::new();
    for (number, line) in text.lines().enumerate() {
        written.push_str(line);
        written.push('\n');
        std::fs::write(&path, &written).unwrap();
        readers.refresh();
        readers.check(&format!("{label}, line {}", number + 1), all);
    }
    (readers.repeated_ids, readers.compared)
}

/// Message `n` of a generated path's messages.
fn message(n: usize) -> Hash {
    [n as u8 + 1; 32]
}

/// Teach both readers what more of a file would: provider ids for some of the `alphabet`
/// messages (a list per message, of any length, now and then an id another message also
/// has, as each prefix of an answer's rows has its id), assistant blobs that name no
/// answer or now name one, and the roles of messages not read before (now and then a
/// role other than Claude Code's three).
fn learn(gen: &mut Gen, ids: &mut Vec<String>, alphabet: usize, readers: [&mut Journal; 2]) {
    let mut named = Vec::new();
    for n in 0..alphabet {
        if gen.chance(40) {
            for _ in 0..gen.below(3) {
                let id = if !ids.is_empty() && gen.chance(8) {
                    ids[gen.below(ids.len())].clone()
                } else {
                    let id = format!("msg_{}", ids.len());
                    ids.push(id.clone());
                    id
                };
                named.push((message(n), id));
            }
        }
    }
    let mut unlinked: Vec<(Hash, bool)> = Vec::new();
    let mut roles: Vec<(Hash, &str)> = Vec::new();
    for n in 0..alphabet {
        if gen.chance(10) {
            unlinked.push((message(n), gen.chance(70)));
        }
        if gen.chance(60) {
            roles.push((
                message(n),
                ["user", "assistant", "system", "developer"][gen.below(4)],
            ));
        }
    }
    for journal in readers {
        for (hash, id) in &named {
            journal.index.name_answer(hash, id);
        }
        for (hash, unlinked) in &unlinked {
            if *unlinked {
                journal.unlinked_blobs.insert(*hash);
            } else {
                journal.unlinked_blobs.remove(hash);
            }
        }
        for (hash, role) in &roles {
            let span = Span { offset: 0, len: 0 };
            journal.index.add(*hash, role, Source::Blob(span));
        }
    }
}

/// The ids of a request's messages, its answer's, and those a prompt lands in, named from
/// the settled history's counts, are the ones naming them from the whole history gives,
/// on generated paths: up to three boundaries before the newest request, few distinct
/// messages so most repeat across them, provider id lists shorter than, as long as and
/// longer than a message's repeats, ids learned after a boundary, unlinked blobs, an
/// excluded id (the request's own answer's, another's, or none), and a request that
/// can't be read.
#[test]
fn ids_from_the_settled_counts_are_the_whole_historys_on_generated_paths() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    let (mut cases, mut settled_entries, mut repeated) = (0, 0, 0);
    for seed in 0..4_000u64 {
        let mut gen = Gen::new(seed);
        let mut indexed = Journal::new(&path);
        let mut whole = Journal::new(&path).whole_path();
        let alphabet = 1 + gen.below(6);
        let mut ids: Vec<String> = Vec::new();
        learn(&mut gen, &mut ids, alphabet, [&mut indexed, &mut whole]);
        let rounds = gen.below(4);
        for round in 0..=rounds {
            let label = format!("seed {seed}, round {round}");
            let request = format!("r{round}");
            let messages: Vec<Hash> = (0..gen.below(9))
                .map(|_| message(gen.below(alphabet)))
                .collect();
            let reply = gen.chance(50).then(|| message(gen.below(alphabet)));
            let reply_id = (reply.is_some() && gen.chance(70)).then(|| {
                if !ids.is_empty() && gen.chance(50) {
                    ids[gen.below(ids.len())].clone()
                } else {
                    format!("msg_reply_{round}")
                }
            });
            let exclude = match gen.below(4) {
                0 => None,
                1 => reply_id.clone(),
                2 => (!ids.is_empty()).then(|| ids[gen.below(ids.len())].clone()),
                _ => Some("msg_none".to_owned()),
            };
            let open = gen.chance(90);
            let unreadable = gen.chance(3);
            for journal in [&mut indexed, &mut whole] {
                let recorded = RequestRef {
                    id: &request,
                    base: None,
                    keep: 0,
                    line: round as u64,
                    segment: journal.boundaries.len(),
                    started_at_ms: None,
                    model: "",
                };
                journal.index.add_request(recorded, &messages);
                if let Some(reply) = &reply {
                    journal.index.set_reply(&request, reply);
                }
                if let Some(id) = &reply_id {
                    journal.index.set_reply_id(&request, id);
                }
                journal.segment_open = open;
                if unreadable {
                    journal.latest = Err(JournalError::Unresolved("generated".into()));
                    journal.latest_mids = Vec::new();
                } else {
                    journal.latest = Ok(messages.clone());
                    journal.latest_mids = journal.segment_mids(&messages, exclude.as_deref());
                }
            }
            assert_eq!(
                indexed.latest_mids, whole.latest_mids,
                "{label}: the request's ids"
            );
            for with_reply in [false, true] {
                assert_eq!(
                    indexed
                        .segment_refs(with_reply)
                        .map(|it| indexed.written(&it)),
                    whole.segment_refs(with_reply).map(|it| whole.written(&it)),
                    "{label}: the history since the boundary (with_reply {with_reply})"
                );
                assert_eq!(
                    indexed.entries(with_reply),
                    whole.reference_entries(with_reply),
                    "{label}: the entries (with_reply {with_reply})"
                );
            }
            for segment in 0..=whole.boundaries.len() {
                for at in 0..messages.len() {
                    assert_eq!(
                        indexed.history_mid(segment, &messages, at),
                        whole.history_mid(segment, &messages, at),
                        "{label}: where message {at} lands after {segment} boundaries"
                    );
                }
            }
            if round == rounds {
                break;
            }
            for journal in [&mut indexed, &mut whole] {
                journal.settle();
                let at = journal.settled.as_ref().map_or(0, Vec::len);
                journal.boundaries.push(Boundary {
                    uuid: format!("b{round}"),
                    at,
                    time_ms: None,
                    marker: Some(format!("m{round}")),
                });
            }
            if !settled_alike(&indexed, &whole, &label) {
                repeated += 1;
                break;
            }
            learn(&mut gen, &mut ids, alphabet, [&mut indexed, &mut whole]);
        }
        cases += 1;
        settled_entries += whole.settled.as_ref().map_or(0, Vec::len);
    }
    eprintln!(
        "{cases} generated cases, {settled_entries} settled entries in all; {repeated} settled \
         histories named two messages alike, which the indexed reader refuses"
    );
    assert!(settled_entries > 10_000, "the cases settle a history");
}

/// The captured Claude Code session reads alike, line by line.
#[test]
fn the_captured_session_reads_alike() {
    let (repeated, compared) = check_by_line(
        include_str!("../fixtures/session-2.1.318.jsonl"),
        "the captured session",
        1,
        40,
    );
    assert_eq!(repeated, 0);
    eprintln!("{compared} reads compared");
}

/// The compacted sessions the journal's other tests use read alike, line by line: one
/// marker, a resume after it that starts its request from the boundary again, and a
/// second marker followed by a boundary of Claude Code's own.
#[test]
fn the_compacted_sessions_read_alike() {
    let (compacted, _) = files::compacted();
    let (mut resumed, _) = files::compacted();
    let m = files::merged(MARKER, "after the marker");
    let a4 = files::assistant(&[files::text("Answer four.")]);
    let u5 = files::user(json!("after the resume"));
    resumed.user("u5", None, json!("after the resume"));
    resumed.request("r5", None, 0, &[&m, &files::system(), &a4, &u5]);
    resumed.answer("msg_5", "r5", &[files::text("Answer five.")]);
    let (mut foreign, _) = files::compacted();
    foreign.compact("b2", "<thalamus-marker id=\"m2\" checkpoint=\"9\"/>");
    foreign.compact("b3", "a summary of Claude Code's own");
    let summary = files::user(json!([
        files::text("a summary of Claude Code's own\n"),
        files::text("next")
    ]));
    foreign.blob(&summary);
    foreign.request("r5", None, 0, &[&summary, &files::system()]);
    let mut compared = 0;
    for (seed, (label, file)) in [
        ("the compacted session", &compacted),
        ("the resumed session", &resumed),
        ("the session with a foreign boundary", &foreign),
    ]
    .into_iter()
    .enumerate()
    {
        let (repeated, reads) = check_by_line(&file.text(), label, seed as u64, 40);
        assert_eq!(repeated, 0, "{label}");
        compared += reads;
    }
    eprintln!("{compared} reads compared");
}

/// A generated session file: turns of a prompt and an answer drawn from a few texts, so
/// messages repeat within and across boundaries and answers share bodies; now and then a
/// call and its result, an assistant blob (naming one answer, or several and so none), a
/// compaction with the runner's marker or Claude Code's own summary (now and then two
/// boundaries in a row), and a request that starts from the boundary again, as after a
/// `--resume`.
pub(crate) fn generated(seed: u64) -> String {
    let mut gen = Gen::new(seed);
    let prompts = ["go on", "again", "and then?"];
    let answers = ["Done.", "OK.", "Sure."];
    let mut file = SessionFile::default();
    file.blob(&files::system());
    // The messages since the newest boundary, and how many the newest request carried.
    let mut since: Vec<Value> = Vec::new();
    let mut previous: Option<(String, usize)> = None;
    // The first message after a boundary, once its prompt comes: the marker's text.
    let mut after: Option<String> = None;
    let ask = |file: &mut SessionFile,
               since: &mut Vec<Value>,
               previous: &mut Option<(String, usize)>,
               id: &str,
               new: Vec<Value>,
               restart: bool| {
        let (base, keep) = match previous.take() {
            Some((base, keep)) if !restart => (Some(base), keep),
            _ => (None, 0),
        };
        since.extend(new);
        let tail: Vec<&Value> = since[keep..].iter().collect();
        file.request(id, base.as_deref(), keep, &tail);
        *previous = Some((id.to_owned(), since.len()));
    };
    for turn in 0..8 + gen.below(16) {
        let said = prompts[gen.below(prompts.len())];
        file.user(&format!("p{turn}"), None, json!(said));
        let request = format!("r{turn}");
        match after.take() {
            Some(marker) => {
                let first = if marker.starts_with("<thalamus-marker") {
                    files::merged(&marker, said)
                } else {
                    files::user(json!([
                        files::text(&format!("{marker}\n")),
                        files::text(said)
                    ]))
                };
                file.blob(&first);
                since.clear();
                previous = None;
                ask(
                    &mut file,
                    &mut since,
                    &mut previous,
                    &request,
                    vec![first, files::system()],
                    true,
                );
            }
            None => {
                let restart = !since.is_empty() && gen.chance(8);
                let new = if previous.is_none() {
                    vec![files::user(json!(said)), files::system()]
                } else {
                    vec![files::user(json!(said))]
                };
                if restart {
                    // A resume: the whole history since the boundary sent again.
                    let mut all = since.clone();
                    all.extend(new);
                    since.clear();
                    ask(&mut file, &mut since, &mut previous, &request, all, true);
                } else {
                    ask(&mut file, &mut since, &mut previous, &request, new, false);
                }
            }
        }
        let calls = gen.chance(25);
        let mut blocks = vec![files::text(answers[gen.below(answers.len())])];
        if calls {
            blocks.push(json!({"type": "tool_use", "id": format!("toolu_{turn}"),
                "name": "mcp__thalamus__echo", "input": {"text": "hi"}}));
        }
        file.answer(&format!("msg_{turn}"), &request, &blocks);
        since.push(files::assistant(&blocks));
        if calls {
            let result = json!([{"type": "tool_result", "tool_use_id": format!("toolu_{turn}"),
                "content": [{"type": "text", "text": "echo: hi"}]}]);
            file.user(&format!("t{turn}"), None, result.clone());
            let follow = format!("r{turn}b");
            ask(
                &mut file,
                &mut since,
                &mut previous,
                &follow,
                vec![files::user(result)],
                false,
            );
            let done = [files::text(answers[gen.below(answers.len())])];
            file.answer(&format!("msg_{turn}b"), &follow, &done);
            since.push(files::assistant(&done));
        }
        if gen.chance(10) {
            file.blob(&files::assistant(&[files::text(
                answers[gen.below(answers.len())],
            )]));
        }
        if gen.chance(15) {
            let mut boundaries = 1 + usize::from(gen.chance(20));
            while boundaries > 0 {
                boundaries -= 1;
                let marker = if gen.chance(80) {
                    marker::text(&format!("m{turn}x{boundaries}"), 7)
                } else {
                    "a summary of Claude Code's own".to_owned()
                };
                file.compact(&format!("b{turn}x{boundaries}"), &marker);
                after = Some(marker);
            }
        }
    }
    file.text()
}

/// Generated session files read alike, line by line.
#[test]
fn generated_sessions_read_alike() {
    let (mut repeated, mut compared, mut lines) = (0, 0, 0);
    for seed in 0..8 {
        let text = generated(seed);
        lines += text.lines().count();
        let (found, reads) = check_by_line(&text, &format!("generated session {seed}"), seed, 3);
        repeated += found;
        compared += reads;
    }
    eprintln!(
        "{lines} lines read, {compared} reads compared, {repeated} checks found a settled \
         history naming two messages alike"
    );
    assert_eq!(repeated, 0);
}
