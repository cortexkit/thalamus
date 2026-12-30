//! The journal's reads as they were computed before the settled history was indexed
//! ([`SettledIndex`]): every read walked the whole history, naming each entry from the
//! hashes of every message before it. Kept only for the tests that check the indexed
//! reads give the same answers (`lockstep_tests.rs`); a journal made with
//! [`Journal::whole_path`] names its entries this way.
use super::*;

/// The id of the entry at position `at` of `path`: its hash, and for a repeat of an
/// identical earlier message, how many came before it.
fn mid_at(path: &[Hash], at: usize, suffix: &str) -> String {
    let hash = &path[at];
    let repeats = path[..at].iter().filter(|other| *other == hash).count();
    if repeats == 0 {
        format!("{}{suffix}", hex(hash))
    } else {
        format!("{}.{repeats}{suffix}", hex(hash))
    }
}

/// The ids of every entry of `path`, in order.
fn mids_of(path: &[Hash], suffix: &str) -> Vec<String> {
    let mut seen: HashMap<&Hash, usize> = HashMap::new();
    path.iter()
        .map(|hash| {
            let repeats = seen.entry(hash).or_default();
            let mid = if *repeats == 0 {
                format!("{}{suffix}", hex(hash))
            } else {
                format!("{}.{repeats}{suffix}", hex(hash))
            };
            *repeats += 1;
            mid
        })
        .collect()
}

/// Where `wanted`, a request's message hashes in order, lines up with `history`, the
/// history's: the position of its first message there and how many of its messages
/// follow from there. The most that line up count; of as many, the latest place.
pub(super) fn align(history: &[&str], wanted: &[String]) -> (usize, usize) {
    let mut best = (history.len(), 0);
    let Some(first) = wanted.first() else {
        return best;
    };
    for start in (0..history.len()).rev() {
        if history[start] != first {
            continue;
        }
        let matched = history[start..]
            .iter()
            .zip(wanted)
            .take_while(|(held, sent)| **held == sent.as_str())
            .count();
        if matched > best.1 {
            best = (start, matched);
        }
        if matched == wanted.len() {
            break;
        }
    }
    best
}

impl Journal {
    /// This journal, naming its entries by the whole-history computation: what the
    /// indexed reads are checked against.
    pub(crate) fn whole_path(mut self) -> Self {
        self.whole_path = true;
        self
    }

    /// The settled history's messages; none while it can't be read.
    fn settled_messages(&self) -> Vec<Hash> {
        let settled = self.settled.as_ref().map_or(&[][..], Vec::as_slice);
        settled
            .iter()
            .map(|kept| *self.index.hash(kept.message()))
            .collect()
    }

    pub(super) fn reference_segment_mids(
        &self,
        shown: &[Hash],
        exclude: Option<&str>,
    ) -> Vec<String> {
        let settled = self.settled_messages();
        if settled.is_empty() {
            return self.reference_mids(shown, exclude);
        }
        let kept = settled.len();
        let mut whole = settled;
        whole.extend_from_slice(shown);
        self.reference_mids(&whole, exclude).split_off(kept)
    }

    /// Names a message by its body when an earlier message of the history already has its id.
    /// The messages before `kept` keep their names.
    pub(super) fn keep_mids_apart(&mut self, shown: &[Hash], kept: usize) {
        for at in kept..shown.len() {
            let mid = &self.latest_mids[at];
            let settled = self.index.find_mid(mid);
            if self.latest_mids[..at].contains(mid)
                || settled.is_some_and(|mid| self.settled_index.at.contains_key(&mid))
            {
                self.latest_mids[at] = self.history_mid(self.boundaries.len(), shown, at);
            }
        }
    }

    pub(super) fn reference_segment_refs(
        &self,
        with_reply: bool,
    ) -> Result<Vec<Kept>, JournalError> {
        let settled = self.settled.as_ref().map_err(Clone::clone)?;
        if !self.segment_open {
            return Ok(Vec::new());
        }
        let latest = self.latest.as_ref().map_err(Clone::clone)?;
        let mut path = self.shown(latest, self.boundaries.len());
        if with_reply {
            if let Some(reply) = self
                .latest_request()
                .and_then(|request| self.index.reply(request))
            {
                path.push(*self.index.hash(reply));
            }
        }
        let mut whole = self.settled_messages();
        whole.extend_from_slice(&path);
        let mut mids = self.latest_mids.clone();
        if mids.len() < path.len() {
            mids.push(mid_at(&whole, whole.len() - 1, &self.index.journal_suffix));
        }
        if with_reply {
            let named = self.latest_request().and_then(|request| {
                let key = self.index.reply(request)?;
                let hash = self.index.hash(key);
                let before = whole.iter().filter(|other| *other == hash).count() - 1;
                self.reply_name(request, key, before)
            });
            if let (Some(mid), Some(reply)) = (named, mids.last_mut()) {
                *reply = self.index.mid_text(mid).into_owned();
            }
        }
        let hash_mids = mids_of(&whole, &self.index.journal_suffix).split_off(settled.len());
        Ok(path
            .into_iter()
            .zip(mids)
            .zip(hash_mids)
            .map(|((hash, mid), hash_mid)| self.kept(&hash, &mid, &hash_mid))
            .collect())
    }

    pub(super) fn reference_history_mid(
        &self,
        segment: usize,
        shown: &[Hash],
        at: usize,
    ) -> String {
        let hash = &shown[at];
        let before = match (
            segment
                .checked_sub(1)
                .and_then(|newest| self.boundaries.get(newest)),
            &self.settled,
        ) {
            (Some(boundary), Ok(settled)) => settled[..boundary.at.min(settled.len())]
                .iter()
                .filter(|kept| self.index.hash(kept.message()) == hash)
                .count(),
            _ => 0,
        };
        let repeats = before + shown[..at].iter().filter(|other| *other == hash).count();
        if repeats == 0 {
            format!("{}{}", hex(hash), self.index.journal_suffix)
        } else {
            format!("{}.{repeats}{}", hex(hash), self.index.journal_suffix)
        }
    }

    fn reference_mids(&self, path: &[Hash], exclude: Option<&str>) -> Vec<String> {
        let mut totals = HashMap::<Hash, usize>::new();
        for hash in path {
            *totals.entry(*hash).or_default() += 1;
        }
        let mut seen = HashMap::<Hash, usize>::new();
        let mut candidates = HashMap::<Hash, Vec<&str>>::new();
        path.iter()
            .zip(mids_of(path, &self.index.journal_suffix))
            .map(|(hash, fallback)| {
                let occurrence = seen.entry(*hash).or_default();
                let key = self.index.find(hash);
                let moved = key.map_or(0, |key| self.index.moved(key));
                let given = key.and_then(|key| self.index.given(key, *occurrence));
                let mid = if let Some(mid) = given {
                    self.index.mid_text(mid).into_owned()
                } else if self.unlinked_blobs.contains(hash) || *occurrence < moved {
                    fallback
                } else {
                    let ids = candidates.entry(*hash).or_insert_with(|| {
                        self.index
                            .answers_of(hash)
                            .filter(|mid| Some(*mid) != exclude)
                            .collect()
                    });
                    if ids.len() > totals[hash] - moved {
                        fallback
                    } else {
                        ids.get(*occurrence - moved)
                            .filter(|mid| {
                                let mid = self.index.find_mid(mid);
                                !key.zip(mid)
                                    .is_some_and(|(key, mid)| self.index.given_within(key, mid))
                            })
                            .map(|mid| (*mid).to_owned())
                            .unwrap_or(fallback)
                    }
                };
                *occurrence += 1;
                mid
            })
            .collect()
    }

    pub(crate) fn reference_entries(
        &self,
        with_reply: bool,
    ) -> Result<Vec<EntryRef>, JournalError> {
        let settled = self.settled.as_ref().map_err(Clone::clone)?;
        let segment = self.reference_segment_refs(with_reply)?;
        settled
            .iter()
            .chain(&segment)
            .map(|entry| {
                let hash = self.index.hash(entry.message());
                let indexed = self.index.message(hash).ok_or_else(|| {
                    JournalError::Unresolved(format!("message {} isn't in the file", hex(hash)))
                })?;
                Ok(EntryRef {
                    mid: self.index.mid_text(entry.mid).into_owned(),
                    role: indexed.role.to_owned(),
                    body_hash: hex(hash),
                    hash_mid: self.index.mid_text(entry.hash_mid()).into_owned(),
                })
            })
            .collect()
    }

    pub(crate) fn reference_transcript(
        &self,
        with_reply: bool,
        after: Option<&str>,
    ) -> Result<Option<Vec<Value>>, JournalError> {
        enum Item<'a> {
            Entry(&'a EntryRef),
            Marker(&'a Boundary),
        }
        let entries = self.reference_entries(with_reply)?;
        let mut markers = self
            .boundaries
            .iter()
            .filter(|boundary| boundary.marker.is_some())
            .peekable();
        let mut items = Vec::with_capacity(entries.len());
        for (at, entry) in entries.iter().enumerate() {
            while let Some(boundary) = markers.next_if(|boundary| boundary.at <= at) {
                items.push(Item::Marker(boundary));
            }
            items.push(Item::Entry(entry));
        }
        items.extend(markers.map(Item::Marker));
        let start = match after {
            None => 0,
            Some(after) => match items.iter().position(|item| match item {
                Item::Entry(entry) => entry.mid == after,
                Item::Marker(boundary) => boundary.uuid == after,
            }) {
                Some(at) => at + 1,
                None => return Ok(None),
            },
        };
        if start == items.len() {
            return Ok(Some(Vec::new()));
        }
        let mut file = self.open()?;
        items[start..]
            .iter()
            .map(|item| match item {
                Item::Marker(boundary) => Ok(json!({
                    "id": boundary.uuid,
                    "type": "compaction",
                    "marker": boundary.marker,
                    "time": {"created": boundary.time_ms},
                })),
                Item::Entry(entry) => self.transcript_row(&mut file, entry),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Some)
    }

    pub(crate) fn reference_transcript_rows(
        &self,
        with_reply: bool,
        mids: &[&str],
    ) -> Result<HashMap<String, Value>, JournalError> {
        let mut out = HashMap::with_capacity(mids.len());
        if mids.is_empty() {
            return Ok(out);
        }
        let wanted: std::collections::HashSet<&str> = mids.iter().copied().collect();
        let mut file = self.open()?;
        for entry in self.reference_entries(with_reply)? {
            if wanted.contains(entry.mid.as_str()) && !out.contains_key(&entry.mid) {
                let row = self.transcript_row(&mut file, &entry)?;
                out.insert(entry.mid.clone(), row);
            }
        }
        Ok(out)
    }

    pub(crate) fn reference_known(
        &mut self,
        with_reply: bool,
        hashes: &[String],
    ) -> Result<Vec<Option<KnownEntry>>, JournalError> {
        let entries = self.reference_entries(with_reply)?;
        let (start, matched) = align(
            &entries
                .iter()
                .map(|entry| entry.body_hash.as_str())
                .collect::<Vec<_>>(),
            hashes,
        );
        let mut file = None;
        let mut known = Vec::with_capacity(hashes.len());
        for (at, entry) in entries[start..start + matched].iter().enumerate() {
            let hash = unhex(&entry.body_hash).ok_or_else(|| {
                JournalError::Unresolved(format!("entry {} names no hash", entry.mid))
            })?;
            let parts = match self.part_ids.get(&hash) {
                Some(parts) => parts.clone(),
                None => {
                    let file = match &mut file {
                        Some(file) => file,
                        None => file.insert(self.open()?),
                    };
                    let message = served_form(&self.read_message(file, &hash)?);
                    let parts = crate::neutral::claude_code::part_ids(&message);
                    self.part_ids.insert(hash, parts.clone());
                    parts
                }
            };
            known.push(Some(KnownEntry {
                mid: entry.mid.clone(),
                ordinal: (start + at + 1) as u64,
                parts,
            }));
        }
        known.resize(hashes.len(), None);
        Ok(known)
    }

    pub(crate) fn reference_marker_messages(
        &self,
        marker: &str,
        cut: Option<&str>,
    ) -> Result<Option<Vec<Vec<u8>>>, JournalError> {
        let Some(boundary) = self
            .boundaries
            .iter()
            .rev()
            .find(|boundary| boundary.marker.as_deref() == Some(marker))
        else {
            return Ok(None);
        };
        let settled = self.settled.as_ref().map_err(Clone::clone)?;
        let end = boundary.at.min(settled.len());
        let start = match cut {
            None => 0,
            Some(cut) => match settled[..end]
                .iter()
                .position(|kept| self.index.mid_text(kept.mid) == cut)
            {
                Some(at) => at + 1,
                None if self
                    .reference_entries(true)?
                    .iter()
                    .any(|entry| entry.mid == cut) =>
                {
                    end
                }
                None => {
                    return Err(JournalError::Unresolved(format!(
                        "the history holds no message {cut}"
                    )))
                }
            },
        };
        if start >= end {
            return Ok(Some(Vec::new()));
        }
        let mut file = self.open()?;
        settled[start..end]
            .iter()
            .map(|kept| self.wire_bytes(&mut file, self.index.hash(kept.message())))
            .collect::<Result<Vec<_>, _>>()
            .map(Some)
    }
}
