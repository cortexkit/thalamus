use super::*;

/// One bounded slice of the active path, in journal order.
pub struct PathBatch {
    pub entries: Vec<Found>,
    pub more: bool,
}

impl Journal {
    /// Prove a short prefix ending at intake's indexed cursor, excluding `after`
    /// itself. The cursor is part of the proof; newer pages are not visited.
    pub fn intake_bounded_prefix(
        &mut self,
        after: &str,
        through: &str,
        rows: usize,
        bytes: u64,
    ) -> Result<Option<Vec<Value>>, Error> {
        Ok(self
            .intake(|journal, file| {
                journal.bounded_prefix(file, after, Some(through), rows, bytes, 0)
            })?
            .flatten())
    }

    /// Fix the complete end of this intake scan. Appends belong to the next scan, so
    /// both reconciliation and replay see the same active path and last edits.
    pub fn start_intake(&mut self) -> Result<(), Error> {
        self.intake_file = None;
        self.cache.clear();
        self.parsed.clear();
        match File::open(&self.path) {
            Ok(mut file) => {
                self.refresh(&mut file)?;
                self.intake_file = Some(file);
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => self.index = Index::default(),
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }

    pub fn finish_intake(&mut self) {
        self.intake_file = None;
        self.cache.clear();
    }

    fn intake<T>(
        &mut self,
        read: impl FnOnce(&mut Self, &mut File) -> Result<T, Error>,
    ) -> Result<Option<T>, Error> {
        let Some(mut file) = self.intake_file.take() else {
            return Ok(None);
        };
        let result = read(self, &mut file);
        if result.is_ok() {
            self.intake_file = Some(file);
        } else {
            self.index = Index::default();
        }
        result.map(Some)
    }

    /// Read at most `limit` entries and `bytes` of serialized entries and edits, except
    /// that one entry and its edit always fit so a large admissible line can advance.
    /// Resume after the last returned id. `None` means the anchor is off the path.
    pub fn intake_after(
        &mut self,
        after: Option<&str>,
        limit: usize,
        bytes: usize,
    ) -> Result<Option<PathBatch>, Error> {
        let page = self.intake(|journal, file| {
            journal.walk_until(file, after)?;
            let mut at = if let Some(after) = after {
                let Some(offset) = journal.index.on_path.get(after) else {
                    return Ok(None);
                };
                journal.index.order.partition_point(|(at, _)| at <= offset)
            } else {
                0
            };
            let mut entries = Vec::new();
            let mut used = 0;
            while entries.len() < limit.max(1) {
                let Some((offset, id)) = journal.index.order.get(at).cloned() else {
                    break;
                };
                if journal.index.on_path.get(&*id) != Some(&offset) {
                    return Err(Error::Invalid(
                        "duplicate entry id on the active path".into(),
                    ));
                }
                let edit = journal.index.edits.get(&*id).copied();
                let line = journal.intake_line(file, offset)?;
                if !entries.is_empty() && used + line.len() > bytes {
                    break;
                }
                let edit = edit
                    .map(|offset| journal.intake_line(file, offset))
                    .transpose()?;
                let size = line.len() + edit.as_ref().map_or(0, Vec::len);
                if !entries.is_empty() && used + size > bytes {
                    break;
                }
                entries.push(decode(&id, &line, edit.as_deref())?);
                used += size;
                at += 1;
                if used >= bytes {
                    break;
                }
            }
            Ok(Some(PathBatch {
                entries,
                more: at < journal.index.order.len(),
            }))
        })?;
        Ok(page.unwrap_or_else(|| {
            after.is_none().then(|| PathBatch {
                entries: Vec::new(),
                more: false,
            })
        }))
    }

    /// One bounded look back for a stored fork point, without copying the full index.
    pub fn intake_newest(&mut self, skip: usize, limit: usize) -> Result<Vec<String>, Error> {
        Ok(self
            .intake(|journal, file| {
                journal.walk(file, &|index| {
                    index.order.len() >= skip.saturating_add(limit)
                })?;
                Ok(journal
                    .index
                    .order
                    .iter()
                    .rev()
                    .skip(skip)
                    .take(limit)
                    .map(|(_, id)| id.to_string())
                    .collect())
            })?
            .unwrap_or_default())
    }

    /// The newest compaction entry on the path. Without one, the first look reads the whole
    /// path; later ones only what is new.
    pub fn intake_compaction(&mut self) -> Result<Option<Value>, Error> {
        Ok(self
            .intake(|journal, file| {
                journal.walk(file, &|index| index.compaction.is_some())?;
                let Some(offset) = journal.index.compaction else {
                    return Ok(None);
                };
                journal.read_entry(file, offset).map(Some)
            })?
            .flatten())
    }

    /// The ids of up to `limit` entries before entry `id` on the path, newest first, without
    /// the newest `skip` of them. `None` when `id` isn't on the path.
    pub fn intake_before(
        &mut self,
        id: &str,
        skip: usize,
        limit: usize,
    ) -> Result<Option<Vec<String>>, Error> {
        Ok(self
            .intake(|journal, file| {
                journal.walk_until(file, Some(id))?;
                let Some(&at) = journal.index.on_path.get(id) else {
                    return Ok(None);
                };
                let before =
                    |index: &Index| index.order.partition_point(|(offset, _)| *offset < at);
                journal.walk(file, &|index| before(index) >= skip.saturating_add(limit))?;
                let before = before(&journal.index);
                let ids = journal.index.order.range(..before).rev();
                Ok(Some(
                    ids.skip(skip)
                        .take(limit)
                        .map(|(_, id)| id.to_string())
                        .collect(),
                ))
            })?
            .flatten())
    }

    /// Read an edit target in the same snapshot as the path and its edits.
    pub fn intake_entry(&mut self, id: &str) -> Result<Option<Found>, Error> {
        Ok(self
            .intake(|journal, file| {
                journal.walk_until(file, Some(id))?;
                let Some(&offset) = journal.index.on_path.get(id) else {
                    return Ok(None);
                };
                let line = journal.intake_line(file, offset)?;
                let edit = journal
                    .index
                    .edits
                    .get(id)
                    .copied()
                    .map(|offset| journal.intake_line(file, offset))
                    .transpose()?;
                decode(id, &line, edit.as_deref()).map(Some)
            })?
            .flatten())
    }

    /// Take a bounded slice of abandoned-branch edit targets after `after`. Resume at
    /// the returned line offset until there are no more physical lines to scan.
    pub fn intake_abandoned_edits(
        &mut self,
        after: &str,
        next: Option<u64>,
        bytes: usize,
    ) -> Result<(Vec<String>, Option<u64>), Error> {
        Ok(self
            .intake(|journal, file| {
                journal.walk_until(file, Some(after))?;
                let Some(&start) = journal.index.on_path.get(after) else {
                    return Ok((Vec::new(), None));
                };
                let mut at = next.unwrap_or(start);
                let stop = at.saturating_add(bytes.max(1) as u64);
                let mut targets = Vec::new();
                while at < stop && at < journal.index.end && targets.len() < 200 {
                    let Some((line, next)) = journal.line_from(file, at)? else {
                        break;
                    };
                    at = next;
                    let Some(fields) = parse(&line)? else {
                        continue;
                    };
                    if fields.kind == "context_edit"
                        && !fields
                            .id
                            .as_deref()
                            .is_some_and(|id| journal.index.on_path.contains_key(id))
                    {
                        targets.extend(fields.target_id);
                    }
                }
                Ok((targets, (at < journal.index.end).then_some(at)))
            })?
            .unwrap_or_default())
    }

    fn intake_line(&mut self, file: &mut File, offset: u64) -> Result<Vec<u8>, Error> {
        self.line_from(file, offset)?
            .map(|(line, _)| line)
            .ok_or_else(changed)
    }
}

fn changed() -> Error {
    Error::Invalid("journal changed while it was being read".into())
}

fn decode(id: &str, entry: &[u8], edit: Option<&[u8]>) -> Result<Found, Error> {
    let parse = |line: &[u8]| {
        serde_json::from_slice::<Value>(line).map_err(|error| Error::Invalid(error.to_string()))
    };
    let entry = parse(entry)?;
    let last_edit = edit.map(parse).transpose()?;
    if entry["id"].as_str() != Some(id)
        || last_edit.as_ref().is_some_and(|edit| {
            edit["type"] != "context_edit" || edit["targetId"].as_str() != Some(id)
        })
    {
        return Err(changed());
    }
    Ok(Found { entry, last_edit })
}
