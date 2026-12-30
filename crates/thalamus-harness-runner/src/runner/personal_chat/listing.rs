use super::{personal_bind, route_session_ref, Refusal, Runner, RunnerMode};
use crate::{
    neutral::store::write_number_floor,
    runner::{
        compaction::before::numbered_by_row,
        import::install::{own_list_row, own_pi_descriptor},
        person_store::{OpenCodeChat, PAGE_SIZE},
        store::harness_content::ContentLocator,
    },
};
use serde_json::{json, Value};
use std::collections::HashMap;

const LIST: &str = "personal_sealed_list";

pub(super) fn remove_index(
    tx: &super::super::store::Tx<'_>,
    session: &str,
) -> rusqlite::Result<()> {
    tx.remove_empty_move_destination(session)?;
    tx.tx.execute(
        "DELETE FROM runner_compaction_session WHERE session_ref=?1",
        [tx.session_ref],
    )?;
    Ok(())
}

pub struct PersonalListing<'a> {
    pub harness: &'a str,
    pub native: &'a str,
    pub session: &'a str,
    pub folder: &'a str,
    pub content: ContentLocator,
    pub floor: u64,
}

impl Runner {
    pub fn personal_chat_listed_unopened(&self, reference: &str) -> Result<bool, Refusal> {
        Ok(self.mode == RunnerMode::Personal
            && self
                .session(reference)?
                .is_some_and(|record| record.launch.scope.is_none()))
    }

    /// Keep listing separate from the first session admission without holding the index lock
    /// while reading the chat.
    pub fn lock_personal_listing(
        &self,
        reference: &str,
    ) -> impl std::future::Future<Output = super::super::session_lock::SessionGuard> + Send + 'static
    {
        self.lock(&format!("own-list:{reference}"))
    }

    pub fn personal_listing_floor(&self, reference: &str) -> Result<Option<u64>, Refusal> {
        if self.mode != RunnerMode::Personal {
            return Err(Refusal::invalid("session"));
        }
        let Some(record) = self.session(reference)? else {
            return Ok(None);
        };
        // Only app admission installs a scope. Closing an app window does not remove it.
        if record.launch.scope.is_some() {
            return Err(Refusal::new(
                "already_open",
                "the chat goes on in its app already",
                Some(serde_json::json!({"session_ref": reference})),
            ));
        }
        self.store
            .read(reference, |tx| tx.numbers_through(0, None))
            .map_err(Into::into)
    }

    /// The record and starting number commit together, before the first page of chat messages is read.
    /// The caller holds the listing guard. Returns whether the previous numbering was retired.
    pub async fn prepare_personal_listing(
        &self,
        chat: PersonalListing<'_>,
    ) -> Result<bool, Refusal> {
        let reference = route_session_ref(chat.harness, chat.session);
        let _guard = self.lock(&reference).await;
        let old_floor = self.personal_listing_floor(&reference)?;
        if old_floor == Some(chat.floor)
            && self
                .session(&reference)?
                .is_some_and(|record| record.content.as_ref() == Some(&chat.content))
        {
            return Ok(false);
        }
        let bind = personal_bind(chat.harness, chat.session, chat.native);
        let mut record = self.new_personal_record(
            &reference,
            chat.harness,
            chat.session,
            chat.folder,
            Some(chat.content),
            &bind,
        );
        let retire = old_floor.is_some_and(|floor| floor != chat.floor);
        // A sealed file at another floor must not outlive the numbering it describes.
        if !retire {
            if let Some(receipt) = self.personal_list_receipt(&reference)? {
                record.frozen.make_mut().insert(LIST.into(), receipt);
            }
        }
        self.store.write(&reference, |tx| {
            if old_floor.is_some() {
                remove_index(tx, chat.session)?;
            } else {
                // A previous lifetime can leave a view row after its session was erased.
                tx.tx.execute(
                    "DELETE FROM runner_compaction_session WHERE session_ref=?1",
                    [&reference],
                )?;
            }
            tx.put_session(&record, self.now())?;
            write_number_floor(tx.tx, &reference, chat.floor)
        })?;
        if old_floor.is_some() {
            self.forget_chat(&reference, false);
        }
        Ok(retire)
    }

    /// Remove a listing whose chat has never been opened in its app.
    pub async fn drop_personal_listing(
        &self,
        reference: &str,
        session: &str,
    ) -> Result<(), Refusal> {
        let _guard = self.lock(reference).await;
        if self.personal_listing_floor(reference)?.is_some() {
            self.store
                .write(reference, |tx| remove_index(tx, session))?;
            self.forget_chat(reference, false);
        }
        Ok(())
    }

    pub fn personal_list_receipt(&self, reference: &str) -> Result<Option<Value>, Refusal> {
        if self.mode != RunnerMode::Personal {
            return Err(Refusal::invalid("session"));
        }
        Ok(self
            .session(reference)?
            .and_then(|record| record.frozen.get(LIST).cloned()))
    }

    pub async fn seal_personal_list(&self, reference: &str, receipt: Value) -> Result<(), Refusal> {
        let _guard = self.lock(reference).await;
        if self.personal_listing_floor(reference)?.is_none() {
            return Err(Refusal::invalid("session"));
        }
        self.store.write(reference, |tx| {
            let mut record = tx
                .session::<super::SessionRecord>()?
                .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            record.frozen.make_mut().insert(LIST.into(), receipt);
            tx.put_session(&record, self.now())
        })?;
        Ok(())
    }

    pub fn personal_listing_cut(
        &self,
        reference: &str,
        from: Option<&str>,
    ) -> Result<(Option<u64>, Option<u64>, u64), Refusal> {
        let session = self
            .session(reference)?
            .ok_or_else(|| Refusal::invalid("session"))?;
        self.store
            .read(reference, |tx| {
                let ordinal = from
                    .map(|mid| tx.line_ordinal(&session.lineage, mid))
                    .transpose()?
                    .flatten();
                let before = ordinal
                    .map(|n| tx.numbers_through(n.saturating_sub(1), None))
                    .transpose()?
                    .flatten();
                let high = tx
                    .highest_given()?
                    .or(tx.numbers_through(0, None)?)
                    .unwrap_or_default();
                Ok((ordinal, before, high))
            })
            .map_err(Into::into)
    }

    pub async fn personal_list_index_page(
        &self,
        reference: &str,
        start: u64,
        details_from: u64,
        opencode: Option<(&OpenCodeChat, Option<&str>)>,
    ) -> Result<Vec<Value>, Refusal> {
        let session = self
            .session(reference)?
            .ok_or_else(|| Refusal::invalid("session"))?;
        let (page, numbers) = self.store.snapshot(reference, |tx| {
            let page = tx.entry_page_index(&session.lineage, start, PAGE_SIZE, 64 << 20)?;
            let numbers = page
                .entries
                .iter()
                .filter(|row| row.ordinal >= details_from)
                .map(|row| tx.message_number_row(row.ordinal))
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok((page, numbers))
        })?;
        let mut out = Vec::with_capacity(page.entries.len());
        let split = page
            .entries
            .partition_point(|row| row.ordinal < details_from);
        let (brief, detailed) = page.entries.split_at(split);
        let unreadable = |mid| {
            Refusal::new(
                "unsupported",
                "the chat can't be read",
                Some(json!({"code":"unreadable", "entry": mid})),
            )
        };
        if !brief.is_empty() {
            let pi = if opencode.is_none() {
                let mids = brief.iter().map(|row| row.mid.clone()).collect::<Vec<_>>();
                self.host_messages(reference, &session, &mids)
                    .await
                    .map_err(|_| unreadable(None))?
            } else {
                HashMap::new()
            };
            for row in brief {
                let mut item = json!({"entry":row.ordinal,"mid":row.mid});
                if opencode.is_none() {
                    let body = pi
                        .get(&row.mid)
                        .ok_or_else(|| unreadable(Some(row.mid.clone())))?;
                    item["pi"] = own_pi_descriptor(body)?;
                }
                out.push(item);
            }
        }
        if detailed.is_empty() {
            return Ok(out);
        }
        let at = detailed
            .iter()
            .map(|row| (row.ordinal, row.mid.clone()))
            .collect::<Vec<_>>();
        let (entries, rows) = self
            .own_list_entries(reference, &session, &at, page.catalog.end.saturating_sub(1))
            .await
            .map_err(|_| unreadable(None))?;
        if entries.len() != detailed.len() {
            return Err(unreadable(None));
        }
        let by_mid: HashMap<_, _> = rows
            .iter()
            .filter_map(|row| Some((row["id"].as_str()?, row)))
            .collect();
        let details = if let Some((chat, _)) = opencode {
            let chat = chat.clone();
            let ids = entries
                .iter()
                .map(|entry| entry.mid.clone())
                .collect::<Vec<_>>();
            tokio::task::spawn_blocking(move || {
                chat.list_part_context(&ids.iter().map(String::as_str).collect::<Vec<_>>())
            })
            .await
            .map_err(|_| unreadable(None))?
            .map_err(|_| unreadable(None))?
        } else {
            Vec::new()
        };
        let mut details = details.into_iter();
        for (entry, number) in entries.into_iter().zip(numbers) {
            let mid = entry.mid.clone();
            let row = by_mid
                .get(mid.as_str())
                .ok_or_else(|| unreadable(Some(mid.clone())))?;
            let range = number
                .filter(|(indexed, _)| indexed == &mid)
                .map(|(_, range)| range)
                .ok_or_else(|| unreadable(Some(mid.clone())))?;
            let mut entry =
                numbered_by_row(entry, range).ok_or_else(|| unreadable(Some(mid.clone())))?;
            let item = if let Some((model, ordinals)) = details.next() {
                own_list_row(
                    row,
                    &mut entry,
                    Some((&model, opencode.and_then(|(_, version)| version), ordinals)),
                )?
            } else {
                own_list_row(row, &mut entry, None)?
            };
            out.push(item);
        }
        Ok(out)
    }
}
