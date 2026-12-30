use super::{admission, content, profiles, scopes, session, App, Apps, Profile};
use crate::{
    personal::intake,
    runner::{route_session_ref, PersonalListing, Refusal},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::PathBuf;

#[path = "chat_list/file.rs"]
mod file;
#[path = "chat_list/source.rs"]
mod source;
#[cfg(test)]
#[path = "chat_list/tests.rs"]
mod tests;

#[derive(Deserialize)]
struct Source {
    harness: App,
    location: Option<PathBuf>,
    session: String,
}

#[derive(Deserialize)]
struct Request {
    source: Source,
    tag_floor: u64,
    parts_from: Option<String>,
    known_version: Option<String>,
}

#[derive(Deserialize, Serialize)]
struct Receipt {
    id: String,
    bytes: u64,
    messages: u64,
    sha256: String,
}

#[derive(Deserialize, Serialize)]
struct Sealed {
    list: Receipt,
    source_version: String,
    parts_from: Option<String>,
    tag_floor: u64,
}

impl Apps {
    pub(crate) async fn chat_list(&self, params: Value) -> Result<Value, Refusal> {
        self.chat_list_checked(params, || {}).await
    }

    async fn chat_list_checked(
        &self,
        params: Value,
        mut before_final_version: impl FnMut(),
    ) -> Result<Value, Refusal> {
        let request: Request =
            serde_json::from_value(params).map_err(|_| Refusal::invalid("source"))?;
        if request.tag_floor > i64::MAX as u64 {
            return Err(Refusal::invalid("tag_floor"));
        }
        if !admission::valid_id(&request.source.session) {
            return Err(Refusal::invalid("source.session"));
        }
        let native = &request.source.session;
        let profile = self.list_profile(&request.source)?;
        let harness = profile.app.harness();
        let session = session(&profile, native);
        let reference = route_session_ref(harness, &session);
        let _guard = self.runner.lock_personal_listing(&reference).await;
        if self
            .chat_deletion_reported(&session)
            .map_err(|_| scopes::unavailable())?
        {
            return Err(not_in_app());
        }
        let floor = self.runner.personal_listing_floor(&reference)?;
        let prior = self
            .runner
            .personal_list_receipt(&reference)?
            .map(serde_json::from_value::<Sealed>)
            .transpose()
            .map_err(|_| scopes::unavailable())?;

        for _ in 0..3 {
            let source = match source::Reader::open(&profile, native).await {
                Err(error) if error.code == "source_changed" => continue,
                result => result?,
            };
            let before = match source.version().await {
                Err(error) if error.code == "source_changed" => continue,
                result => result?,
            };
            if floor == Some(request.tag_floor)
                && prior.as_ref().is_some_and(|prior| {
                    prior.source_version == before
                        && prior.tag_floor == request.tag_floor
                        && prior.parts_from == request.parts_from
                        && request.known_version.as_ref() == Some(&before)
                        && self.list_path(&prior.list.id).is_file()
                })
            {
                return Ok(json!({"unchanged":true,"source_version":before}));
            }
            let made = self
                .build_list(&request, &profile, &session, &reference, &source)
                .await;
            before_final_version();
            match source.version().await {
                Ok(after) if after == before => (),
                Ok(_) => continue,
                Err(error) if matches!(error.code.as_str(), "source_changed" | "not_in_app") => {
                    continue
                }
                Err(error) => return Err(error),
            }
            let (mut output, tag_highest) = match made {
                Err(error) if error.code == "source_changed" => continue,
                result => result?,
            };
            let list = output.publish()?;
            let sealed = Sealed {
                list,
                source_version: before,
                parts_from: request.parts_from,
                tag_floor: request.tag_floor,
            };
            self.runner
                .seal_personal_list(
                    &reference,
                    serde_json::to_value(&sealed).map_err(|_| scopes::unavailable())?,
                )
                .await?;
            output.keep();
            self.sweep_lists(&reference, Some(&sealed.list.id));
            return Ok(json!({
                "harness":harness, "session":session, "session_ref":reference, "folder":source.folder(),
                "tag_floor":sealed.tag_floor,"tag_highest":tag_highest,"source_version":sealed.source_version,
                "list":sealed.list,
            }));
        }
        Err(source_changed())
    }

    async fn build_list(
        &self,
        request: &Request,
        profile: &Profile,
        session: &str,
        reference: &str,
        source: &source::Reader,
    ) -> Result<(file::Output, u64), Refusal> {
        source.check().await?;
        let native = &request.source.session;
        let locator = content(profile, native, source.path()).ok_or_else(not_in_app)?;
        let retired = self
            .runner
            .prepare_personal_listing(PersonalListing {
                harness: profile.app.harness(),
                native,
                session,
                folder: source.folder(),
                content: locator,
                floor: request.tag_floor,
            })
            .await?;
        if retired {
            self.sweep_lists(reference, None);
        }
        intake::index_for_list(&self.runner, reference, source.live())
            .await
            .map_err(source::intake_error)?;
        let (from, numbers_before, highest) = self
            .runner
            .personal_listing_cut(reference, request.parts_from.as_deref())?;
        if from.is_none() {
            if let Some(mid) = &request.parts_from {
                return Err(Refusal::new(
                    "not_on_path",
                    "the chat doesn't hold that message any more",
                    Some(json!({"parts_from":mid})),
                ));
            }
        }
        let mut output = file::Output::new(self, reference)?;
        let mut start = 1;
        loop {
            let page = self
                .runner
                .personal_list_index_page(reference, start, from.unwrap_or(1), source.opencode())
                .await?;
            if page.is_empty() {
                break;
            }
            start = page
                .last()
                .and_then(|row| row["entry"].as_u64())
                .ok_or_else(scopes::unavailable)?
                + 1;
            output.page(page)?;
        }
        output.finish(
            request.parts_from.as_deref(),
            numbers_before,
            request.tag_floor,
        )?;
        Ok((output, highest))
    }

    pub(super) fn clear_chat_list_files(&self, reference: &str) {
        self.sweep_lists(reference, None);
    }
}

fn not_in_app() -> Refusal {
    Refusal::new(
        "not_in_app",
        "the app doesn't have that chat any more",
        None,
    )
}

fn source_changed() -> Refusal {
    Refusal::new(
        "source_changed",
        "the chat changed while it was read; ask again",
        None,
    )
}

fn unreadable(code: &str, entry: Option<&str>) -> Refusal {
    Refusal::new(
        "unsupported",
        "the chat can't be read",
        Some(json!({"code":code,"entry":entry})),
    )
}
