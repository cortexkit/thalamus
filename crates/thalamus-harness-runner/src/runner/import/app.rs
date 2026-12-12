use super::{install, list, store, view};
use crate::runner::{compaction, harness_move, Refusal, Runner};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde::{Deserialize, Serialize};
use serde_json::{value::RawValue, Value};
use sha2::{Digest, Sha256};
use subc_protocol::Principal;

pub(crate) const INSTALL: &str = "import.install";
pub(crate) const INSTALL_VIEW: &str = "import.install_view";
pub(crate) const LIST_SOURCES: &str = "import.list_sources";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Op {
    ListSources,
    Install,
    InstallView,
    ListPage,
}

pub(crate) fn operation(bytes: &[u8]) -> Option<Op> {
    #[derive(Deserialize)]
    struct Probe<'a> {
        method: String,
        #[serde(borrow)]
        params: Option<&'a RawValue>,
    }
    let Probe { method, params } = serde_json::from_slice(bytes).ok()?;
    match method.as_str() {
        LIST_SOURCES => Some(Op::ListSources),
        INSTALL => Some(Op::Install),
        INSTALL_VIEW => Some(Op::InstallView),
        harness_move::LIST_PAGE => {
            #[derive(Deserialize)]
            struct ListId {
                list_id: String,
            }
            let params: ListId = serde_json::from_str(params?.get()).ok()?;
            params.list_id.starts_with("imp_").then_some(Op::ListPage)
        }
        _ => None,
    }
}

pub(crate) fn admit(
    op: Op,
    principal: Option<&Principal>,
    scoped: bool,
    bound: bool,
) -> Result<(), Refusal> {
    let magic_context = matches!(principal, Some(Principal::Reserved { module_id }) if module_id == "magic-context");
    let allowed = match op {
        Op::ListSources => {
            magic_context
                || crate::agent_streams::admit_operator(LIST_SOURCES, principal, scoped).is_ok()
        }
        Op::Install | Op::InstallView => {
            principal.is_some_and(crate::module_identity::is_prefrontal)
        }
        Op::ListPage if !magic_context => {
            return Err(compaction::not_permitted("provider_mismatch"))
        }
        Op::ListPage => true,
    };
    if allowed && (!bound || op == Op::ListPage) {
        Ok(())
    } else {
        Err(Refusal::new(
            "caller_forbidden",
            "this caller may not use this import operation",
            None,
        ))
    }
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum Harness {
    Opencode2,
    Pi,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListSources {
    harness: Harness,
    after: Option<String>,
    limit: Option<u16>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Source {
    pub(super) harness: Harness,
    pub(super) session: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Install {
    pub(super) request_key: String,
    pub(super) import_id: String,
    pub(super) source: Source,
    pub(super) tag_floor: u64,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct InstallView {
    pub(super) request_key: String,
    pub(super) session_id_new: String,
    pub(super) view: Value,
    pub(super) tag_checkpoint: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListPage {
    list_id: String,
    offset: u64,
    limit: u64,
}

#[derive(Deserialize)]
#[serde(tag = "method", content = "params", deny_unknown_fields)]
enum Request {
    #[serde(rename = "import.list_sources")]
    ListSources(ListSources),
    #[serde(rename = "import.install")]
    Install(Install),
    #[serde(rename = "import.install_view")]
    InstallView(InstallView),
    #[serde(rename = "harness_move.list_page")]
    ListPage(ListPage),
}

pub(crate) struct Validated(Request, Option<(u64, String)>);

pub(crate) fn decode(bytes: &[u8]) -> Result<Validated, Refusal> {
    let request = serde_json::from_slice(bytes).map_err(|_| Refusal::invalid("params"))?;
    let mut cursor = None;
    match &request {
        Request::ListSources(params) => {
            if params
                .limit
                .is_some_and(|limit| !(1..=500).contains(&limit))
            {
                return Err(Refusal::invalid("limit"));
            }
            if let Some(after) = &params.after {
                let invalid = |_| Refusal::invalid("after");
                let bytes = URL_SAFE_NO_PAD.decode(after).map_err(invalid)?;
                let pair: (u64, String) =
                    serde_json::from_slice(&bytes).map_err(|_| Refusal::invalid("after"))?;
                cursor = Some(pair);
            }
        }
        Request::Install(params) => {
            required(&params.request_key, "request_key")?;
            required(&params.import_id, "import_id")?;
            crate::sqlite_integer::sql_i64(params.tag_floor)
                .map_err(|_| Refusal::invalid("tag_floor"))?;
        }
        Request::InstallView(params) => {
            required(&params.request_key, "request_key")?;
            required(&params.session_id_new, "session_id_new")?;
        }
        Request::ListPage(params) if params.limit == 0 => return Err(Refusal::invalid("limit")),
        Request::ListPage(_) => {}
    }
    Ok(Validated(request, cursor))
}

fn required(value: &str, field: &str) -> Result<(), Refusal> {
    if value.is_empty() {
        return Err(Refusal::invalid(field));
    }
    Ok(())
}

pub(crate) async fn serve(
    runner: &Runner,
    Validated(request, after): Validated,
    bound: bool,
) -> Result<Value, Refusal> {
    match request {
        Request::ListSources(params) => {
            list::serve(runner, params.harness, after, params.limit.unwrap_or(200)).await
        }
        Request::Install(params) => {
            check_key(runner, INSTALL, &params.request_key, &params)?;
            install::serve(runner, params).await
        }
        Request::InstallView(params) => {
            check_key(runner, INSTALL_VIEW, &params.request_key, &params)?;
            view::serve(runner, params).await
        }
        Request::ListPage(_) if bound => Err(Refusal::new(
            "list_gone",
            "import lists are served on the management surface",
            None,
        )),
        Request::ListPage(params) => {
            view::page(runner, params.list_id, params.offset, params.limit).await
        }
    }
}

pub(super) fn request_digest(params: &impl Serialize) -> Result<String, Refusal> {
    let bytes = serde_json::to_vec(params).map_err(|_| unavailable())?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

fn check_key(runner: &Runner, op: &str, key: &str, params: &impl Serialize) -> Result<(), Refusal> {
    let digest = request_digest(params)?;
    let conflict = runner
        .store
        .read("", |tx| store::key_conflicts(tx.tx, op, key, &digest))
        .map_err(|_| unavailable())?;
    if conflict {
        return Err(Refusal::new(
            "request_key_conflict",
            "this request key names a different import request",
            None,
        ));
    }
    Ok(())
}

pub(super) fn unavailable() -> Refusal {
    Refusal::new("unavailable", "chat import is not available", None)
}
