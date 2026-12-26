use super::{install, list, store, view};
use crate::runner::program_refusal::NoProgram;
use crate::runner::{compaction, harness_move, host, Refusal, Runner};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde::{Deserialize, Serialize};
use serde_json::{value::RawValue, Value};
use sha2::{Digest, Sha256};
use subc_protocol::Principal;

pub const INSTALL: &str = "import.install";
pub const INSTALL_VIEW: &str = "import.install_view";
pub const LIST_SOURCES: &str = "import.list_sources";
pub const PREPARE: &str = "import.prepare";
pub const DISCARD: &str = "import.discard";

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Op {
    ListSources,
    Prepare,
    Discard,
    Install,
    InstallView,
    ListPage,
}

pub fn operation(bytes: &[u8]) -> Option<Op> {
    #[derive(Deserialize)]
    struct Probe<'a> {
        method: String,
        #[serde(borrow)]
        params: Option<&'a RawValue>,
    }
    let Probe { method, params } = serde_json::from_slice(bytes).ok()?;
    match method.as_str() {
        LIST_SOURCES => Some(Op::ListSources),
        PREPARE => Some(Op::Prepare),
        DISCARD => Some(Op::Discard),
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

pub fn admit(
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
        Op::Prepare | Op::Discard | Op::Install | Op::InstallView => {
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

impl Harness {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Opencode2 => "opencode2",
            Self::Pi => "pi",
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListSources {
    harness: Harness,
    after: Option<String>,
    limit: Option<u16>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Source {
    pub(super) harness: Harness,
    pub session: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Install {
    pub(super) request_key: String,
    pub(super) import_id: String,
    pub source: Source,
    pub tag_floor: u64,
    /// The preparation whose sealed snapshot this install publishes. Absent means the
    /// older flow that reads the source itself; it is left out of the serialized request
    /// so that flow's request digests stay what earlier builds stored. Only Pi installs
    /// may start that older flow; an OpenCode 2 install without a preparation is
    /// refused, apart from a retry that finishes a claim an earlier build sealed.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_string"
    )]
    pub prepare_id: Option<String>,
}

/// The same fields as an [`Install`] without a preparation: the request that reads and
/// seals the source before the caller creates anything for it.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Prepare {
    pub(super) request_key: String,
    pub(super) import_id: String,
    pub source: Source,
    pub tag_floor: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Discard {
    #[serde(default, deserialize_with = "present_string")]
    prepare_id: Option<String>,
    #[serde(default, deserialize_with = "present_string")]
    request_key: Option<String>,
}

/// A field that may be absent but, when present, must be a string: `null` is refused
/// rather than read as absent, so a caller can't select the older install flow by
/// sending an empty preparation.
fn present_string<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    String::deserialize(deserializer).map(Some)
}

/// A preparation id: `prep_` and 64 lowercase hex digits. Only ids of this shape are
/// looked up or used to name a staging folder.
pub(super) fn valid_prepare_id(id: &str) -> bool {
    id.strip_prefix("prep_").is_some_and(|hex| {
        hex.len() == 64
            && hex
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    })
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
    #[serde(rename = "import.prepare")]
    Prepare(Prepare),
    #[serde(rename = "import.discard")]
    Discard(Discard),
    #[serde(rename = "import.install")]
    Install(Install),
    #[serde(rename = "import.install_view")]
    InstallView(InstallView),
    #[serde(rename = "harness_move.list_page")]
    ListPage(ListPage),
}

impl Request {
    fn method(&self) -> &'static str {
        match self {
            Self::ListSources(_) => LIST_SOURCES,
            Self::Prepare(_) => PREPARE,
            Self::Discard(_) => DISCARD,
            Self::Install(_) => INSTALL,
            Self::InstallView(_) => INSTALL_VIEW,
            Self::ListPage(_) => harness_move::LIST_PAGE,
        }
    }
}

pub struct Validated(Request, Option<(u64, String)>);

pub fn decode(bytes: &[u8]) -> Result<Validated, Refusal> {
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
        Request::Prepare(params) => {
            required(&params.request_key, "request_key")?;
            required(&params.import_id, "import_id")?;
            crate::sqlite_integer::sql_i64(params.tag_floor)
                .map_err(|_| Refusal::invalid("tag_floor"))?;
        }
        Request::Discard(params) => match (&params.prepare_id, &params.request_key) {
            (Some(id), None) if valid_prepare_id(id) => {}
            (None, Some(key)) => required(key, "request_key")?,
            (Some(_), Some(_)) => return Err(Refusal::invalid("request_key")),
            _ => return Err(Refusal::invalid("prepare_id")),
        },
        Request::Install(params) => {
            required(&params.request_key, "request_key")?;
            required(&params.import_id, "import_id")?;
            crate::sqlite_integer::sql_i64(params.tag_floor)
                .map_err(|_| Refusal::invalid("tag_floor"))?;
            if params
                .prepare_id
                .as_deref()
                .is_some_and(|id| !valid_prepare_id(id))
            {
                return Err(Refusal::invalid("prepare_id"));
            }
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

pub async fn serve(
    runner: &Runner,
    Validated(request, after): Validated,
    bound: bool,
) -> Result<Value, Refusal> {
    let op = request.method();
    let reply = answer(runner, request, after, bound).await;
    // The caller shows the person its own words, so a fault on this side is only seen here.
    if let Err(refusal) = &reply {
        if ["host_unavailable", "internal", "unavailable"].contains(&refusal.code.as_str()) {
            tracing::warn!(target: "import", op, code = %refusal.code,
                refusal_message = %refusal.message, "an import call failed");
        }
    }
    reply
}

async fn answer(
    runner: &Runner,
    request: Request,
    after: Option<(u64, String)>,
    bound: bool,
) -> Result<Value, Refusal> {
    match request {
        Request::ListSources(params) => {
            list::serve(runner, params.harness, after, params.limit.unwrap_or(200)).await
        }
        Request::Prepare(params) => {
            check_key(runner, PREPARE, &params.request_key, &params)?;
            check_host(runner, PREPARE, &params.request_key, params.source.harness)?;
            install::prepared::serve(runner, params).await
        }
        Request::Discard(Discard {
            request_key: Some(key),
            ..
        }) => install::prepared::discard_request(runner, &key).await,
        Request::Discard(params) => {
            install::prepared::discard(runner, &params.prepare_id.unwrap_or_default()).await
        }
        Request::Install(params) => {
            check_key(runner, INSTALL, &params.request_key, &params)?;
            check_host(runner, INSTALL, &params.request_key, params.source.harness)?;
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

pub fn request_digest(params: &impl Serialize) -> Result<String, Refusal> {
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

/// Refuse to bring in a chat for a harness this module runs no host for, before anything is
/// staged or recorded, so the same request goes on once the harness is there. A request
/// that already ended needs no host, and gets its recorded answer.
fn check_host(runner: &Runner, op: &str, key: &str, harness: Harness) -> Result<(), Refusal> {
    let harness = match harness {
        Harness::Opencode2 => host::OPENCODE2,
        Harness::Pi => host::PI,
    };
    if runner.hosts.contains_key(harness) {
        return Ok(());
    }
    let answered = runner
        .store
        .read("", |tx| install::stored_reply(tx.tx, op, key))
        .map_err(|_| unavailable())?
        .is_some();
    if answered {
        Ok(())
    } else {
        Err(NoProgram::NotInstalled.refusal(harness))
    }
}

pub(super) fn unavailable() -> Refusal {
    Refusal::new("unavailable", "chat import is not available", None)
}
