//! Wake directives are frozen per run and parsed only from stored final text.
use super::*;
use cortexkit_role_llm_runner::{
    directives::{parse_trailing, Directive, DirectiveName},
    send::SendRequest,
};

pub(super) fn requested(
    object: &Map<String, Value>,
) -> Result<Option<Vec<DirectiveName>>, Refusal> {
    let mut request = SendRequest::new("", "");
    if let Some(value) = object.get("directives") {
        request
            .runner_params
            .insert("directives".into(), value.clone());
    }
    request.directives().map_err(Refusal::invalid)
}

/// The wake directive of a completed run that asked for one, parsed from the run's final
/// assistant entry. `final_row` reads that entry; it is called only when the run's state
/// and request make a directive possible, so other runs read no transcript at all.
pub(super) fn evaluate(
    run: &super::read::RunMeta,
    final_row: impl FnOnce() -> Result<Option<super::read::Row>, Refusal>,
) -> Result<Option<Vec<Directive>>, Refusal> {
    if run.state != "completed" || !run.directives.contains(&DirectiveName::Wake) {
        return Ok(None);
    }
    // Rows come from the runner's stored transcript, never the rendered model view:
    // tags added by the runner must not change the model's trailing directive.
    let Some(row) = final_row()? else {
        return Ok(None);
    };
    let text = cortexkit_role_llm_runner::run::join_text_parts(&row.text);
    Ok(parse_trailing(&text).map(|wake| vec![Directive::from(wake)]))
}
