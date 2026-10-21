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

pub(super) fn evaluate(
    run: &RunRecord,
    rows: &[super::read::Row],
    attribution: &[Option<String>],
) -> Option<Vec<Directive>> {
    if run.state != "completed" || !run.directives.contains(&DirectiveName::Wake) {
        return None;
    }
    // Rows come from the runner's stored transcript, never the rendered model view:
    // tags added by the runner must not change the model's trailing directive.
    let row = rows
        .iter()
        .zip(attribution)
        .rev()
        .find(|(row, owner)| owner.as_deref() == Some(&run.run_id) && row.role == "assistant")?
        .0;
    let text = cortexkit_role_llm_runner::run::join_text_parts(&row.text);
    parse_trailing(&text).map(|wake| vec![Directive::from(wake)])
}
