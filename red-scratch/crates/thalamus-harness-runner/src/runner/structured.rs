//! Per-run structured output. The lane's provisional answers are kept
//! in memory; intake reconstructs the terminal result from the stored submit step,
//! committing its calls and the run end together, including after a restart.
mod intake;
mod journal;
mod lane;
pub(super) use intake::finish_split_step;
pub(super) use intake::finish_step;
pub use intake::SubmitStep;
pub use journal::{AcceptedSubmit, JournalSubmit};
pub(super) use lane::apply_surface;
pub(super) use lane::Submission;
pub use lane::SubmitOrder;
pub use lane::SKIPPED;
#[cfg(test)]
mod tests;

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use cortexkit_role_llm_runner::structured_output::{
    enforcement, reasons, validation, Mode, SkippedSibling, StructuredOutput,
    StructuredOutputResult, FIELD, SUBMIT_RESULT_TOOL,
};

use super::Refusal;

/// The description the model reads on `submit_result`.
const SUBMIT_DESCRIPTION: &str = "Submit the task's result. Its input is the result, \
shaped by this tool's input schema. Calling this tool ends the task: call it once, \
when the work is done, and make no other tool call after it.";

/// The run's `structured_output`, decoded from the send, or `None` when the send
/// names none. A malformed member is refused naming its field.
pub(super) fn parse(object: &Map<String, Value>) -> Result<Option<StructuredOutput>, Refusal> {
    let Some(value) = object.get(FIELD) else {
        return Ok(None);
    };
    let mut request = cortexkit_role_llm_runner::send::SendRequest::new("", "");
    request
        .runner_params
        .insert(FIELD.to_owned(), value.clone());
    let request = request.structured_output().map_err(Refusal::invalid)?;
    Ok(request)
}

/// Admission: the contract's own rules for the tools the run is offered (`submit_result`
/// reserved, `final_text` only without tools), and that the schema compiles here.
pub(super) fn admit(request: &StructuredOutput, tools: &[String]) -> Result<(), Refusal> {
    request.check(true, tools).map_err(Refusal::invalid)?;
    compile(&request.schema).map_err(|_| Refusal::invalid(format!("{FIELD}.schema")))?;
    Ok(())
}

/// A joining steer may omit the member, but cannot replace the running request.
pub(super) fn check_follow(
    object: &Map<String, Value>,
    frozen: Option<&Frozen>,
) -> Result<(), Refusal> {
    // A malformed member names its own field before the comparison does.
    let sent = parse(object)?;
    let same = match (sent, frozen.map(Frozen::request)) {
        (None, _) => true,
        (Some(sent), Some(frozen)) => {
            sent.mode == frozen.mode
                && sent.name == frozen.name
                && sent.schema_jcs().ok() == frozen.schema_jcs().ok()
        }
        _ => false,
    };
    if !same {
        return Err(Refusal::invalid(FIELD));
    }
    Ok(())
}

/// Stored additively on the record that admits a run. Rendering decodes the schema
/// from its canonical bytes, never from a later send or a session-wide setting.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Frozen {
    pub mode: Mode,
    pub name: Option<String>,
    pub schema_jcs: String,
    pub enforcement: String,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub journal_submit_tool: Option<Value>,
}

impl Frozen {
    pub(super) fn new_for_journal(
        request: &StructuredOutput,
        journal: bool,
    ) -> Result<Self, Refusal> {
        let mut frozen = Self::new(request)?;
        if journal {
            frozen.journal_submit_tool = submit_tool(&frozen.request());
        }
        Ok(frozen)
    }

    pub(super) fn new(request: &StructuredOutput) -> Result<Self, Refusal> {
        Ok(Self {
            mode: request.mode,
            name: request.name.clone(),
            schema_jcs: String::from_utf8(request.schema_jcs().map_err(Refusal::invalid)?)
                .expect("JCS is UTF-8"),
            enforcement: enforcement::BEST_EFFORT.into(),
            reason: reasons::HOST_UNSUPPORTED.into(),
            journal_submit_tool: None,
        })
    }

    pub(super) fn request(&self) -> StructuredOutput {
        let mut request = StructuredOutput::new(
            self.mode,
            serde_json::from_str(&self.schema_jcs).expect("admitted JCS is JSON"),
        );
        request.name = self.name.clone();
        request
    }

    pub(super) fn result(
        &self,
        produced: Produced<'_>,
        skipped: Vec<SkippedSibling>,
    ) -> StructuredOutputResult {
        let mut result = result(&self.request(), produced, skipped);
        result.enforcement = self.enforcement.clone();
        result.reason = Some(self.reason.clone());
        debug_assert_eq!(result.well_formed(), Ok(()));
        result
    }
}

/// The session's frozen member, if it froze one.
pub(super) fn of_session(frozen: &Map<String, Value>) -> Option<StructuredOutput> {
    serde_json::from_value(frozen.get(FIELD)?.clone()).ok()
}

/// Whether the session's runs answer their structured output as final text. That text is
/// the output itself, so it is never cleaned of tag notation on any exposure: a tag-like
/// string inside it is part of the value.
pub(super) fn raw_final_text(frozen: &Map<String, Value>) -> bool {
    of_session(frozen).is_some_and(|request| {
        request.mode == cortexkit_role_llm_runner::structured_output::Mode::FinalText
    })
}

/// The answer to an accepted `submit_result`, which ends its run. It has the shape of a
/// tool provider's reply, whose `content` is the only part a model is shown: a reply
/// without it reads as a failed call, and a failed submit doesn't end the run.
pub(super) fn submit_reply(result: &Value) -> Value {
    json!({
        "result": {
            "outcome": "completed",
            "result": {"content": [{"type": "text", "text": result.to_string()}]},
        },
        "run_over": true,
    })
}

/// The `submit_result` definition the host registers for a `submit_tool` session: the
/// native-tool catalog's shape, with the caller's schema as the input schema.
pub(super) fn submit_tool(request: &StructuredOutput) -> Option<Value> {
    (request.mode == Mode::SubmitTool).then(|| {
        json!({
            "name": SUBMIT_RESULT_TOOL,
            "description": SUBMIT_DESCRIPTION,
            "input_schema": request.schema,
        })
    })
}

fn compile(schema: &Value) -> Result<jsonschema::Validator, String> {
    jsonschema::options()
        .with_draft(jsonschema::Draft::Draft202012)
        .should_validate_formats(false)
        .build(schema)
        .map_err(|error| error.to_string())
}

/// Each way `value` fails `schema`, prefixed with the failing instance location as a
/// JSON Pointer in URI fragment form (`#` is the whole value). Empty when it passes.
fn errors(schema: &Value, value: &Value) -> Vec<String> {
    match compile(schema) {
        Ok(validator) => validation_errors(&validator, value),
        // Admission compiled this exact schema; only a validator change in between can
        // get here. Report it rather than claim a pass.
        Err(error) => vec![format!("#: the frozen schema no longer compiles: {error}")],
    }
}

fn validation_errors(validator: &jsonschema::Validator, value: &Value) -> Vec<String> {
    validator
        .iter_errors(value)
        .map(|error| format!("#{}: {error}", error.instance_path().as_str()))
        .collect()
}

/// Each way `value` fails `schema`, or `None` when the schema can't be compiled: nobody
/// compiled a tool provider's schema before the model was offered it.
pub(super) fn misfits(schema: &Value, value: &Value) -> Option<Vec<String>> {
    let validator = compile(schema).ok()?;
    Some(validation_errors(&validator, value))
}

/// What the model produced for a run that ended, by mode.
pub(super) enum Produced<'a> {
    /// The run ended any way other than completing with a value.
    Nothing,
    /// A completed `final_text` run's joined final text.
    FinalText(&'a str),
    Submit(Value),
    UnacceptedSubmit(Value, &'a str),
}

/// The run's `structured_output` result (`run.result` and `run.status`).
pub(super) fn result(
    request: &StructuredOutput,
    produced: Produced<'_>,
    skipped: Vec<SkippedSibling>,
) -> StructuredOutputResult {
    let base = |state: &str| {
        StructuredOutputResult::new(request.mode.as_str(), enforcement::BEST_EFFORT, state)
            .with_reason(reasons::HOST_UNSUPPORTED)
    };
    let finish = |result: StructuredOutputResult, skipped: Vec<SkippedSibling>| {
        if request.mode == Mode::SubmitTool {
            result.with_skipped_siblings(skipped)
        } else {
            result
        }
    };
    let not_accepted = match &produced {
        Produced::UnacceptedSubmit(_, reason) => Some(*reason),
        _ => None,
    };
    let value = match produced {
        Produced::Nothing => return finish(base(validation::ABSENT), Vec::new()),
        Produced::Submit(value) | Produced::UnacceptedSubmit(value, _) => value,
        Produced::FinalText(text) => match serde_json::from_str::<Value>(text) {
            Ok(value) => value,
            Err(error) => {
                return finish(
                    base(validation::FAILED).with_errors(vec![format!(
                        "#: the final text is not a JSON value: {error}"
                    )]),
                    skipped,
                )
            }
        },
    };
    let errors = errors(&request.schema, &value);
    let result = if errors.is_empty() {
        match not_accepted {
            Some(error) => base(validation::FAILED)
                .with_value(value)
                .with_errors(vec![error.to_owned()]),
            None => base(validation::PASSED).with_value(value),
        }
    } else {
        base(validation::FAILED)
            .with_value(value)
            .with_errors(errors)
    };
    finish(result, skipped)
}

#[cfg(test)]
mod legacy_tests {
    use super::*;

    fn submit(schema: Value) -> StructuredOutput {
        StructuredOutput::new(Mode::SubmitTool, schema)
    }

    fn object_schema() -> Value {
        json!({"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]})
    }

    #[test]
    fn a_joining_steer_cannot_replace_the_frozen_member() {
        let value = json!({"mode":"submit_tool","schema":object_schema()});
        let frozen: Map<String, Value> = [(FIELD.to_owned(), value.clone())].into_iter().collect();
        let same: Map<String, Value> = frozen.clone();
        let frozen = Frozen::new(&parse(&frozen).unwrap().unwrap()).unwrap();
        assert!(check_follow(&same, Some(&frozen)).is_ok());
        for value in [
            json!({"mode":"submit_tool","schema":{"type":"object"}}),
            json!({"mode":"final_text","schema":object_schema()}),
        ] {
            let sent = [(FIELD.to_owned(), value)].into_iter().collect();
            let refusal = check_follow(&sent, Some(&frozen)).unwrap_err();
            assert_eq!(refusal.detail.as_ref().unwrap()["field"], FIELD);
        }
        // A run that froze none refuses a joining send that names a schema.
        assert!(check_follow(&same, None).is_err());
        assert!(check_follow(&Map::new(), Some(&frozen)).is_ok());
        // The schema is compared by its JCS bytes: member order doesn't matter.
        let reordered: Map<String, Value> = [(
            FIELD.to_owned(),
            json!({"schema":{"required":["n"],"properties":{"n":{"type":"integer"}},"type":"object"},"mode":"submit_tool"}),
        )]
        .into_iter()
        .collect();
        assert!(check_follow(&reordered, Some(&frozen)).is_ok());
        // A name the first send didn't carry is a different member.
        let named: Map<String, Value> = [(
            FIELD.to_owned(),
            json!({"mode":"submit_tool","name":"result","schema":object_schema()}),
        )]
        .into_iter()
        .collect();
        assert!(check_follow(&named, Some(&frozen)).is_err());
    }

    #[test]
    fn admission_reserves_submit_result_and_keeps_final_text_tool_less() {
        let tools = vec!["read".to_owned()];
        assert!(admit(&submit(object_schema()), &tools).is_ok());
        let reserved = vec![SUBMIT_RESULT_TOOL.to_owned()];
        assert_eq!(
            admit(&submit(object_schema()), &reserved)
                .unwrap_err()
                .detail
                .unwrap()["field"],
            FIELD
        );
        let text = StructuredOutput::new(Mode::FinalText, object_schema());
        assert_eq!(
            admit(&text, &tools).unwrap_err().detail.unwrap()["field"],
            "structured_output.mode"
        );
        assert!(admit(&text, &[]).is_ok());
    }

    #[test]
    fn a_run_without_a_value_reports_absent_and_final_text_is_parsed() {
        let request = submit(object_schema());
        let absent = result(
            &request,
            Produced::Nothing,
            vec![SkippedSibling::new("x", "y")],
        );
        assert_eq!(absent.validation, validation::ABSENT);
        assert_eq!(absent.skipped_siblings, Some(vec![]));
        assert_eq!(absent.well_formed(), Ok(()));
        let text = StructuredOutput::new(Mode::FinalText, object_schema());
        let parsed = result(&text, Produced::FinalText("{\"n\":1}"), Vec::new());
        assert_eq!(parsed.validation, validation::PASSED);
        assert_eq!(parsed.skipped_siblings, None);
        let prose = result(&text, Produced::FinalText("done"), Vec::new());
        assert_eq!(prose.validation, validation::FAILED);
        assert_eq!(prose.value, None);
        assert_eq!(prose.well_formed(), Ok(()));
    }
}
