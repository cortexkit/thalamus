//! `structured_output` (llm-runner §9.4) on OpenCode 1: a run asked for a JSON value
//! shaped by a JSON Schema.
//!
//! The member is fixed when the session is admitted, like the run limits
//! ([`super::run_params`]): the host registers `submit_result` with the schema when it
//! starts, and OpenCode 1 cannot change a host's tool definitions afterwards, so a run
//! with another schema, or with none, would still be offered the first one. A later
//! send therefore repeats the member exactly; one that omits it or differs is refused
//! naming `structured_output`. The contract asks callers to do exactly that once a
//! session has used a schema, because dropping or changing it loses the cached prompt.
//!
//! `submit_tool`: the plugin offers `submit_result` with the schema as its input
//! schema and answers it itself. The first call of a step counts; every call that
//! reaches the tool gate after it in that step is refused before it runs, with the
//! never-executed result naming `skipped_after_submit`, and the plugin refuses the run's
//! next model step, so the run ends `completed` after the submitting step. OpenCode
//! dispatches each call as its part finishes streaming, so a sibling the model emitted
//! before `submit_result` has already run by then: only the calls after it are skipped.
//!
//! `final_text`: only on a run offered no tools, which the contract's own check
//! enforces. The run's final text is parsed and validated.
//!
//! Enforcement is `best_effort` with `host_unsupported` for both modes: OpenCode gives
//! a plugin no way to send the schema in a constrained form (no strict tool or response
//! format), whatever the route supports, so this runner never claims enforcement.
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

/// The session's `structured_output`, decoded from the send, or `None` when the send
/// names none. A malformed member is refused naming its field.
pub(super) fn parse(object: &Map<String, Value>) -> Result<Option<StructuredOutput>, Refusal> {
    let Some(value) = object.get(FIELD).filter(|v| !v.is_null()) else {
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

/// A later send's member against the one the session froze (`structured_output_per_session`):
/// the same mode, name and schema, the schema compared by its JCS bytes, or the send is
/// refused naming `structured_output`. Absent on both is the same member.
pub(super) fn check_follow(
    object: &Map<String, Value>,
    frozen: &Map<String, Value>,
) -> Result<(), Refusal> {
    // A malformed member names its own field before the comparison does.
    let sent = parse(object)?;
    let same = match (sent, of_session(frozen)) {
        (None, None) => true,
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
        Ok(validator) => validator
            .iter_errors(value)
            .map(|error| format!("#{}: {error}", error.instance_path().as_str()))
            .collect(),
        // Admission compiled this exact schema; only a validator change in between can
        // get here. Report it rather than claim a pass.
        Err(error) => vec![format!("#: the frozen schema no longer compiles: {error}")],
    }
}

/// What the model produced for a run that ended, by mode.
pub(super) enum Produced<'a> {
    /// The run ended any way other than completing with a value.
    Nothing,
    /// The counted `submit_result` call's input.
    Submitted(&'a Value),
    /// A completed `final_text` run's joined final text.
    FinalText(&'a str),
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
    let value = match produced {
        Produced::Nothing => return finish(base(validation::ABSENT), Vec::new()),
        Produced::Submitted(value) => value.clone(),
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
        base(validation::PASSED).with_value(value)
    } else {
        base(validation::FAILED)
            .with_value(value)
            .with_errors(errors)
    };
    finish(result, skipped)
}

/// The counted `submit_result` call in a finished assistant message, and the calls the
/// plugin refused after it for that reason. `None` when the message has no
/// `submit_result` call that completed.
pub(super) fn submission(message: &Value) -> Option<(Value, Vec<SkippedSibling>)> {
    let tools: Vec<&Value> = message["parts"]
        .as_array()?
        .iter()
        .filter(|part| part["type"] == "tool")
        .collect();
    let counted = tools.iter().find(|part| {
        part["tool"] == SUBMIT_RESULT_TOOL && part["state"]["status"] == "completed"
    })?;
    let input = counted["state"]
        .get("input")
        .cloned()
        .unwrap_or(Value::Null);
    let skipped = tools
        .iter()
        .filter(|part| skipped_after_submit(part))
        .map(|part| {
            SkippedSibling::new(
                part["callID"].as_str().unwrap_or_default(),
                part["tool"].as_str().unwrap_or_default(),
            )
        })
        .collect();
    Some((input, skipped))
}

/// Whether the plugin refused this call, unexecuted, because `submit_result` came first
/// in its step.
pub(super) fn skipped_after_submit(part: &Value) -> bool {
    part["state"]["status"] == "error"
        && part["state"]["error"].as_str().is_some_and(|e| {
            e.contains(super::run_params::NOT_EXECUTED) && e.contains(SKIPPED_AFTER_SUBMIT)
        })
}

const SKIPPED_AFTER_SUBMIT: &str =
    cortexkit_role_llm_runner::errors::tool_result_reasons::SKIPPED_AFTER_SUBMIT;

#[cfg(test)]
mod tests {
    use super::*;

    fn submit(schema: Value) -> StructuredOutput {
        StructuredOutput::new(Mode::SubmitTool, schema)
    }

    fn object_schema() -> Value {
        json!({"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]})
    }

    #[test]
    fn a_later_send_repeats_the_member_or_is_refused_naming_it() {
        let value = json!({"mode":"submit_tool","schema":object_schema()});
        let frozen: Map<String, Value> = [(FIELD.to_owned(), value.clone())].into_iter().collect();
        let same: Map<String, Value> = frozen.clone();
        assert!(check_follow(&same, &frozen).is_ok());
        for sent in [
            Map::new(),
            [(
                FIELD.to_owned(),
                json!({"mode":"submit_tool","schema":{"type":"object"}}),
            )]
            .into_iter()
            .collect(),
        ] {
            let refusal = check_follow(&sent, &frozen).unwrap_err();
            assert_eq!(refusal.detail.as_ref().unwrap()["field"], FIELD);
        }
        // A session that froze none refuses a later send that names one.
        assert!(check_follow(&frozen, &Map::new()).is_err());
        assert!(check_follow(&Map::new(), &Map::new()).is_ok());
        // The schema is compared by its JCS bytes: member order doesn't matter.
        let reordered: Map<String, Value> = [(
            FIELD.to_owned(),
            json!({"schema":{"required":["n"],"properties":{"n":{"type":"integer"}},"type":"object"},"mode":"submit_tool"}),
        )]
        .into_iter()
        .collect();
        assert!(check_follow(&reordered, &frozen).is_ok());
        // A name the first send didn't carry is a different member.
        let named: Map<String, Value> = [(
            FIELD.to_owned(),
            json!({"mode":"submit_tool","name":"result","schema":object_schema()}),
        )]
        .into_iter()
        .collect();
        assert!(check_follow(&named, &frozen).is_err());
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
    fn a_submitted_value_is_validated_and_siblings_are_listed_in_order() {
        let message = json!({"parts":[
            {"type":"tool","callID":"a","tool":"read","state":{"status":"completed","input":{},"output":"x"}},
            {"type":"tool","callID":"s","tool":"submit_result","state":{"status":"completed","input":{"n":"no"},"output":"Result submitted. The task is complete."}},
            {"type":"tool","callID":"b","tool":"bash","state":{"status":"error","input":{},"error":"THALAMUS_TOOL_NOT_EXECUTED: skipped_after_submit"}},
            {"type":"tool","callID":"c","tool":"submit_result","state":{"status":"error","input":{"n":2},"error":"THALAMUS_TOOL_NOT_EXECUTED: skipped_after_submit"}},
        ]});
        let (value, skipped) = submission(&message).unwrap();
        assert_eq!(value, json!({"n":"no"}));
        assert_eq!(
            skipped,
            vec![
                SkippedSibling::new("b", "bash"),
                SkippedSibling::new("c", "submit_result")
            ]
        );
        let request = submit(object_schema());
        let failed = result(&request, Produced::Submitted(&value), skipped.clone());
        assert_eq!(failed.validation, validation::FAILED);
        assert_eq!(failed.value, Some(json!({"n":"no"})));
        assert!(failed.errors.as_ref().unwrap()[0].starts_with("#/n: "));
        assert_eq!(failed.well_formed(), Ok(()));
        let passed = result(&request, Produced::Submitted(&json!({"n":3})), Vec::new());
        assert_eq!(passed.validation, validation::PASSED);
        assert_eq!(passed.skipped_siblings, Some(vec![]));
        assert_eq!(passed.reason.as_deref(), Some(reasons::HOST_UNSUPPORTED));
        assert_eq!(passed.well_formed(), Ok(()));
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

    #[test]
    fn no_submission_without_a_completed_submit_call() {
        let message = json!({"parts":[
            {"type":"tool","callID":"s","tool":"submit_result","state":{"status":"running","input":{"n":1}}},
        ]});
        assert!(submission(&message).is_none());
    }
}
