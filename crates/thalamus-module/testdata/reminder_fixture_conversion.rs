//! The conversion that turns ck-mc's captured 0.3 compaction-provider describe
//! into the llm-runner 0.4.0 template spelling. `README.md` beside this file says
//! why the converted file exists and when it is replaced.

use cortexkit_role_llm_runner::delivery_order::{template_digest, Template};
use serde_json::{json, Value};

/// The capture with every `tag` slot respelled `part_tag` and every declared
/// template digest recomputed by llm-runner's own `template_digest`. Nothing else
/// changes: template ids and texts, the other slots, delivery modes and every other
/// describe member keep their captured values. llm-runner 0.4.0 refuses to decode a
/// template that still declares a `tag` slot, and the respelling changes each
/// affected template's digest, so the captured digests cannot be kept.
pub fn convert(capture: &Value) -> Value {
    let mut converted = capture.clone();
    let reminders = &mut converted["reminder_templates"];
    for template in reminders["sender"]["templates"]
        .as_array_mut()
        .expect("the capture lists its sender's templates")
    {
        for slot in template["slots"]
            .as_object_mut()
            .expect("every captured template has a slots object")
            .values_mut()
        {
            if *slot == json!({"type": "tag"}) {
                *slot = json!({"type": "part_tag"});
            }
        }
    }
    let typed: Vec<Template> = serde_json::from_value(reminders["sender"]["templates"].clone())
        .expect("the converted templates decode under llm-runner 0.4.0");
    for declaration in reminders["templates"]
        .as_array_mut()
        .expect("the capture declares its templates")
    {
        let id = declaration["id"]
            .as_str()
            .expect("every declaration names its template");
        let template = typed
            .iter()
            .find(|template| template.id == id)
            .expect("every declared template is one the sender defines");
        declaration["digest"] = Value::String(template_digest(template));
    }
    converted
}
