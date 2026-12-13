use cortexkit_role_llm_runner::delivery_order::{template_digest, PlanSender, Template};
use serde_json::{json, Value};

pub(crate) const EXPECTED: &str = "Now: Wed 18 Nov 22:52Z";
const TEMPLATE_ID: &str = "clock_notice";

fn template() -> Template {
    serde_json::from_value(json!({"id": TEMPLATE_ID, "text": "Now: {now}",
        "slots": {"now": {"type": "datetime", "format": "utc_minute"}}}))
    .unwrap()
}

pub fn plan_with_sender(mut plan: Value, sender: &str) -> Value {
    plan["senders"] = json!([PlanSender::new(sender)
        .with_idle_start()
        .with_templates(vec![template()])]);
    plan
}

pub fn notice() -> Value {
    json!({"send_id": "clock-notice", "notice": true, "delivery": ["idle_start"],
        "template": {"id": TEMPLATE_ID, "digest": template_digest(&template()),
            "slots": {"now": 1795042320}}})
}

pub fn assert_notice(page: &Value) -> &Value {
    fn has_text(value: &Value) -> bool {
        match value {
            Value::String(text) => text == EXPECTED,
            Value::Array(items) => items.iter().any(has_text),
            Value::Object(fields) => fields.values().any(has_text),
            _ => false,
        }
    }
    let mut matching = page["messages"]
        .as_array()
        .unwrap_or_else(|| panic!("not a read page: {page}"))
        .iter()
        .filter(|entry| entry["notice"] == true && has_text(&entry["message"]));
    let notice = matching
        .next()
        .unwrap_or_else(|| panic!("no stored notice with exact template text: {page}"));
    assert!(matching.next().is_none(), "notice appeared twice: {page}");
    notice
}

pub fn check_and_record_describe(host: &str, describe: &Value) {
    let checked = cortexkit_role_llm_runner::describe::check_describe(describe)
        .unwrap_or_else(|problems| panic!("{host}: {problems:?}"));
    assert!(checked.declares(cortexkit_role_llm_runner::capabilities::TEMPLATE_DATETIME));
    record(&format!("role-describe-{host}.json"), describe);
}

pub fn record(name: &str, reply: &Value) {
    if let Some(dir) = std::env::var_os("THALAMUS_TEMPLATE_DATETIME_RECORD_DIR") {
        let dir = std::path::Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../thalamus-harness-module"
        ))
        .join("../..")
        .join(dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join(name),
            serde_json::to_string_pretty(reply).unwrap() + "\n",
        )
        .unwrap();
    }
}
