use std::sync::{Arc, Mutex};

#[derive(Clone, Default)]
pub(crate) struct Log(Arc<Mutex<Vec<serde_json::Map<String, serde_json::Value>>>>);

#[derive(Default)]
struct Fields(serde_json::Map<String, serde_json::Value>);
impl tracing::field::Visit for Fields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        let value = format!("{value:?}");
        self.0.insert(
            field.name().into(),
            if field.name() == "message" {
                value.trim_matches('"').to_owned()
            } else {
                value
            }
            .into(),
        );
    }
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().into(), value.into());
    }
    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        self.0.insert(field.name().into(), value.into());
    }
}
impl crate::test_tracing::Capture for Log {
    fn event(&self, event: &tracing::Event<'_>) {
        if matches!(
            *event.metadata().level(),
            tracing::Level::INFO | tracing::Level::WARN
        ) {
            let mut fields = Fields::default();
            event.record(&mut fields);
            fields
                .0
                .insert("level".into(), event.metadata().level().to_string().into());
            self.0.lock().unwrap().push(fields.0);
        }
    }
}
impl Log {
    pub(crate) fn enter(&self) -> crate::test_tracing::Guard {
        crate::test_tracing::enter(self.clone())
    }
    pub(crate) fn events(&self, message: &str) -> Vec<serde_json::Value> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|fields| {
                message.is_empty()
                    || fields.get("message").and_then(serde_json::Value::as_str) == Some(message)
            })
            .cloned()
            .map(serde_json::Value::Object)
            .collect()
    }
}
