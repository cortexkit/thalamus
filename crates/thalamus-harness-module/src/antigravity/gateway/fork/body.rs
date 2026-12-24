//! A fork's request body: the base's own text with the fork's items after its `contents`.
use serde::Deserialize;
use serde_json::{value::RawValue, Value};
use std::collections::BTreeMap;

/// The body as text, so that everything copied from the base stays the same bytes.
#[derive(Clone, Debug)]
pub(crate) struct ForkBody {
    contents: Box<RawValue>,
    others: BTreeMap<String, Box<RawValue>>,
    model_turns: u64,
}

#[derive(Deserialize)]
struct Turn {
    #[serde(default)]
    role: Option<String>,
}

fn unreadable(_: serde_json::Error) -> String {
    "the saved request can't be read".to_owned()
}

impl ForkBody {
    /// `base` with its output limit lowered to `max_tokens` when it names a higher one. A
    /// base without a limit keeps none: a member the base doesn't have is never added.
    pub(super) fn new(base: &str, max_tokens: Option<u64>) -> Result<Self, String> {
        let mut others: BTreeMap<String, Box<RawValue>> =
            serde_json::from_str(base).map_err(unreadable)?;
        let contents = others
            .remove("contents")
            .filter(|contents| contents.get().starts_with('['))
            .ok_or("the saved request has no contents")?;
        if let (Some(limit), Some(config)) = (max_tokens, others.get_mut("generationConfig")) {
            if let Some(lowered) = lowered(config.get(), limit).map_err(unreadable)? {
                *config = lowered;
            }
        }
        let mut body = Self {
            contents,
            others,
            model_turns: 0,
        };
        body.count_turns()?;
        Ok(body)
    }

    /// This body with `items` after its contents.
    pub(super) fn with(&self, items: &[Value]) -> Result<Self, String> {
        let base = self.contents.get();
        let open = base
            .strip_suffix(']')
            .ok_or("the saved request has no contents")?;
        let mut text = open.to_owned();
        let mut first = open[1..].trim().is_empty();
        for item in items {
            if !first {
                text.push(',');
            }
            first = false;
            text.push_str(&item.to_string());
        }
        text.push(']');
        let mut body = Self {
            contents: RawValue::from_string(text).map_err(unreadable)?,
            others: self.others.clone(),
            model_turns: 0,
        };
        body.count_turns()?;
        Ok(body)
    }

    fn count_turns(&mut self) -> Result<(), String> {
        let turns: Vec<Turn> = serde_json::from_str(self.contents.get()).map_err(unreadable)?;
        self.model_turns = turns
            .iter()
            .filter(|turn| turn.role.as_deref() == Some("model"))
            .count() as u64;
        Ok(())
    }

    pub(crate) fn contents(&self) -> &RawValue {
        &self.contents
    }

    pub(crate) fn member(&self, name: &str) -> Option<&RawValue> {
        self.others.get(name).map(|value| &**value)
    }

    /// How many model turns the contents hold.
    pub(crate) fn model_turns(&self) -> u64 {
        self.model_turns
    }
}

/// `config` with its `maxOutputTokens` replaced by `limit` in place, when that is lower.
fn lowered(config: &str, limit: u64) -> Result<Option<Box<RawValue>>, serde_json::Error> {
    const LIMIT: &str = "maxOutputTokens";
    let members: BTreeMap<String, &RawValue> = serde_json::from_str(config)?;
    let Some(written) = members.get(LIMIT).map(|value| value.get()) else {
        return Ok(None);
    };
    let lower = serde_json::from_str::<u64>(written)
        .ok()
        .and_then(|written| super::super::run_limits::lower(written, limit));
    let Some(limit) = lower else {
        return Ok(None);
    };
    // `written` borrows from `config`, so its place there is the distance between the two.
    let at = written.as_ptr() as usize - config.as_ptr() as usize;
    let text = format!("{}{limit}{}", &config[..at], &config[at + written.len()..]);
    RawValue::from_string(text).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn items_go_after_the_contents_and_every_other_byte_stays() {
        let base = r#"{"tools":[ {"b":1.10} ],"contents":[{"role":"user","parts":[{"n":0.30000000000000004}]}, {"role":"model"} ],"generationConfig":{"z":1,"maxOutputTokens":64000,"a":2}}"#;
        let body = ForkBody::new(base, None).unwrap();
        let extended = body
            .with(&[json!({"role": "user"}), json!({"role": "model"})])
            .unwrap();
        assert_eq!(
            extended.contents().get(),
            r#"[{"role":"user","parts":[{"n":0.30000000000000004}]}, {"role":"model"} ,{"role":"user"},{"role":"model"}]"#
        );
        assert_eq!(extended.model_turns(), 2);
        assert_eq!(extended.member("tools").unwrap().get(), r#"[ {"b":1.10} ]"#);
        let config = |limit| {
            let body = ForkBody::new(base, Some(limit)).unwrap();
            body.member("generationConfig").unwrap().get().to_owned()
        };
        assert_eq!(config(100), r#"{"z":1,"maxOutputTokens":100,"a":2}"#);
        assert_eq!(config(70_000), r#"{"z":1,"maxOutputTokens":64000,"a":2}"#);
    }

    #[test]
    fn a_base_without_a_limit_gets_none_and_one_without_contents_is_refused() {
        let body = ForkBody::new(r#"{"contents":[],"generationConfig":{}}"#, Some(1)).unwrap();
        assert_eq!(body.member("generationConfig").unwrap().get(), "{}");
        let one = body.with(&[json!(1)]);
        assert!(one.is_err(), "an item that is no turn: {one:?}");
        assert!(ForkBody::new("{}", None).is_err());
    }
}
