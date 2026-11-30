//! The user layer is sparse on disk and fully resolved before startup uses it.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub(crate) mod review;

pub(crate) type Env = BTreeMap<String, String>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Problem {
    pub pointer: String,
    pub reason: &'static str,
}

impl Problem {
    pub(crate) fn new(pointer: impl Into<String>, reason: &'static str) -> Self {
        Self {
            pointer: pointer.into(),
            reason,
        }
    }
}

#[derive(Debug)]
pub(crate) struct FileProblem {
    pub path: PathBuf,
    pub problem: Problem,
}

impl FileProblem {
    pub(crate) fn new(path: &Path, problem: Problem) -> Self {
        Self {
            path: path.to_owned(),
            problem,
        }
    }
}

impl std::fmt::Display for FileProblem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Quote the pointer so an empty pointer still identifies the root, and control
        // characters in an unknown key don't turn into extra log lines.
        write!(
            f,
            "{} at {:?}: {}",
            self.path.display(),
            self.problem.pointer,
            self.problem.reason
        )
    }
}

impl std::error::Error for FileProblem {}

pub(crate) fn pointer(parent: &str, key: &str) -> String {
    format!("{parent}/{}", key.replace('~', "~0").replace('/', "~1"))
}

/// Only process entry points resolve the user path. Readers take an explicit path.
pub fn user_path() -> PathBuf {
    PathBuf::from(cortexkit_store_types::resolve_config_home())
        .join("cortexkit")
        .join("thalamus-harness.jsonc")
}

// Keep each Rust field together with its default and schema constraints rather than
// maintaining a separate list of fields in the generated schema.
macro_rules! settings_object {
    ($name:ident { $($(#[$attr:meta])* $field:ident: $ty:ty = $default:expr => $schema:expr),* $(,)? }) => {
        #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(default, deny_unknown_fields)]
        pub(crate) struct $name {
            $($(#[$attr])* pub $field: $ty),*
        }
        impl Default for $name {
            fn default() -> Self {
                Self { $($field: $default),* }
            }
        }
        impl $name {
            fn schema() -> Value {
                let defaults = Self::default();
                json!({
                    "type": "object",
                    "unevaluatedProperties": false,
                    "properties": {
                        $(stringify!($field): $schema(&defaults.$field)),*
                    },
                })
            }
        }
    };
}

settings_object!(Settings {
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    agent_move_streams: bool = false => |value| boolean(value, "Back up agent heads under their session references for moves. Enabling this uploads existing head histories again."),
    carry_containment: bool = true => |value| boolean(value, "Keep held hosts across a module restart when the daemon carries them."),
    payer: Payer = Payer::default() => |_| field(Payer::schema(), "Session billing declarations."),
    opencode2: OpenCode = OpenCode::default() => |_| field(OpenCode::schema(), "OpenCode 2 host settings."),
    pi: Pi = Pi::default() => |_| field(Pi::schema(), "Pi host settings."),
    claude_code: ClaudeCode = ClaudeCode::default() => |_| field(ClaudeCode::schema(), "Claude Code host settings."),
});
settings_object!(Payer {
    declare: Vec<PayerHost> = PayerHost::ALL.to_vec() => |value| field(json!({
        "type": "array", "uniqueItems": true, "default": value,
        "items": optional(json!({"type": "string", "enum": PayerHost::ALL}), "Harness whose sessions are declared."),
    }), "Harnesses whose sessions are declared in the payer feed."),
});
settings_object!(OpenCode {
    enabled: bool = true => |value| boolean(value, "Run OpenCode 2 when installed."),
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    worker_server: bool = false => |value| boolean(value, "Use a separate OpenCode 2 server for new worker sessions."),
    fork_tools: bool = true => fork_tools,
    drain_max_minutes: u32 = crate::config::default_drain_max_minutes() => drain,
    #[serde(skip_serializing_if = "Option::is_none")]
    enabled_providers: Option<Vec<String>> = None => |_: &Option<Vec<String>>| optional(json!({
        "type": "array", "uniqueItems": true,
        "items": optional(json!({"type": "string", "pattern": "^[a-z0-9][a-z0-9-]*$"}), "OpenCode provider ID."),
    }), "Providers to enable, or omit to use the installed logins or launcher defaults."),
    #[serde(deserialize_with = "unique_env")]
    env: Env = Env::new() => env,
});
settings_object!(Pi {
    enabled: bool = true => |value| boolean(value, "Run Pi when installed."),
    fork_tools: bool = true => fork_tools,
    drain_max_minutes: u32 = crate::config::default_drain_max_minutes() => drain,
    sessions_max: u32 = 6 => |value| positive(value, "Maximum number of on-demand Pi processes at once."),
    idle_stop_minutes: u32 = 2 => |value| positive(value, "Minutes before stopping an on-demand Pi with no active run or waiting message."),
    #[serde(deserialize_with = "unique_env")]
    env: Env = Env::new() => env,
});
settings_object!(ClaudeCode {
    enabled: bool = true => |value| boolean(value, "Run Claude Code when installed."),
    fork_tools: bool = true => fork_tools,
});

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PayerHost {
    ClaudeCode,
    Opencode,
    Pi,
}

impl PayerHost {
    const ALL: [Self; 3] = [Self::ClaudeCode, Self::Opencode, Self::Pi];

    pub(crate) fn feed(self) -> &'static str {
        match self {
            Self::ClaudeCode => crate::payer::CLAUDE_CODE,
            Self::Opencode => "opencode",
            Self::Pi => "pi",
        }
    }
}

fn field(mut schema: Value, description: &str) -> Value {
    schema["description"] = json!(description);
    schema["x-ck-apply"] = json!("module_restart");
    schema["x-ck-layers"] = json!(["user"]);
    schema
}

fn optional(mut schema: Value, description: &str) -> Value {
    schema["x-ck-required"] = json!(false);
    field(schema, description)
}

fn boolean(value: &bool, description: &str) -> Value {
    field(json!({"type": "boolean", "default": value}), description)
}

fn fork_tools(value: &bool) -> Value {
    boolean(
        value,
        "Allow opted-in quick questions to use read-only tools.",
    )
}

fn drain(value: &u32) -> Value {
    field(
        json!({"type": "integer", "minimum": 0, "maximum": 60, "default": value}),
        "Minutes a held host may drain before a planned replacement; zero replaces immediately.",
    )
}

fn positive(value: &u32, description: &str) -> Value {
    field(
        json!({"type": "integer", "minimum": 1, "maximum": u32::MAX, "default": value}),
        description,
    )
}

fn env(value: &Env) -> Value {
    field(
        json!({
            "type": "object", "unevaluatedProperties": false, "default": value,
            "patternProperties": {
                "^[A-Z][A-Z0-9_]*$": optional(json!({"type": "string"}), "Environment variable value.")
            },
        }),
        "Extra environment variables for this host; card variables take precedence.",
    )
}

fn unique_env<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Env, D::Error> {
    struct Unique;
    impl<'de> serde::de::Visitor<'de> for Unique {
        type Value = Env;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a map of unique variable names to strings")
        }

        fn visit_map<M: serde::de::MapAccess<'de>>(self, mut entries: M) -> Result<Env, M::Error> {
            let mut env = Env::new();
            while let Some((key, value)) = entries.next_entry()? {
                if env.insert(key, value).is_some() {
                    return Err(serde::de::Error::custom(
                        "repeated environment variable name",
                    ));
                }
            }
            Ok(env)
        }
    }
    deserializer.deserialize_map(Unique)
}

pub(crate) fn schema() -> Value {
    let mut schema = field(
        Settings::schema(),
        "Thalamus (Third-Party Harnesses) settings.",
    );
    schema["$schema"] = json!("https://json-schema.org/draft/2020-12/schema");
    schema
}

pub(crate) fn read(path: &Path) -> Result<Settings, FileProblem> {
    if !path.is_absolute() {
        return Err(FileProblem::new(
            path,
            Problem::new("", "user settings path must be absolute"),
        ));
    }
    let result = match std::fs::read_to_string(path) {
        Ok(text) => parse(&text),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Settings::default()),
        Err(_) => Err(Problem::new("", "cannot read user settings as UTF-8")),
    };
    result.map_err(|problem| FileProblem::new(path, problem))
}

pub(crate) fn parse(text: &str) -> Result<Settings, Problem> {
    parse_layer(text).map(|(_, settings)| settings)
}

pub(crate) fn parse_layer(text: &str) -> Result<(Value, Settings), Problem> {
    let json = subc_jsonc::jsonc_to_json(text).map_err(|_| Problem::new("", "invalid JSONC"))?;
    let value: Value =
        serde_json::from_str(&json).map_err(|_| Problem::new("", "invalid JSONC"))?;
    validate(&value)?;
    // Deserialize the original normalized document, not the Value projection, so
    // duplicate struct fields aren't silently collapsed by the JSON object parser.
    let settings = serde_json::from_str(&json)
        .map_err(|_| Problem::new("", "invalid or repeated settings field"))?;
    check(&settings)?;
    Ok((value, settings))
}

/// Approved views are already normalized; the module must not fill in defaults for
/// keys the daemon did not deliver, except for opt-in settings added since approval.
pub(crate) fn from_effective(value: &Value) -> Result<Settings, Problem> {
    validate(value)?;
    let mut view = value.clone();
    // The daemon writes these defaults explicitly, but settings serialization omits
    // them so an earlier approved view still round-trips.
    if let Some(fields) = view.as_object_mut() {
        if fields.get("agent_move_streams") == Some(&Value::Bool(false)) {
            fields.remove("agent_move_streams");
        }
    }
    if let Some(opencode2) = view.get_mut("opencode2").and_then(Value::as_object_mut) {
        if opencode2.get("worker_server") == Some(&Value::Bool(false)) {
            opencode2.remove("worker_server");
        }
    }
    let settings = serde_json::from_value(view.clone())
        .map_err(|_| Problem::new("", "invalid effective settings"))?;
    if serde_json::to_value(&settings).expect("settings serialize") != view {
        return Err(Problem::new("", "effective settings are not normalized"));
    }
    check(&settings)?;
    Ok(settings)
}

#[test]
fn worker_server_accepts_an_enabled_settings_file_and_approved_view() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("thalamus-harness.jsonc");
    std::fs::write(&path, r#"{ "opencode2": { "worker_server": true } }"#).unwrap();
    let settings = read(&path).unwrap();
    let approved = serde_json::to_value(&settings).unwrap();
    assert_eq!(approved["opencode2"]["worker_server"], true);
    assert_eq!(from_effective(&approved).unwrap(), settings);
}

pub(crate) fn validate(value: &Value) -> Result<(), Problem> {
    use jsonschema::error::ValidationErrorKind;
    static VALIDATOR: LazyLock<jsonschema::Validator> = LazyLock::new(|| {
        jsonschema::draft202012::new(&schema()).expect("the built-in settings schema is valid")
    });
    VALIDATOR.validate(value).map_err(|error| {
        let at = error.instance_path().to_string();
        match error.kind() {
            ValidationErrorKind::UnevaluatedProperties { unexpected } => Problem::new(
                pointer(&at, &unexpected[0]),
                "unknown field or invalid variable name",
            ),
            ValidationErrorKind::UniqueItems => Problem::new(at, "list entries must be unique"),
            _ => Problem::new(at, "does not match the settings schema"),
        }
    })
}

/// Checks shared by every settings source. Values never appear in the diagnostics.
pub(crate) fn check(settings: &Settings) -> Result<(), Problem> {
    for (host, vars) in [
        ("opencode2", &settings.opencode2.env),
        ("pi", &settings.pi.env),
    ] {
        for (name, value) in vars {
            let reason = if selects_code(name) {
                "variable selects executable code"
            } else if vault_name(name) {
                "variable names a vault connection or enrollment"
            } else if (host == "opencode2"
                && thalamus_harness_opencode::host::LAUNCH_ENV.owns(name))
                || (host == "pi" && crate::config::HEAD_LAUNCH_ENV.owns(name))
            {
                "variable belongs to the host launcher"
            } else if matches!(
                name.rsplit('_').next(),
                Some("KEY" | "TOKEN" | "SECRET" | "PASSWORD")
            ) {
                "variable name looks like a credential"
            } else if value.contains('\0') {
                "variable value contains NUL"
            } else if value.contains("{env:") || value.contains("{file:") {
                "variable value contains an expansion token"
            } else {
                continue;
            };
            return Err(Problem::new(pointer(&format!("/{host}/env"), name), reason));
        }
    }
    Ok(())
}

fn selects_code(name: &str) -> bool {
    name.starts_with("DYLD_")
        || name.starts_with("LD_")
        || matches!(
            name,
            "NODE_OPTIONS"
                | "NODE_PATH"
                | "PYTHONPATH"
                | "PYTHONHOME"
                | "PYTHONSTARTUP"
                | "PERL5LIB"
                | "RUBYOPT"
                | "RUBYLIB"
                | "BASH_ENV"
                | "ENV"
        )
}

fn vault_name(name: &str) -> bool {
    matches!(name, "CLAUSTRUM_SUBC_CONNECTION" | "SUBC_CONNECTION_FILE")
        || name.ends_with("_CLAUSTRUM_CONNECTION_FILE")
        || name.ends_with("_CLAUSTRUM_ENROLLMENT_FILE")
}

#[cfg(test)]
mod tests;
