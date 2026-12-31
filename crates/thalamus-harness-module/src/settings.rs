//! The user layer is sparse on disk and fully resolved before startup uses it.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::harness_versions::Harness;
use personal::PersonalApps;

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

// After the macro, which it uses.
pub(crate) mod personal;

settings_object!(Settings {
    // Expert: carrying hosts across restarts is a deployment-level decision.
    carry_containment: bool = true => |value| level(boolean(
        value,
        "Keep chats running during an update",
        "Answers in OpenCode 2 and Pi go on while Third-Party Harnesses restarts or is updated.",
    ), "expert"),
    // Expert: billing declarations belong to deployment owners. `declare` inherits this level.
    payer: Payer = Payer::default() => |_| level(titled(
        Payer::schema(),
        "Counting costs",
        "How the use of your chat programs is counted.",
    ), "expert"),
    // Simple: the desktop Settings switch shows one toggle per harness.
    opencode2: OpenCode = OpenCode::default() => |_| level(titled(
        OpenCode::schema(),
        "OpenCode 2",
        "How CortexKit runs chats in OpenCode 2.",
    ), "simple"),
    pi: Pi = Pi::default() => |_| level(titled(
        Pi::schema(),
        "Pi",
        "How CortexKit runs chats in Pi.",
    ), "simple"),
    claude_code: ClaudeCode = ClaudeCode::default() => |_| level(titled(
        ClaudeCode::schema(),
        "Claude Code",
        "How CortexKit runs chats in Claude Code.",
    ), "simple"),
    antigravity: Antigravity = Antigravity::default() => |_| level(titled(
        Antigravity::schema(),
        "Antigravity",
        "How CortexKit runs chats in Antigravity.",
    ), "simple"),
    #[serde(deserialize_with = "unique_keys")]
    personal_apps: PersonalApps = PersonalApps::new() => |_| level(personal::schema(), "advanced"),
});

impl Settings {
    /// Whether a module that runs with these settings has to start anew for `other`. What
    /// applies while it runs doesn't count.
    pub(crate) fn needs_a_start_for(&self, other: &Self) -> bool {
        let mut taken = self.clone();
        taken.personal_apps.clone_from(&other.personal_apps);
        taken != *other
    }

    /// The harnesses that the person switched off.
    pub(crate) fn switched_off(&self) -> impl Iterator<Item = Harness> {
        [
            (Harness::ClaudeCode, self.claude_code.enabled),
            (Harness::Antigravity, self.antigravity.enabled),
            (Harness::OpenCode, self.opencode2.enabled),
            (Harness::Pi, self.pi.enabled),
        ]
        .into_iter()
        .filter_map(|(harness, on)| (!on).then_some(harness))
    }
}

settings_object!(Payer {
    // No tag: this setting inherits the payer group's expert level.
    declare: Vec<PayerHost> = PayerHost::DEFAULT.to_vec() => |value| titled(json!({
        "type": "array", "uniqueItems": true, "default": value,
        "items": optional(json!({"type": "string", "enum": PayerHost::ALL}), "Host whose sessions are declared."),
    }), "Programs whose costs are counted", "Third-Party Harnesses tells Spending Tracker about the chats of these programs. This doesn't switch a program on or off."),
});
settings_object!(OpenCode {
    enabled: bool = true => |value| level(boolean(value, "Run OpenCode 2", "Run OpenCode 2 when it is installed."), "simple"),
    worker_server: bool = false => |value| level(boolean(
        value,
        "Separate OpenCode 2 for workers",
        "New workers run in an OpenCode 2 of their own, so that they don't slow down your Fonsos.",
    ), "expert"),
    fork_tools: bool = true => |value| level(fork_tools(value), "advanced"),
    drain_max_minutes: u32 = crate::config::default_drain_max_minutes() => |value| level(drain(value), "advanced"),
    #[serde(skip_serializing_if = "Option::is_none")]
    enabled_providers: Option<Vec<String>> = None => |_: &Option<Vec<String>>| level(optional_titled(json!({
        "type": "array", "uniqueItems": true,
        "items": optional(json!({"type": "string", "pattern": "^[a-z0-9][a-z0-9-]*$"}), "OpenCode provider ID."),
    }), "AI providers in OpenCode 2", "Offer only the models of these providers. Without this setting, OpenCode 2 offers every provider that it can sign in to."), "advanced"),
    #[serde(deserialize_with = "unique_keys")]
    env: Env = Env::new() => |value| level(env(value), "expert"),
});
settings_object!(Pi {
    enabled: bool = true => |value| level(boolean(value, "Run Pi", "Run Pi when it is installed."), "simple"),
    fork_tools: bool = true => |value| level(fork_tools(value), "advanced"),
    drain_max_minutes: u32 = crate::config::default_drain_max_minutes() => |value| level(drain(value), "advanced"),
    sessions_max: u32 = 6 => |value| level(positive(
        value,
        "Most Pi programs at once",
        "Each chat in Pi has a Pi of its own. When there are more chats than this, the ones idle the longest are stopped until their next message. At least 1.",
    ), "advanced"),
    idle_stop_minutes: u32 = 2 => |value| level(positive(
        value,
        "Stop an idle Pi after (minutes)",
        "A Pi that has had nothing to do for this long is stopped. It starts again with the next message. At least 1.",
    ), "advanced"),
    #[serde(deserialize_with = "unique_keys")]
    env: Env = Env::new() => |value| level(env(value), "expert"),
});
settings_object!(ClaudeCode {
    enabled: bool = true => |value| level(boolean(value, "Run Claude Code", "Run Claude Code when it is installed."), "simple"),
    fork_tools: bool = true => |value| level(fork_tools(value), "advanced"),
});

settings_object!(Antigravity {
    enabled: bool = true => |value| level(boolean(value, "Run Antigravity", "Run Antigravity when it is installed."), "simple"),
    fork_tools: bool = true => |value| level(fork_tools(value), "advanced"),
});

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PayerHost {
    Antigravity,
    ClaudeCode,
    Opencode,
    Pi,
}

impl PayerHost {
    const DEFAULT: [Self; 4] = Self::ALL;
    const ALL: [Self; 4] = [
        Self::Antigravity,
        Self::ClaudeCode,
        Self::Opencode,
        Self::Pi,
    ];

    pub(crate) fn feed(self) -> &'static str {
        match self {
            Self::Antigravity => crate::payer::ANTIGRAVITY,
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

/// The desktop Settings screen shows a setting under its level (Simple, Advanced,
/// Expert). A setting without a tag inherits the nearest tagged group above it,
/// so only tag a setting that differs from its group.
fn level(mut schema: Value, level: &'static str) -> Value {
    schema["x-ck-level"] = json!(level);
    schema
}

fn titled(mut schema: Value, title: &str, description: &str) -> Value {
    schema["title"] = json!(title);
    field(schema, description)
}

fn optional(mut schema: Value, description: &str) -> Value {
    schema["x-ck-required"] = json!(false);
    field(schema, description)
}

fn optional_titled(mut schema: Value, title: &str, description: &str) -> Value {
    schema["x-ck-required"] = json!(false);
    titled(schema, title, description)
}

fn boolean(value: &bool, title: &str, description: &str) -> Value {
    titled(
        json!({"type": "boolean", "default": value}),
        title,
        description,
    )
}

fn fork_tools(value: &bool) -> Value {
    boolean(
        value,
        "Tools for quick questions",
        "A quick question may look things up with tools that change nothing, when the app asks for that.",
    )
}

fn drain(value: &u32) -> Value {
    titled(
        json!({"type": "integer", "minimum": 0, "maximum": 60, "default": value}),
        "Longest wait before a restart (minutes)",
        "When an update has to restart this program, answers that are being written get this long to finish. From 0 to 60; 0 restarts it at once.",
    )
}

fn positive(value: &u32, title: &str, description: &str) -> Value {
    titled(
        json!({"type": "integer", "minimum": 1, "maximum": u32::MAX, "default": value}),
        title,
        description,
    )
}

fn env(value: &Env) -> Value {
    titled(
        json!({
            "type": "object", "unevaluatedProperties": false, "default": value,
            "patternProperties": {
                "^[A-Z][A-Z0-9_]*$": optional(json!({"type": "string"}), "Environment variable value.")
            },
        }),
        "Environment variables",
        "The program starts with these variables. Where CortexKit sets the same one, CortexKit's value counts.",
    )
}

/// A map whose file names no key twice. The JSON reader would keep the last one and lose what
/// the person wrote before.
fn unique_keys<'de, D: serde::Deserializer<'de>, V: Deserialize<'de>>(
    deserializer: D,
) -> Result<BTreeMap<String, V>, D::Error> {
    struct Unique<V>(std::marker::PhantomData<V>);
    impl<'de, V: Deserialize<'de>> serde::de::Visitor<'de> for Unique<V> {
        type Value = BTreeMap<String, V>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a map of unique names")
        }

        fn visit_map<M: serde::de::MapAccess<'de>>(
            self,
            mut entries: M,
        ) -> Result<Self::Value, M::Error> {
            let mut map = BTreeMap::new();
            while let Some((key, value)) = entries.next_entry()? {
                if map.insert(key, value).is_some() {
                    return Err(serde::de::Error::custom("repeated name"));
                }
            }
            Ok(map)
        }
    }
    deserializer.deserialize_map(Unique(std::marker::PhantomData))
}

pub(crate) fn schema() -> Value {
    let mut schema = field(
        Settings::schema(),
        "Thalamus (Third-Party Harnesses) settings.",
    );
    // Every section says how it applies. The root allows a section that applies at once only
    // when it is marked so itself.
    schema["x-ck-apply"] = json!("live");
    for (host, fields) in [
        (
            "opencode2",
            &[
                "worker_server",
                "fork_tools",
                "drain_max_minutes",
                "enabled_providers",
                "env",
            ][..],
        ),
        (
            "pi",
            &[
                "fork_tools",
                "drain_max_minutes",
                "sessions_max",
                "idle_stop_minutes",
                "env",
            ][..],
        ),
        ("claude_code", &["fork_tools"][..]),
        ("antigravity", &["fork_tools"][..]),
    ] {
        for field in fields {
            schema["properties"][host]["properties"][field]["x-ck-shown-when"] =
                json!({"setting": format!("/{host}/enabled"), "equals": true});
        }
    }
    schema["$schema"] = json!("https://json-schema.org/draft/2020-12/schema");
    schema
}

/// The person's settings, refused as a whole for the first thing that is wrong in the file.
pub(crate) fn read(path: &Path) -> Result<Settings, FileProblem> {
    read_as(path, parse)
}

/// The person's settings and what the file has that this version doesn't know, which is left
/// out. A newer version, which this computer has gone back from, can have written it, and it
/// must not keep every agent from starting. A known setting with a wrong value still does.
pub(crate) fn read_known(path: &Path) -> Result<(Settings, Vec<Problem>), FileProblem> {
    read_as(path, parse_known)
}

fn read_as<T: Default>(
    path: &Path,
    parse: impl FnOnce(&str) -> Result<T, Problem>,
) -> Result<T, FileProblem> {
    if !path.is_absolute() {
        return Err(FileProblem::new(
            path,
            Problem::new("", "user settings path must be absolute"),
        ));
    }
    let result = match std::fs::read_to_string(path) {
        Ok(text) => parse(&text),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(T::default()),
        Err(_) => Err(Problem::new("", "cannot read user settings as UTF-8")),
    };
    result.map_err(|problem| FileProblem::new(path, problem))
}

pub(crate) fn parse_known(text: &str) -> Result<(Settings, Vec<Problem>), Problem> {
    match parse(text) {
        Err(problem) if problem.reason == UNKNOWN => {}
        settings => return settings.map(|settings| (settings, Vec::new())),
    }
    let mut value = document(text)?;
    let mut left_out = Vec::new();
    while let Err(problem) = validate(&value) {
        if problem.reason != UNKNOWN || remove(&mut value, &problem.pointer).is_none() {
            return Err(problem);
        }
        left_out.push(Problem::new(problem.pointer, LEFT_OUT));
    }
    let settings = serde_json::from_value(value)
        .map_err(|_| Problem::new("", "invalid or repeated settings field"))?;
    check(&settings)?;
    Ok((settings, left_out))
}

fn document(text: &str) -> Result<Value, Problem> {
    let invalid = |_| Problem::new("", "invalid JSONC");
    let json = subc_jsonc::jsonc_to_json(text).map_err(|_| invalid(()))?;
    serde_json::from_str(&json).map_err(|_| invalid(()))
}

const UNKNOWN: &str = "this version doesn't know this setting";
const LEFT_OUT: &str = "this version doesn't know this setting and leaves it out";

pub(crate) fn parse(text: &str) -> Result<Settings, Problem> {
    parse_layer(text).map(|(_, settings)| settings)
}

pub(crate) fn parse_layer(text: &str) -> Result<(Value, Settings), Problem> {
    let (value, settings) = parse_declared(text)?;
    check(&settings)?;
    Ok((value, settings))
}

/// Parse the declared settings schema, before applying the module's own launch rules.
pub(crate) fn parse_declared(text: &str) -> Result<(Value, Settings), Problem> {
    let json = subc_jsonc::jsonc_to_json(text).map_err(|_| Problem::new("", "invalid JSONC"))?;
    let value: Value =
        serde_json::from_str(&json).map_err(|_| Problem::new("", "invalid JSONC"))?;
    validate(&value)?;
    // Deserialize the original normalized document, not the Value projection, so
    // duplicate struct fields aren't silently collapsed by the JSON object parser.
    let settings = serde_json::from_str(&json)
        .map_err(|_| Problem::new("", "invalid or repeated settings field"))?;
    Ok((value, settings))
}

/// Approved views are already normalized; the module must not fill in defaults for
/// keys the daemon did not deliver, except defaults introduced after a view was approved.
pub(crate) fn from_effective(value: &Value) -> Result<Settings, Problem> {
    validate(value)?;
    let mut view = value.clone();
    // A view approved before this setting existed gets its default.
    if let Some(opencode2) = view.get_mut("opencode2").and_then(Value::as_object_mut) {
        opencode2
            .entry("worker_server")
            .or_insert_with(|| json!(OpenCode::default().worker_server));
    }
    if let Some(view) = view.as_object_mut() {
        // An older approved view cannot enable a host it did not describe.
        let antigravity = view
            .entry("antigravity")
            .or_insert_with(|| json!({"enabled": false}));
        if let Some(antigravity) = antigravity.as_object_mut() {
            antigravity
                .entry("fork_tools")
                .or_insert_with(|| json!(Antigravity::default().fork_tools));
        }
        view.entry("personal_apps").or_insert_with(|| json!({}));
    }
    let settings = serde_json::from_value(view.clone())
        .map_err(|_| Problem::new("", "invalid effective settings"))?;
    if serde_json::to_value(&settings).expect("settings serialize") != view {
        return Err(Problem::new("", "effective settings are not normalized"));
    }
    check(&settings)?;
    Ok(settings)
}

/// What this version can use of `approved`, a view that [`from_effective`] refuses. A newer
/// version, which this computer has gone back from, can have had it approved with settings that
/// this one doesn't know. Every other setting stays as the person chose it: the defaults alone
/// would start programs that are switched off.
pub(crate) fn usable(approved: &Value) -> Option<Settings> {
    let mut view = approved.clone();
    let members = view.as_object_mut()?;
    if members.is_empty() {
        return None; // It says nothing that the person chose.
    }
    // As in `from_effective`, an older view enables no host that it doesn't describe.
    members
        .entry("antigravity")
        .or_insert_with(|| json!({"enabled": false}));
    loop {
        let settings = validate(&view).and_then(|()| {
            let settings = serde_json::from_value(view.clone())
                .map_err(|_| Problem::new("", "invalid effective settings"))?;
            check(&settings)?;
            Ok(settings)
        });
        match settings {
            Ok(settings) => return Some(settings),
            Err(problem) => remove(&mut view, &problem.pointer)?,
        }
    }
}

/// Take what `pointer` names out of `view`. `None` when that is nothing or all of it.
fn remove(view: &mut Value, pointer: &str) -> Option<()> {
    let (parent, key) = pointer.rsplit_once('/')?;
    let key = key.replace("~1", "/").replace("~0", "~");
    match view.pointer_mut(parent)? {
        Value::Object(members) => members.remove(&key).map(drop),
        Value::Array(items) => {
            let index = key.parse().ok().filter(|index| *index < items.len())?;
            items.remove(index);
            Some(())
        }
        _ => None,
    }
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
                // The one list whose names the person makes up themselves.
                if at.ends_with("/env") {
                    "invalid variable name"
                } else {
                    UNKNOWN
                },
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
