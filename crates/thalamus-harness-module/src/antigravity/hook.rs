//! Command hook used by the private Antigravity customization.

use serde_json::{json, Value};
use std::io::{self, Read, Write};
use std::path::Path;

pub(crate) const COMMAND: &str = "antigravity-pre-tool-use";
const PLAN_TOOLS: &str = "thalamus-plan-tools.json";
/// The hook's one argument, in a session started without tools (`tools: []`): none of the
/// agent's own tools runs there.
const NO_TOOLS: &str = "no-tools";

/// `tools` are the plan's tools the session is offered, and `no_tools` says that it was
/// started without tools.
pub(super) fn install(
    config: &Path,
    image: &Path,
    tools: &[String],
    no_tools: bool,
) -> io::Result<()> {
    let image = image.to_str().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "Antigravity hook needs a UTF-8 module path",
        )
    })?;
    #[cfg(unix)]
    let quoted = format!("'{}'", image.replace('\'', "'\\''"));
    #[cfg(windows)]
    let quoted = {
        // Shell expansion must not turn a module filename into a command.
        if image.contains(['%', '!', '"', '\r', '\n']) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "unsafe Antigravity hook image path",
            ));
        }
        format!("\"{image}\"")
    };
    let argument = if no_tools {
        format!(" {NO_TOOLS}")
    } else {
        String::new()
    };
    let hooks = json!({
        "thalamus-tool-gate": {
            "PreToolUse": [{
                "matcher": "^(manage_task|list_resources|read_resource)$",
                "hooks": [{"type": "command", "command": format!("{quoted} {COMMAND}{argument}"), "timeout": 5}]
            }]
        }
    });
    use crate::claude_code::process::write_private;
    write_private(&config.join(PLAN_TOOLS), &serde_json::to_vec(tools)?)?;
    write_private(&config.join("hooks.json"), &serde_json::to_vec(&hooks)?)
}

fn decide(input: &Value, tools: &[String], no_tools: bool) -> Value {
    match input.pointer("/toolCall/name").and_then(Value::as_str) {
        Some("list_resources" | "read_resource") if !no_tools => json!({"decision": "allow"}),
        Some(name @ ("manage_task" | "list_resources" | "read_resource")) => {
            let reason = if tools.is_empty() {
                format!("{name} is disabled; there are no tools in this plan")
            } else {
                format!(
                    "{name} is disabled; use the plan's tools: {}",
                    tools.join(", ")
                )
            };
            json!({"decision": "deny", "reason": reason})
        }
        _ => json!({"decision": "deny", "reason": "invalid Antigravity tool hook input"}),
    }
}

/// Internal entry point. Reads only the private tool-name list and one hook frame.
pub fn run(args: Vec<std::ffi::OsString>) -> io::Result<()> {
    let no_tools = args == [NO_TOOLS];
    if !args.is_empty() && !no_tools {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "unexpected Antigravity hook arguments",
        ));
    }
    const LIMIT: u64 = 1024 * 1024;
    let mut bytes = Vec::new();
    io::stdin().lock().take(LIMIT + 1).read_to_end(&mut bytes)?;
    let input = if bytes.len() as u64 <= LIMIT {
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    } else {
        Value::Null
    };
    let tools = std::env::var_os("GEMINI_HOME")
        .and_then(|path| std::fs::read(Path::new(&path).join("config").join(PLAN_TOOLS)).ok())
        .and_then(|bytes| serde_json::from_slice::<Vec<String>>(&bytes).ok())
        .unwrap_or_default();
    let mut stdout = io::stdout().lock();
    serde_json::to_writer(&mut stdout, &decide(&input, &tools, no_tools))?;
    writeln!(stdout)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn antigravity_hook_denies_task_manager_and_names_plan_tools() {
        let answer = decide(
            &json!({"toolCall":{"name":"manage_task"}}),
            &["consult".into(), "finish".into()],
            false,
        );
        assert_eq!(answer["decision"], "deny");
        assert_eq!(
            answer["reason"],
            "manage_task is disabled; use the plan's tools: consult, finish"
        );
        assert_eq!(
            decide(&json!({"toolCall":{"name":"list_resources"}}), &[], false),
            json!({"decision":"allow"})
        );
        assert_eq!(
            decide(&json!({"toolCall":{"name":"read_resource"}}), &[], false),
            json!({"decision":"allow"})
        );
        assert_eq!(decide(&json!({}), &[], false)["decision"], "deny");
    }

    /// The model isn't offered the agent's own tools in a session without tools. A call it
    /// makes anyway isn't run.
    #[test]
    fn antigravity_hook_runs_nothing_in_a_session_without_tools() {
        for name in ["manage_task", "list_resources", "read_resource"] {
            assert_eq!(
                decide(&json!({"toolCall":{"name":name}}), &[], true),
                json!({"decision":"deny",
                    "reason":format!("{name} is disabled; there are no tools in this plan")})
            );
        }
        let dir = tempfile::tempdir().unwrap();
        for (no_tools, ends) in [
            (true, "antigravity-pre-tool-use no-tools"),
            (false, COMMAND),
        ] {
            install(dir.path(), Path::new("/ck"), &[], no_tools).unwrap();
            let hooks: Value =
                serde_json::from_slice(&std::fs::read(dir.path().join("hooks.json")).unwrap())
                    .unwrap();
            let command = &hooks["thalamus-tool-gate"]["PreToolUse"][0]["hooks"][0]["command"];
            assert!(command.as_str().unwrap().ends_with(ends), "{command}");
        }
    }
}
