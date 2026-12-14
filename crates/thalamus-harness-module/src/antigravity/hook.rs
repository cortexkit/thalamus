//! Command hook used by the private Antigravity customization.

use serde_json::{json, Value};
use std::io::{self, Read, Write};
use std::path::Path;

pub(crate) const COMMAND: &str = "antigravity-pre-tool-use";
const PLAN_TOOLS: &str = "thalamus-plan-tools.json";

pub(super) fn install(config: &Path, image: &Path, tools: &[String]) -> io::Result<()> {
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
    let hooks = json!({
        "thalamus-tool-gate": {
            "PreToolUse": [{
                "matcher": "^(manage_task|list_resources|read_resource)$",
                "hooks": [{"type": "command", "command": format!("{quoted} {COMMAND}"), "timeout": 5}]
            }]
        }
    });
    use crate::claude_code::process::write_private;
    write_private(&config.join(PLAN_TOOLS), &serde_json::to_vec(tools)?)?;
    write_private(&config.join("hooks.json"), &serde_json::to_vec(&hooks)?)
}

fn decide(input: &Value, tools: &[String]) -> Value {
    match input.pointer("/toolCall/name").and_then(Value::as_str) {
        Some("list_resources" | "read_resource") => json!({"decision": "allow"}),
        Some("manage_task") => {
            let reason = if tools.is_empty() {
                "manage_task is disabled; there are no tools in this plan".to_owned()
            } else {
                format!(
                    "manage_task is disabled; use the plan's tools: {}",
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
    if !args.is_empty() {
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
    serde_json::to_writer(&mut stdout, &decide(&input, &tools))?;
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
        );
        assert_eq!(answer["decision"], "deny");
        assert_eq!(
            answer["reason"],
            "manage_task is disabled; use the plan's tools: consult, finish"
        );
        assert_eq!(
            decide(&json!({"toolCall":{"name":"list_resources"}}), &[]),
            json!({"decision":"allow"})
        );
        assert_eq!(
            decide(&json!({"toolCall":{"name":"read_resource"}}), &[]),
            json!({"decision":"allow"})
        );
        assert_eq!(decide(&json!({}), &[])["decision"], "deny");
    }
}
