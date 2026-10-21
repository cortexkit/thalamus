//! OpenCode 1.18.35's built-in tools, and the prompt switches that keep them out of a
//! module-launched session's requests.
//!
//! A session's whole tool surface is its plan's tool items, which the bridge plugin registers
//! as plugin tools. OpenCode adds its own built-ins beside them
//! (`ToolRegistry`, packages/opencode/src/tool/registry.ts:207-246), and a plugin tool with a
//! built-in's id replaces that built-in, because the registry lists built-ins first and the
//! session's tool record is filled in that order (registry.ts:256-259,
//! packages/opencode/src/session/tools.ts:92-99). So every built-in id the plan did not
//! register is switched off.
//!
//! The switch is OpenCode 1's `tools` prompt input. OpenCode drops a tool from the request
//! when the latest user message switched it off, by its exact id (`resolveTools`,
//! packages/opencode/src/session/llm/request.ts:210-216). The same input also replaces the
//! session's permission rules with one rule per switch (packages/opencode/src/session/prompt.ts:1060-1067),
//! and OpenCode checks `write` and `apply_patch` under the `edit` permission
//! (`Permission.disabled`, packages/opencode/src/permission/index.ts:204-214). Switching off
//! `edit` therefore also hides a plan tool named `write` or `apply_patch`; a plan that
//! registers those without `edit` loses them rather than letting the built-in `edit` through.

use serde_json::{json, Map, Value};

/// Every tool id OpenCode 1.18.35 can put in a session's tool record itself and offer to
/// the model, each checked against the pinned source. `question` is offered to the `cli`
/// client, `websearch` with a search provider, `execute`, `lsp` and `plan_exit` behind
/// experimental flags, and the three MCP resource tools when an MCP server offers
/// resources (session/tools.ts:27-31); all are switched off regardless.
///
/// OpenCode's internal `invalid` tool (tool/invalid.ts:9) is deliberately absent and never
/// switched off. OpenCode never offers it to the model (`activeTools` leaves it out,
/// packages/opencode/src/session/llm.ts:317); it is where OpenCode routes a call to a tool
/// the session does not have, so the model gets an error result it can read
/// (`experimental_repairToolCall`, llm.ts:296-311). Without it, one call to an unknown
/// tool, such as a switched-off built-in, fails the whole run.
pub const OPENCODE1_BUILTIN_TOOLS: &[&str] = &[
    "question",    // tool/question.ts:14
    "bash",        // tool/shell/id.ts:16
    "read",        // tool/read.ts:64
    "glob",        // tool/glob.ts:17
    "grep",        // tool/grep.ts:20
    "edit",        // tool/edit.ts:58
    "write",       // tool/write.ts:27
    "task",        // tool/task.ts:81
    "webfetch",    // tool/webfetch.ts:24
    "todowrite",   // tool/todo.ts:14
    "websearch",   // tool/websearch.ts:99
    "skill",       // tool/skill.ts:12
    "apply_patch", // tool/apply_patch.ts:22
    "execute",     // tool/code-mode.ts:12
    "lsp",         // tool/lsp.ts:37
    "plan_exit",   // tool/plan.ts:15
    "list_mcp_resources",
    "list_mcp_resource_templates",
    "read_mcp_resource",
];

/// The `tools` prompt input for a session whose plan registered the tools named `granted`:
/// every built-in not among them switched off, plus `*` when the session was admitted with
/// no tools at all (its rule then denies every tool, the plan's included).
pub fn prompt_tools(granted: &[String], no_tools: bool) -> Value {
    let mut switches = Map::new();
    if no_tools {
        switches.insert("*".into(), json!(false));
    }
    for id in OPENCODE1_BUILTIN_TOOLS {
        if !granted.iter().any(|name| name == id) {
            switches.insert((*id).into(), json!(false));
        }
    }
    Value::Object(switches)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_ungranted_builtin_is_switched_off_and_granted_names_are_left_alone() {
        let all = prompt_tools(&[], false);
        let off: Vec<&str> = all
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        let mut expected = OPENCODE1_BUILTIN_TOOLS.to_vec();
        expected.sort();
        let mut sorted = off.clone();
        sorted.sort();
        assert_eq!(sorted, expected);
        assert!(all.as_object().unwrap().values().all(|v| v == false));
        for required in [
            "bash",
            "read",
            "edit",
            "write",
            "glob",
            "grep",
            "webfetch",
            "task",
            "todowrite",
            "question",
            "skill",
            "apply_patch",
            "websearch",
        ] {
            assert_eq!(all[required], false, "{required} is not switched off");
        }

        let granted = ["read".to_owned(), "bash".to_owned(), "outline".to_owned()];
        let some = prompt_tools(&granted, false);
        for name in &granted {
            assert!(some.get(name).is_none(), "granted {name} was switched off");
        }
        assert_eq!(some["edit"], false);
        assert!(some.get("*").is_none());

        let none = prompt_tools(&granted, true);
        assert_eq!(none["*"], false);
        assert_eq!(none["edit"], false);
    }

    #[test]
    fn opencodes_invalid_tool_is_never_switched_off() {
        for granted in [vec![], vec!["read".to_owned()], vec!["invalid".to_owned()]] {
            for no_tools in [false, true] {
                assert!(
                    prompt_tools(&granted, no_tools).get("invalid").is_none(),
                    "invalid switched off for {granted:?}, no_tools={no_tools}"
                );
            }
        }
        assert!(!OPENCODE1_BUILTIN_TOOLS.contains(&"invalid"));
    }
}
