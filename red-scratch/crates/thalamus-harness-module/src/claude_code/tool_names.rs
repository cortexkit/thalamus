//! The names a Claude Code session's plan tools carry on each side of the gateway.
//!
//! Claude Code reaches the plan's tools through the one MCP server the module serves, named
//! [`SERVER`], so Claude Code knows each of them as `mcp__thalamus__<name>`. The model sees
//! the plan's own names, as it does on every other host: the gateway removes the prefix in
//! every request (the tool list, every earlier tool call in the history, `tool_choice`), and
//! puts it back on each tool call in the response stream, so Claude Code finds its tool and
//! stores the prefixed name. Reads of the session file remove it the same way, so a reader
//! sees what the model saw. One rule here serves all three.

/// The name of the MCP server the module serves a session's plan tools from.
pub const SERVER: &str = "thalamus";

/// The `--allowedTools` rule that allows every tool [`SERVER`] lists, also one it lists
/// only after the session started: a rule naming each tool would leave a tool added later
/// refused under `--permission-mode dontAsk`.
pub const SERVER_RULE: &str = "mcp__thalamus";

/// What Claude Code puts before a tool name it took from [`SERVER`].
const PREFIX: &str = "mcp__thalamus__";

/// The name the model sees for the tool Claude Code calls `claude_name`, or `None` when the
/// name isn't one of [`SERVER`]'s, which is then left as it is.
pub fn model_name(claude_name: &str) -> Option<&str> {
    claude_name
        .strip_prefix(PREFIX)
        .filter(|name| !name.is_empty())
}

/// The name Claude Code knows the plan tool `model_name` by.
pub fn claude_name(model_name: &str) -> String {
    format!("{PREFIX}{model_name}")
}

#[cfg(test)]
mod tests {
    use super::{claude_name, model_name};

    #[test]
    fn a_plan_tool_name_survives_the_round_trip() {
        for name in ["bash", "read_file", "ctx_reduce", "a-b"] {
            assert_eq!(model_name(&claude_name(name)), Some(name));
        }
    }

    #[test]
    fn names_from_elsewhere_are_not_renamed() {
        assert_eq!(model_name("DeferredToolPlaceholder"), None);
        assert_eq!(model_name("mcp__other__bash"), None);
        assert_eq!(model_name("mcp__thalamus__"), None);
    }

    #[test]
    fn the_server_rule_names_the_server() {
        assert_eq!(super::SERVER_RULE, format!("mcp__{}", super::SERVER));
        assert!(claude_name("echo").starts_with(&format!("{}__", super::SERVER_RULE)));
    }
}
