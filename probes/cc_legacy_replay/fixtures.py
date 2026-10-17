#!/usr/bin/env python3
"""Write a synthetic Claude Code capture corpus in the production capture layout.

The layout is what the production gateway's capture sink writes
(thalamus-core capture.rs): `NNN-req-body` holds the exact bytes Claude Code
sent, and `NNN-req-meta.json` holds `exchange_id`, `method`, `path`, the header
pairs in wire order, `body_len` and `received_at_ms`. As in a real capture,
`authorization` and `x-ck-instance` are stored as `<redacted>`.

The bodies are synthetic but shaped like Claude Code 2.1.x traffic rather than
reduced to a minimum: a three-block system array (billing header, identity line,
long instructions with the environment section) with cache markers on the last
two blocks, a realistic tool list that includes the canonical ctx_reduce tool,
a breakpoint on the newest message that moves every turn, signed thinking
blocks, tool_use/tool_result arcs, string escapes and non-ASCII text, title
side requests, a subagent lineage, a newer-shape session whose working directory
rides in a `role: system` message, and a `/clear` that restarts a history.

Usage: fixtures.py OUT_DIR --project-root DIR
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import random
from pathlib import Path

CLI_VERSION = "2.1.291"
MODEL = "claude-opus-4-7"
SIDE_MODEL = "claude-haiku-4-5-20251001"
BETAS = ("claude-code-20250219,oauth-2025-04-20,interleaved-thinking-2025-05-14,"
         "context-management-2025-06-27,prompt-caching-scope-2026-01-05")
EPHEMERAL = {"type": "ephemeral"}

CTX_REDUCE = {
    "name": "mcp__subc__magic-context_ctx_reduce",
    "description": "Queue removal of tagged context ranges. Use the \u00a7N\u00a7 tags shown in tool results.",
    "input_schema": {"type": "object",
                     "properties": {"drop": {"type": "string",
                                             "description": "Comma-separated tag ids or ranges, e.g. \"3-5,9\"."}},
                     "required": ["drop"], "additionalProperties": False},
}


def tool(name, description, properties, required):
    return {"name": name, "description": description,
            "input_schema": {"type": "object", "properties": properties, "required": required,
                             "additionalProperties": False,
                             "$schema": "http://json-schema.org/draft-07/schema#"}}


TOOLS = [
    tool("Bash", "Executes a given bash command in a persistent shell session with optional timeout.\n\n"
         "Before executing the command, please follow these steps:\n1. Directory Verification ...",
         {"command": {"type": "string", "description": "The command to execute"},
          "timeout": {"type": "number", "description": "Optional timeout in milliseconds (max 600000)"},
          "description": {"type": "string", "description": "Clear, concise description of what this command does in 5-10 words"}},
         ["command"]),
    tool("Read", "Reads a file from the local filesystem. You can access any file directly by using this tool.",
         {"file_path": {"type": "string", "description": "The absolute path to the file to read"},
          "offset": {"type": "number"}, "limit": {"type": "number"}}, ["file_path"]),
    tool("Edit", "Performs exact string replacements in files.",
         {"file_path": {"type": "string"}, "old_string": {"type": "string"}, "new_string": {"type": "string"},
          "replace_all": {"type": "boolean", "default": False}}, ["file_path", "old_string", "new_string"]),
    tool("Grep", "A powerful search tool built on ripgrep.",
         {"pattern": {"type": "string"}, "path": {"type": "string"}, "glob": {"type": "string"},
          "output_mode": {"type": "string", "enum": ["content", "files_with_matches", "count"]}}, ["pattern"]),
    tool("Glob", "Fast file pattern matching tool that works with any codebase size.",
         {"pattern": {"type": "string"}, "path": {"type": "string"}}, ["pattern"]),
    tool("TodoWrite", "Use this tool to create and manage a structured task list for your current coding session.",
         {"todos": {"type": "array", "items": {"type": "object", "properties": {
             "content": {"type": "string", "minLength": 1},
             "status": {"type": "string", "enum": ["pending", "in_progress", "completed"]},
             "activeForm": {"type": "string", "minLength": 1}},
             "required": ["content", "status", "activeForm"], "additionalProperties": False}}}, ["todos"]),
    tool("Task", "Launch a new agent to handle complex, multi-step tasks autonomously.",
         {"description": {"type": "string"}, "prompt": {"type": "string"}, "subagent_type": {"type": "string"}},
         ["description", "prompt", "subagent_type"]),
    tool("mcp__subc__aft_outline", "Structural outline of source code.",
         {"target": {"type": "string"}}, ["target"]),
    tool("mcp__subc__magic-context_ctx_search", "Search this project's memories and earlier conversation.",
         {"query": {"type": "string"}, "limit": {"type": "integer", "minimum": 1}}, ["query"]),
    CTX_REDUCE,
]

INSTRUCTIONS = (
    "\nYou are an interactive CLI tool that helps users with software engineering tasks. Use the "
    "instructions below and the tools available to you to assist the user.\n\n"
    "IMPORTANT: Assist with defensive security tasks only. Refuse to create, modify, or improve code "
    "that may be used maliciously.\n\n# Tone and style\nYou should be concise, direct, and to the point.\n"
    "Only use emojis if the user explicitly requests it.\n\n# Doing tasks\nThe user will primarily request "
    "you perform software engineering tasks. This includes solving bugs, adding new functionality, "
    "refactoring code, explaining code, and more.\n- Use the TodoWrite tool to plan the task if required\n"
    "- Use the available search tools to understand the codebase and the user's query.\n\n"
    "# Tool usage policy\n- When doing file search, prefer to use the Task tool in order to reduce context "
    "usage.\n- You can call multiple tools in a single response.\n\n"
)


def environment(project_root, date):
    return ("Here is useful information about the environment you are running in:\n<env>\n"
            "Working directory: %s\nIs directory a git repo: Yes\nPlatform: darwin\nOS Version: Darwin 25.1.0\n"
            "Today's date: %s\n</env>\nYou are powered by the model named Opus 4.7. The exact model ID is %s.\n\n"
            "gitStatus: This is the git status at the start of the conversation.\nCurrent branch: main\n\n"
            "Main branch (you will usually use this for PRs): main\n\nStatus:\nM src/lib.rs\n?? notes/\n\n"
            "Recent commits:\n4f1c2aa Tighten the retry window\n9b0e771 Name the lease owner in errors\n"
            " - Primary working directory: %s\n" % (project_root, date, MODEL, project_root))


def billing(session_seed, subagent=False):
    tail = "cc_is_subagent=true;" if subagent else "cc_entrypoint=cli;"
    return "x-anthropic-billing-header: cc_version=%s.%s; %s" % (CLI_VERSION, session_seed[:3], tail)


def signature(rng):
    return base64.b64encode(bytes(rng.getrandbits(8) for _ in range(rng.randint(180, 420)))).decode()


def text_block(text):
    return {"type": "text", "text": text}


class Conversation:
    """One Claude Code conversation lineage (a parent session or one subagent).

    Claude Code resends the whole history every turn, appending to it, so each
    body is the previous one plus the newest messages.
    """

    def __init__(self, rng, project_root, session_id, in_array_scope=False, subagent=None):
        self.rng, self.project_root, self.session_id = rng, project_root, session_id
        self.in_array_scope, self.subagent = in_array_scope, subagent
        self.messages = []
        self.tool_counter = 0
        seed = hashlib.sha256((session_id + (subagent or "")).encode()).hexdigest()
        self.seed = seed
        date = "2026-10-1%d" % rng.randint(0, 7)
        if subagent:
            self.system = [text_block(billing(seed, subagent=True)),
                           dict(text_block("You are an agent for Claude Code, Anthropic's official CLI for "
                                           "Claude. Given the user's message, you should use the tools available "
                                           "to complete the task.\n\nNotes:\n- Agent threads always have their "
                                           "cwd reset between bash calls.\n- In your final response always share "
                                           "relevant file names."), cache_control=dict(EPHEMERAL))]
        else:
            third = INSTRUCTIONS if in_array_scope else INSTRUCTIONS + environment(project_root, date)
            self.system = [text_block(billing(seed)),
                           dict(text_block("You are Claude Code, Anthropic's official CLI for Claude."),
                                cache_control=dict(EPHEMERAL)),
                           dict(text_block(third), cache_control=dict(EPHEMERAL))]
        self.date = date

    def tool_id(self):
        self.tool_counter += 1
        return "toolu_01" + hashlib.sha256(("%s-%d" % (self.seed, self.tool_counter)).encode()).hexdigest()[:22]

    def first_user(self, prompt):
        if self.subagent:
            self.messages.append({"role": "user", "content": [text_block(prompt)]})
            self.messages.append({"role": "system", "content": [text_block(
                "Runtime context for this agent.\nWorking directory: %s\n" % self.project_root)]})
            return
        reminder = ("<system-reminder>\nAs you answer the user's questions, you can use the following context:\n"
                    "# claudeMd\nCodebase and user instructions are shown below. Be sure to adhere to these "
                    "instructions.\n\nContents of %s/CLAUDE.md (project instructions, checked into the codebase):"
                    "\n\n## Build\n- `cargo test --workspace` before every commit\n- Keep comments for a reader "
                    "with no context \u2014 explain the reason.\n\n# currentDate\nToday's date is %s.\n\n"
                    "      IMPORTANT: this context may or may not be relevant to your tasks.\n</system-reminder>\n"
                    % (self.project_root, self.date))
        self.messages.append({"role": "user", "content": [text_block(reminder), text_block(prompt)]})
        if self.in_array_scope:
            # Newer Claude Code sends the environment as a role=system message inside
            # the array. The provider accepts such a message only when an assistant
            # message follows it or it ends the array, so the harness sends it last,
            # and the model's reply then follows it on later turns.
            self.messages.append({"role": "system", "content": [text_block(environment(self.project_root, self.date))]})

    def assistant_tool_turn(self, name, tool_input, result, thinking=True):
        content = []
        if thinking:
            content.append({"type": "thinking", "thinking": "", "signature": signature(self.rng)})
        content.append(text_block("Let me check `%s` first \u2014 it decides the retry \"window\"." % name))
        tid = self.tool_id()
        content.append({"type": "tool_use", "id": tid, "name": name, "input": tool_input})
        self.messages.append({"role": "assistant", "content": content})
        result_content = result if isinstance(result, str) else [text_block(r) for r in result]
        self.messages.append({"role": "user", "content": [
            {"type": "tool_result", "tool_use_id": tid, "content": result_content}]})

    def assistant_reply(self, text, thinking=True):
        content = [{"type": "thinking", "thinking": "", "signature": signature(self.rng)}] if thinking else []
        content.append(text_block(text))
        self.messages.append({"role": "assistant", "content": content})

    def user(self, text):
        self.messages.append({"role": "user", "content": [text_block(text)]})

    def clear(self, prompt):
        """`/clear`: the harness starts the array again under the same session id."""
        self.messages = []
        self.first_user(prompt)

    def body(self):
        messages = json.loads(json.dumps(self.messages))
        # The harness's moving breakpoint: the last block of the newest message.
        last = messages[-1]["content"]
        last[-1]["cache_control"] = dict(EPHEMERAL)
        body = {"model": MODEL, "messages": messages, "system": self.system,
                "tools": TOOLS if not self.subagent else TOOLS[:5],
                "metadata": {"user_id": "user_%s_account__session_%s" % (self.seed[:24], self.session_id)},
                "max_tokens": 32000, "thinking": {"type": "adaptive"}, "stream": True}
        return json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode()


def title_body(session_id, seed, prompt):
    body = {"model": SIDE_MODEL, "max_tokens": 512,
            "messages": [{"role": "user", "content": [text_block(prompt)]}],
            "system": [text_block(billing(seed)),
                       text_block("Summarize this coding conversation in under 50 characters.\n"
                                  "Capture the main task, key files, problems addressed, and current status.")],
            "metadata": {"user_id": "user_%s_account__session_%s" % (seed[:24], session_id)},
            "temperature": 0, "stream": True}
    return json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode()


def headers(session_id, body_len, agent_id=None, side=False):
    pairs = [
        ("host", "127.0.0.1:8378"), ("connection", "keep-alive"), ("accept", "application/json"),
        ("x-stainless-retry-count", "0"), ("x-stainless-timeout", "600"), ("x-stainless-lang", "js"),
        ("x-stainless-package-version", "0.70.0"), ("x-stainless-os", "MacOS"), ("x-stainless-arch", "arm64"),
        ("x-stainless-runtime", "node"), ("x-stainless-runtime-version", "v24.3.0"),
        ("anthropic-dangerous-direct-browser-access", "true"), ("anthropic-version", "2023-06-01"),
        ("authorization", "<redacted>"), ("x-app", "cli"),
        ("user-agent", "claude-cli/%s (external, cli)" % CLI_VERSION),
        ("content-type", "application/json"),
        ("anthropic-beta", BETAS if not side else "oauth-2025-04-20,interleaved-thinking-2025-05-14"),
        ("x-claude-code-session-id", session_id),
    ]
    if agent_id:
        pairs.append(("x-claude-code-agent-id", agent_id))
    pairs += [("x-ck-instance", "<redacted>"), ("accept-language", "*"), ("sec-fetch-mode", "cors"),
              ("accept-encoding", "gzip, deflate"), ("content-length", str(body_len))]
    return pairs


class Writer:
    def __init__(self, out: Path):
        self.out, self.exchange, self.clock = out, 0, 1792270000000

    def write(self, session_id, body, agent_id=None, side=False):
        stem = "%03d" % self.exchange
        (self.out / (stem + "-req-body")).write_bytes(body)
        self.clock += 1700 + (self.exchange * 37) % 900
        meta = {"exchange_id": self.exchange, "method": "POST", "path": "/v1/messages?beta=true",
                "headers": headers(session_id, len(body), agent_id, side), "body_len": len(body),
                "received_at_ms": self.clock}
        (self.out / (stem + "-req-meta.json")).write_text(json.dumps(meta))
        self.exchange += 1


def session_id(rng):
    h = "%032x" % rng.getrandbits(128)
    return "%s-%s-4%s-a%s-%s" % (h[:8], h[8:12], h[13:16], h[17:20], h[20:32])


def write_corpus(out: Path, project_root: str, seed: int = 20261018):
    rng = random.Random(seed)
    out.mkdir(parents=True, exist_ok=True)
    w = Writer(out)

    # Session A: a parent lineage with tool arcs and signed thinking, and a
    # subagent launched from it mid-session.
    sid_a = session_id(rng)
    a = Conversation(rng, project_root, sid_a)
    w.write(sid_a, title_body(sid_a, a.seed, "Why does the lease retry give up after one attempt?"), side=True)
    a.first_user("Why does the lease retry give up after one attempt? Look at src/lease.rs.")
    w.write(sid_a, a.body())
    a.assistant_tool_turn("Read", {"file_path": project_root + "/src/lease.rs"},
                          "     1\tuse std::time::Duration;\n     2\t\n     3\tpub fn retry(n: u32) -> bool {\n"
                          "     4\t    n < 1 // \u00a7 the bug\n     5\t}\n")
    w.write(sid_a, a.body())
    a.assistant_tool_turn("Grep", {"pattern": "retry\\(", "path": project_root, "output_mode": "content"},
                          ["src/lease.rs:3:pub fn retry(n: u32) -> bool {", "src/main.rs:41:    if retry(attempt) {"])
    w.write(sid_a, a.body())
    sub = Conversation(rng, project_root, sid_a, subagent="a" + "%015x" % rng.getrandbits(60))
    sub.first_user("Find every caller of retry() and report the attempt counts they pass.")
    sub.assistant_tool_turn("Grep", {"pattern": "retry\\(", "path": project_root}, "src/main.rs\nsrc/lease.rs",
                            thinking=False)
    w.write(sid_a, sub.body(), agent_id=sub.subagent)
    sub.assistant_tool_turn("Read", {"file_path": project_root + "/src/main.rs", "offset": 30, "limit": 20},
                            "    41\t    if retry(attempt) {\n    42\t        attempt += 1;\n", thinking=False)
    w.write(sid_a, sub.body(), agent_id=sub.subagent)
    a.assistant_tool_turn("Task", {"description": "Find retry callers", "subagent_type": "general-purpose",
                                   "prompt": "Find every caller of retry() and report the attempt counts."},
                          "main.rs passes the attempt counter starting at 0; nothing else calls it.")
    w.write(sid_a, a.body())
    a.assistant_tool_turn("Edit", {"file_path": project_root + "/src/lease.rs", "old_string": "n < 1",
                                   "new_string": "n < MAX_ATTEMPTS"}, "The file has been updated.")
    w.write(sid_a, a.body())
    a.assistant_reply("Fixed: `retry` compared against 1, so the second attempt was never made. "
                      "It now uses `MAX_ATTEMPTS` (3).")
    a.user("Run the tests and commit with a plain message.")
    w.write(sid_a, a.body())
    a.assistant_tool_turn("Bash", {"command": "cargo test -p lease 2>&1 | tail -5", "description": "Run lease tests"},
                          "test result: ok. 14 passed; 0 failed; 0 ignored")
    w.write(sid_a, a.body())

    # Session B: the newer shape, whose working directory rides in a system
    # message inside the array instead of the top-level system blocks.
    sid_b = session_id(rng)
    b = Conversation(rng, project_root, sid_b, in_array_scope=True)
    w.write(sid_b, title_body(sid_b, b.seed, "Explain the cache marker budget"), side=True)
    b.first_user("Explain how many cache markers a request may carry and where ours go.")
    w.write(sid_b, b.body())
    for step in range(3):
        b.assistant_tool_turn("mcp__subc__aft_outline", {"target": project_root + "/src/outbound.rs"},
                              "fn validate (L%d-L%d)\nfn count_markers (L%d-L%d)" % (10 + step, 40, 41, 60))
        w.write(sid_b, b.body())
    b.assistant_reply("Four in total across tools, system and messages; the gateway spends them on the "
                      "system tail and the newest messages.")
    b.user("Thanks. Now check whether the guidance block counts against that budget.")
    w.write(sid_b, b.body())

    # Session C: a working session, then `/clear` under the same session id.
    sid_c = session_id(rng)
    c = Conversation(rng, project_root, sid_c)
    c.first_user("Add a --dry-run flag to the deploy script.")
    w.write(sid_c, c.body())
    c.assistant_tool_turn("Read", {"file_path": project_root + "/scripts/deploy.sh"},
                          "#!/bin/sh\nset -eu\nrsync -a build/ \"$TARGET\"\n")
    w.write(sid_c, c.body())
    c.assistant_tool_turn("Edit", {"file_path": project_root + "/scripts/deploy.sh", "old_string": "rsync -a",
                                   "new_string": "rsync -a ${DRY_RUN:+--dry-run}"}, "The file has been updated.")
    w.write(sid_c, c.body())
    c.clear("Start over: what does the deploy script need before it can run in CI?")
    w.write(sid_c, c.body())
    c.assistant_tool_turn("Glob", {"pattern": "**/*.yml", "path": project_root}, ".github/workflows/ci.yml")
    w.write(sid_c, c.body())
    return w.exchange


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("out", type=Path)
    parser.add_argument("--project-root", required=True,
                        help="directory the synthetic sessions name as their working directory")
    parser.add_argument("--seed", type=int, default=20261018)
    args = parser.parse_args()
    count = write_corpus(args.out, args.project_root, args.seed)
    print("wrote %d synthetic captures to %s" % (count, args.out))


if __name__ == "__main__":
    main()
