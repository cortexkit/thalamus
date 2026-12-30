// Stands in for anthropic-auth's plan-note placement on Pi's scripted loopback route.
import { appendFileSync, existsSync, readFileSync, renameSync, unlinkSync, writeFileSync } from "node:fs";

const routing = Symbol.for("cortexkit.routing");
// The rig's files for this stand-in (a staged prompt, the observed command menu) live
// beside the package, not in it. Thalamus digests the anthropic-auth package's content
// into a hosted Pi's launch revision, and an idle Pi whose revision changed is stopped,
// so a file written into the package would stop the idle Pi between two steps.
const state = new URL("../../kit-state/", import.meta.url);

function textOf(content) {
  if (typeof content === "string") return content;
  if (!Array.isArray(content)) return undefined;
  return content.filter((part) => part?.type === "text").map((part) => part.text).join("");
}

export default function planNotesAuthStandIn(pi) {
  const reported = new Set();
  pi.on("session_start", (_event, { sessionManager }) => {
    const session = sessionManager.getSessionId();
    if (!/^[A-Za-z0-9_-]+$/.test(session)) return;
    const turn = new URL(`${session}.turn`, state);
    if (!existsSync(turn)) return;
    // The holder runs Pi without an interactive terminal. Submit the staged prompt
    // through Pi itself after the extension attaches and installs the plan's tools.
    const poll = setInterval(() => {
      if (!globalThis[routing]?.(session)) return;
      clearInterval(poll);
      const prompt = readFileSync(turn, "utf8");
      unlinkSync(turn);
      pi.sendUserMessage(prompt);
    }, 25);
    poll.unref();
  });
  // What a tool answered, before Pi puts words of its own in place of an empty answer.
  pi.on("tool_result", ({ toolCallId, content }, { sessionManager }) => {
    const session = sessionManager.getSessionId();
    if (!/^[A-Za-z0-9_-]+$/.test(session)) return;
    const answer = JSON.stringify({ tool_call_id: toolCallId, content });
    appendFileSync(new URL(`${session}.tool-results.jsonl`, state), `${answer}\n`);
  });
  pi.on("before_provider_request", ({ payload }, { model, sessionManager }) => {
    if (model?.provider !== "conformance" || !/^script-\d+(-text)?$/.test(model.id)) return;
    const session = sessionManager.getSessionId();
    // At the model boundary Pi has installed the commands for the session. Capture
    // the native menu in the test harness instead of reconstructing it from the plan.
    if (/^[A-Za-z0-9_-]+$/.test(session)) {
      const menu = new URL(`${session}.commands.json`, state);
      const next = new URL(`${session}.commands.next`, state);
      writeFileSync(next, JSON.stringify(pi.getCommands().map(({ name }) => ({ name }))));
      renameSync(next, menu);
    }
    const handle = globalThis[routing]?.(session);
    if (!handle) return;
    const key = `${session}\n${model.id}`;
    if (!reported.has(key)) {
      reported.add(key);
      handle.report({ kind: "plan_notes_supported", model: model.id, supported: true });
    }

    if (!Array.isArray(payload?.messages)) return;
    const notes = handle.plan_notes();
    if (notes.length === 0) return;
    const entries = sessionManager.getEntries();
    const after = new Map();
    for (const { after_user_timestamp, texts } of notes) {
      const anchor = entries.find(({ type, message }) =>
        type === "message" && message.role === "user" && message.timestamp === after_user_timestamp);
      const text = textOf(anchor?.message.content);
      // Chat Completions has no timestamps. The rig's prompts identify their wire
      // messages by text; don't place a note after an ambiguous or missing match.
      const matches = payload.messages.flatMap(({ role, content }, i) =>
        role === "user" && text && textOf(content)?.includes(text) ? [i] : []);
      if (matches.length !== 1) {
        handle.report({ kind: "plan_note_unanchored", after_user_timestamp });
        continue;
      }
      const [index] = matches;
      const additions = texts.map((content) => ({ role: "system", content }));
      after.set(index, [...(after.get(index) ?? []), ...additions]);
    }
    if (after.size > 0) {
      return { ...payload, messages: payload.messages.flatMap((message, i) => [message, ...(after.get(i) ?? [])]) };
    }
  });
}
