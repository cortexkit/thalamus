// Stands in for anthropic-auth's plan-note placement on Pi's scripted loopback route.
import { appendFileSync, existsSync, readFileSync, renameSync, unlinkSync, writeFileSync } from "node:fs";

const routing = Symbol.for("cortexkit.routing");

function textOf(content) {
  if (typeof content === "string") return content;
  if (!Array.isArray(content)) return undefined;
  return content.filter((part) => part?.type === "text").map((part) => part.text).join("");
}

export default function planNotesAuthStandIn(pi) {
  const reported = new Set();
  if (process.env.KIT_TRACE_PI_PHOTO_RUN === "1") traceLocalStepReplies();
  pi.on("session_start", (_event, { sessionManager }) => {
    const session = sessionManager.getSessionId();
    if (!/^[A-Za-z0-9_-]+$/.test(session)) return;
    const turn = new URL(`${session}.turn`, import.meta.url);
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
  pi.on("before_provider_request", ({ payload }, { model, sessionManager }) => {
    if (model?.provider !== "conformance" || !/^script-\d+$/.test(model.id)) return;
    const session = sessionManager.getSessionId();
    // At the model boundary Pi has installed the commands for the session. Capture
    // the native menu in the test harness instead of reconstructing it from the plan.
    if (/^[A-Za-z0-9_-]+$/.test(session)) {
      const menu = new URL(`${session}.commands.json`, import.meta.url);
      const next = new URL(`${session}.commands.next`, import.meta.url);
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

function traceLocalStepReplies() {
  const record = (event) => appendFileSync(new URL("photo-step-replies.log", import.meta.url),
    `${JSON.stringify({ at: Date.now(), ...event })}\n`);
  const fetch = globalThis.fetch;
  globalThis.fetch = async function (input, init) {
    const url = new URL(input instanceof Request ? input.url : input);
    const path = url.pathname;
    if (url.hostname !== "127.0.0.1" || !/^\/pi\/(step|surface|outbox)(\/|$)/.test(path)) {
      return fetch(input, init);
    }
    // Record replies to the extension's local step requests, not the prompt or
    // authorization headers. Cloning keeps the original response for Pi.
    const body = JSON.parse(init?.body ?? "{}");
    try {
      const response = await fetch(input, init);
      void response.clone().json().then((reply) => record({ path, status: response.status,
        reason: body.reason, detail: body.detail, session: body.session_id, accepted: reply.accepted,
        reports: body.entries?.map(({kind, reason, detail}) => ({kind, reason, detail})),
        refusal: reply.reason ?? reply.refused ?? reply.error, abort: reply.abort,
        plan: !!reply.plan, media_limits: reply.media_limits, controls: reply.controls, acks: reply.acks,
      })).catch((error) => record({ path, status: response.status, error: String(error) }));
      return response;
    } catch (error) {
      record({ path, error: String(error) });
      throw error;
    }
  };
}
