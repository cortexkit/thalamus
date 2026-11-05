import { pathToFileURL } from "node:url";
import { failure, within } from "../shim/deadline.mjs";
import { load } from "../vendor/compaction-view/index.mjs";
import { readPiPackage, SUPPORTED_VERSIONS } from "./bootstrap.mjs";
import { renderWithPlan } from "./plan.mjs";

// A model request of a session whose plan names a compaction provider, rendered from
// the provider's view (`cortexkit-role-compaction`, whose CONTRACT.md defines views and
// render plans). Before each request the session's finished entries reach the module,
// the module runs the session's compaction (Setup, a ride when the request wouldn't
// fit) and answers the request's render plan, and the request is rendered from Pi's
// journal under that plan. A request that can't be rendered is refused: Pi sends a
// context hook's history unmodified when the hook fails, so nothing unreduced may go
// out in its place.
//
// The same answer lists the sends the module delivered with a tool result (llm-runner
// `tool_result` delivery): each one's text follows that call's result, on this request
// and every later one, so a request's bytes never change. Pi's stored result is never
// changed.
//
// A session the module says needn't ask (`per_request: false`: no compaction provider,
// no such sends and no senders who could make one) learns so from its first answer, and
// its later requests go out as Pi built them, without waiting on the module.

// How long a request waits for its entries to reach the module and for the module's
// answer. The module may first wait on its compaction provider's Setup answer (10 s) and
// then on a ride's answer (15 s), each bounded by the module, and maps the session's
// transcript; the step call gets whatever is left of this. A module test keeps this
// above the module's own bounds.
export const STEP_DEADLINE_MS = 30_000;

// Pi's own conversion of a journal entry to the messages it sends, from the executing
// Pi package: an extension's own copy could drift from the Pi that runs.
export async function loadPiHelpers({ entry } = {}) {
  try {
    const host = await readPiPackage({ entry });
    const pi = await import(pathToFileURL(host.entry).href);
    if (pi.VERSION !== host.version || !SUPPORTED_VERSIONS.has(host.version)) throw new Error("pi_version_mismatch");
    if (typeof pi.sessionEntryToContextMessages !== "function") throw new Error("pi_helper_missing");
    return { toMessages: pi.sessionEntryToContextMessages };
  } catch {
    throw failure("pi_host_package_unresolved");
  }
}

// The view library's reply cleaning, loaded once: a model reply is sent without the
// tag notation it echoed, by the same rule the module serves replies by.
let library;
async function libraryClean() {
  library ??= load();
  const loaded = await library;
  return (text) => {
    const answer = loaded.call("clean_reply", { text });
    if (!answer?.ok) throw failure("thalamus_clean_failed");
    return answer.ok.text;
  };
}

const counted = (entry) => entry?.type === "message" || entry?.type === "custom_message" || entry?.type === "branch_summary";

// An entry as the module serves it, under the active path's last context edit of it
// (llm-runner's `pi_served_body`): a removed entry keeps no content, and a replacement
// takes the place of the message's content (one text block for an assistant or tool
// result given as a string) or a custom message's content.
export function servedEntry(entry, edit) {
  if (!edit) return entry;
  const body = structuredClone(entry);
  if (edit.replacement === null || edit.replacement === undefined) {
    if (entry.type === "branch_summary") body.summary = "";
    else if (entry.type === "custom_message") body.content = [];
    else if (entry.message?.role === "bashExecution") body.message.excludeFromContext = true;
    else body.message.content = [];
    return body;
  }
  const content = edit.replacement.content;
  if (entry.type === "custom_message") body.content = content;
  else if (["user", "assistant", "toolResult"].includes(entry.message?.role)) {
    body.message.content = entry.message.role !== "user" && typeof content === "string"
      ? [{ type: "text", text: content }]
      : content;
  }
  return body;
}

// The entries a plan names, in active-path order (`{id, entry}`): every message, custom
// message and branch summary from the session's first entry to Pi's leaf, each under the
// path's last context edit of it. Pi's own compaction entries aren't among them: the
// provider's view stands in for what they summarise.
//
// Given the `plan`, the rows start at the oldest entry it names (an entry it keeps, or
// its `through`) instead, so a request reads the plan's window and the entries after
// it, not a journal of many thousands of messages each time. Nothing older changes what
// the plan renders: Pi appends a context edit after the entry it edits, and a tool
// result after the message holding its call, so both are among these rows. A plan that
// names an entry off the active path still walks to the session's first entry and is
// refused as stale; one that covers nothing yet (no `through`) renders every entry.
export function activeRows(manager, plan) {
  const named = plan?.through == null ? null
    : new Set([plan.through, ...(plan.items ?? []).filter((item) => item.item !== "insert").map((item) => item.mid)]);
  const path = [];
  const edits = new Map();
  const visited = new Set();
  let id = manager.getLeafId();
  while (id !== null && id !== undefined && !visited.has(id)) {
    visited.add(id);
    const entry = manager.getEntry(id);
    if (!entry) break;
    // Walking back from the leaf, the first edit of a target met is the path's last.
    if (entry.type === "context_edit" && !edits.has(entry.targetId)) edits.set(entry.targetId, entry);
    path.push(entry);
    if (named?.delete(entry.id) && named.size === 0) break;
    id = entry.parentId;
  }
  return path.reverse().filter(counted).map((entry) => ({ id: entry.id, entry: servedEntry(entry, edits.get(entry.id)) }));
}

// `messages` with each delivered send's text after the result of the call it rode
// (`rides`: `[{call_key, text}]`, Pi's call id as the key, in delivery order). Messages
// that change are copies: Pi's own message objects are never changed.
export function withRides(messages, rides) {
  if (!Array.isArray(rides) || rides.length === 0) return messages;
  const byCall = new Map();
  for (const ride of rides) byCall.set(ride.call_key, (byCall.get(ride.call_key) ?? "") + ride.text);
  return messages.map((message) => {
    const text = message?.role === "toolResult" ? byCall.get(message.toolCallId) : undefined;
    if (text === undefined) return message;
    const content = Array.isArray(message.content)
      ? message.content.map((block) => ({ ...block }))
      : [{ type: "text", text: String(message.content ?? "") }];
    const last = content.findLastIndex((block) => block.type === "text");
    if (last >= 0) content[last].text += text;
    else content.push({ type: "text", text });
    return { ...message, content };
  });
}

// `queue` is the window's shared queue; `connection` the session's module connection.
// `render(event, manager)` answers undefined at once for a session that needn't ask, and
// otherwise a promise of the request's messages, or of undefined when the request goes
// out as Pi built it. A rejected promise refuses the request; a refusal the module
// didn't make itself is reported to it, so the run ends with its reason.
export function createStep({ queue, connection, helpers, clean = libraryClean, now = Date.now,
  deadlineMs = STEP_DEADLINE_MS }) {
  let asking = true;
  async function step(event, manager) {
    const deadline = now() + deadlineMs;
    try {
      // The module maps the session from Pi's journal; the entries it records as the
      // session's must be there first.
      await within(queue.idle(), deadline, now);
      const answer = await within(
        connection.step({ at_ms: now() }, Math.max(1, deadline - now())), deadline, now);
      if (typeof answer?.refused === "string") {
        throw Object.assign(failure(answer.refused), { fromModule: true });
      }
      if (answer?.per_request !== true) asking = false;
      const rides = answer?.rides ?? [];
      if (!answer?.plan) {
        return rides.length > 0 ? withRides(event?.messages ?? [], rides) : undefined;
      }
      const cleaner = await clean();
      const rendered = renderWithPlan(activeRows(manager, answer.plan), answer.plan, { clean: cleaner, toMessages: helpers.toMessages }).messages;
      return withRides(rendered, rides);
    } catch (error) {
      if (!error?.fromModule) {
        const reason = typeof error?.code === "string" && /^[a-z][a-z0-9_]{0,63}$/.test(error.code) ? error.code : "thalamus_step_failed";
        // Message ids only, never message text.
        const detail = typeof error?.message === "string" ? error.message.slice(0, 300) : undefined;
        await connection.stepRefused({ reason, detail }).catch(() => {});
      }
      throw error;
    }
  }
  return {
    render(event, manager) {
      return asking ? step(event, manager) : undefined;
    },
  };
}
