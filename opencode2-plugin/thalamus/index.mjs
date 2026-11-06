// Thalamus's plugin for the module's shared OpenCode 2 server. The module creates and
// drives every session on this server; the plugin makes each model request carry only
// that session's plan: its system text, its tools, and the pre-user hooks on text the
// person types. Plan tools run in the module, through the provider that serves them.
//
// The module passes its endpoint address in THALAMUS_BRIDGE_URL and a token through an
// inherited pipe (THALAMUS_BRIDGE_TOKEN_FD), never the environment, which the shell
// tool would pass on. Every route names the OpenCode session it acts for; the module
// answers only for sessions it hosts.
import { closeSync, readSync } from "node:fs";
import { rememberHostMedia } from "./host-media.mjs";
import { carriesRides, renderWithPlan, withRides } from "./render.mjs";
import { restoreRow } from "./restore.mjs";
import { installRouting, rememberTurnNotes } from "./routing.mjs";
import { load } from "./vendor/compaction-view/index.mjs";

// A call without a declared reply limit gets this long before the plugin gives up on
// the module's answer. The module enforces each tool's own limit first.
const UNDECLARED_CALL_MS = 10 * 60_000;
const REPLY_MARGIN_MS = 30_000;
const ROUTE_MS = 10_000;
// One tool request's wait. The module answers each `execute` or `wait` within its own
// slice (under a minute), `pending` while the call still runs, so no request outlives
// the runtime's own fetch limit (Bun gives up after 360 s) however long a call is held.
const TOOL_REQUEST_MS = 120_000;
// How long a model request waits for the module's step answer. The module may first
// wait on its compaction provider's Setup answer (10 s) and then on a ride's answer
// (15 s), each bounded by the module, and maps the session's transcript; giving up
// sooner would refuse a step the module was still allowed to finish. A module test
// keeps this above the module's own bounds.
export const STEP_MS = 30_000;
export const PRE_USER_DEADLINE_MS = 3_000;
// Step refusals the module decided and recorded itself.
const MODULE_REFUSALS = new Set(["compaction_unavailable", "host_relaunch_failed", "max_steps_reached", "output_limit_reached"]);
// Where the runner marks a message it delivered, in the prompt's metadata.
export const DELIVERY_KEY = "cortexkit_delivery";
// OpenCode 2 wraps plugin tools into its code-mode `execute` tool unless they opt out;
// plan tools are offered top level, as the plan names them.
const TOOL_OPTIONS = Object.freeze({ codemode: false });

function failure(code) {
  return Object.assign(new Error(code), { code });
}

// OpenCode 2 runs a plugin's setup once per project folder, but the token pipe can be
// read only once, so every copy of the plugin in the process shares one read.
const LINK = Symbol.for("thalamus.opencode2.link");

// The token is read once per process and its descriptor closed, so no tool started
// later inherits it.
export function readToken(fd) {
  const chunks = [];
  const buffer = Buffer.alloc(513);
  let size = 0;
  try {
    while (true) {
      const count = readSync(fd, buffer, 0, buffer.length, null);
      if (count === 0) break;
      size += count;
      if (size > 512) throw failure("invalid_launch_settings");
      chunks.push(Buffer.from(buffer.subarray(0, count)));
    }
  } finally {
    try { closeSync(fd); } catch {}
  }
  const token = Buffer.concat(chunks).toString("latin1").trim();
  if (!/^[0-9a-f]{64}$/.test(token)) throw failure("invalid_launch_settings");
  return token;
}

export function linkFromEnv(env) {
  const shared = globalThis[LINK];
  if (shared) return shared;
  const url = env.THALAMUS_BRIDGE_URL;
  const fd = Number(env.THALAMUS_BRIDGE_TOKEN_FD);
  if (typeof url !== "string" || !/^http:\/\/127\.0\.0\.1:\d+$/.test(url) || !Number.isSafeInteger(fd)) {
    throw failure("invalid_launch_settings");
  }
  const link = Object.freeze({ url, token: readToken(fd) });
  globalThis[LINK] = link;
  return link;
}

export function createClient(link, fetchImpl = fetch) {
  return async function call(path, body, ms = ROUTE_MS) {
    const response = await fetchImpl(link.url + path, {
      method: "POST",
      headers: { authorization: `Bearer ${link.token}`, "content-type": "application/json" },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(ms),
    });
    if (!response.ok) throw failure(`module_http_${response.status}`);
    return response.json();
  };
}

function deadline(tool, args) {
  const reply = tool.reply;
  if (!reply || !Number.isSafeInteger(reply.max_ms)) return UNDECLARED_CALL_MS + REPLY_MARGIN_MS;
  const hold = reply.hold_argument;
  if (!hold) return reply.max_ms + REPLY_MARGIN_MS;
  const value = args?.[hold.name];
  const ms = Number.isSafeInteger(value) && value >= 1 ? value : hold.default_ms;
  return Math.min(ms + hold.grace_ms, reply.max_ms) + REPLY_MARGIN_MS;
}

// A provider's result in OpenCode 2's tool-result shape (`{content}`): text and files in
// order. OpenCode 2's `output` field means structured output, so text goes in `content`.
export function toolResult(result) {
  if (typeof result === "string") return { content: result };
  if (typeof result?.output === "string") return { content: result.output };
  if (Array.isArray(result?.content)) {
    const content = result.content.flatMap((part) => {
      if (part?.type === "text" && typeof part.text === "string") return [{ type: "text", text: part.text }];
      if (part?.type === "image" && typeof part.data === "string" && typeof part.mimeType === "string") {
        return [{ type: "file", uri: `data:${part.mimeType};base64,${part.data}`, mime: part.mimeType }];
      }
      return [];
    });
    return { content };
  }
  return { content: JSON.stringify(result) };
}

function inputSchema(tool) {
  return tool.input_schema ?? { type: "object", properties: {} };
}

// The view library, loaded once, for cleaning a reply of the model's own tag notation.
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

export function createThalamus({
  call,
  clean = libraryClean,
  onError = (error) => process.stderr.write(`thalamus: ${error?.message ?? error}\n`),
  now = Date.now,
}) {
  // Each tool's definition as the server offers it, so a changed one is registered
  // again. OpenCode keeps one definition per name for the whole server. A definition is
  // recorded here only once the registration carrying it was added and reloaded: one that
  // failed part way is still missing, and the next request registers it again.
  const registered = new Map();
  // Per session, the plan tool names its newest surface offered.
  const allowed = new Map();
  // The registration the server offers `registered` from.
  let registration;
  // Registrations to remove once a later one is in place: the one it replaces, and any
  // that failed part way and so may or may not be installed. The later one carries every
  // tool in `registered`, so removing these leaves the server offering exactly that.
  const superseded = [];
  // Registrations run one at a time. Each one carries every tool registered so far plus
  // its own changes, so two at once would each leave out the other's changes.
  let registering = Promise.resolve();

  function definition(tool) {
    return JSON.stringify([tool.description ?? "", inputSchema(tool), tool.reply ?? null]);
  }

  function executable(tool) {
    return {
      name: tool.name,
      description: typeof tool.description === "string" ? tool.description : "",
      input: inputSchema(tool),
      options: { ...TOOL_OPTIONS },
      async execute(input, context) {
        const session_id = context?.sessionID;
        const call_id = context?.id;
        // The call's durable key: OpenCode 2 has no id of its own for a call, and a model
        // may reuse a call id in a later step, so the key names the assistant message too.
        // The module derives the same key from the stored message.
        const call_key = context?.messageID && call_id ? `${context.messageID}/${call_id}` : undefined;
        const cancel = () => { void call("/oc2/tools/cancel", { session_id, call_id, call_key }).catch(onError); };
        context?.signal?.addEventListener?.("abort", cancel, { once: true });
        try {
          const until = Date.now() + deadline(tool, input);
          let reply = await call("/oc2/tools/execute",
            { session_id, call_id, call_key, tool: tool.name, args: input ?? {} }, TOOL_REQUEST_MS);
          // The call still runs in the module (a provider may hold it until a person
          // consents): ask again until it settles or its own limit passes.
          while (reply?.pending === true) {
            if (context?.signal?.aborted) throw failure("cancelled");
            const remaining = until - Date.now();
            if (remaining <= 0) {
              cancel();
              throw failure("deadline");
            }
            reply = await call("/oc2/tools/wait", { session_id, call_id, call_key },
              Math.min(TOOL_REQUEST_MS, remaining));
          }
          if (reply?.accepted === false) throw failure(reply.reason ?? "tool_refused");
          const outcome = reply?.result;
          if (outcome?.outcome === "completed") return toolResult(outcome.result);
          throw failure(JSON.stringify(outcome ?? { outcome: "invalid_reply" }));
        } finally {
          context?.signal?.removeEventListener?.("abort", cancel);
        }
      },
    };
  }

  // Register any tool the surface names that isn't registered with this definition yet,
  // then reload so the server offers it from this request on.
  function ensure(ctx, tools) {
    const attempt = registering.then(() => register(ctx, tools));
    registering = attempt.catch(() => {});
    return attempt;
  }

  async function register(ctx, tools) {
    const next = new Map(registered);
    let changed = false;
    for (const tool of tools) {
      const value = definition(tool);
      if (next.get(tool.name)?.value === value) continue;
      next.set(tool.name, { value, tool });
      changed = true;
    }
    if (!changed) return;
    const all = [...next.values()].map(({ tool }) => executable(tool));
    const added = await ctx.tool.transform((editor) => {
      for (const tool of all) {
        if (editor.get(tool.name)) editor.remove(tool.name);
        editor.add({ ...tool, input: structuredClone(tool.input) });
      }
    });
    try {
      await ctx.tool.reload();
    } catch (error) {
      superseded.push(added);
      throw error;
    }
    // Only now is the new registration known to be offered. The one it replaces was
    // kept until here, so a failure above left the server offering what it did before.
    if (registration) superseded.push(registration);
    registration = added;
    for (const [name, entry] of next) registered.set(name, entry);
    // A registration that can't be removed now is tried again after the next one; until
    // then the new one decides, as OpenCode applies registrations in the order they were
    // added.
    for (const old of superseded.splice(0)) {
      try {
        await old?.dispose?.();
      } catch (error) {
        superseded.push(old);
        onError(error);
      }
    }
  }

  // The session's surface: its plan's system text and tools. A session the module
  // doesn't host is refused: this server serves none.
  // With `step`, the surface of a model request: the module runs the session's
  // compaction first and answers the view's render plan, or refuses the request. `model`
  // is the id of the model the request goes to, which tells the module whether the
  // request can carry turn notes.
  async function surfaceOf(sessionID, step = false, model = undefined) {
    // A request's `at_ms` is when it is rendered, by OpenCode's clock: its reply is
    // stamped later, which is how the module knows the view it was produced under.
    const body = step ? { session_id: sessionID, step: true, at_ms: Date.now() } : { session_id: sessionID };
    if (step && typeof model === "string" && model) body.model = model;
    const surface = await call("/oc2/surface", body, step ? STEP_MS : ROUTE_MS);
    if (surface?.managed !== true) throw failure("thalamus_session_not_hosted");
    if (typeof surface.refused === "string") throw failure(surface.refused);
    const tools = Array.isArray(surface.tools) ? surface.tools.filter((tool) => typeof tool?.name === "string") : [];
    return { ...surface, tools };
  }

  // A request's tool list is fixed before its `context` hook runs, so the session's plan
  // tools are registered when each prompt is admitted, ahead of the run's requests.
  async function admit(ctx, sessionID) {
    await ensure(ctx, (await surfaceOf(sessionID)).tools);
  }

  // Each model request of a hosted session carries exactly its plan's system text and
  // tools, with this session's own definitions: OpenCode keeps one definition per name for
  // every session in the folder, and the request takes the definitions the hook leaves.
  // A refused request never reaches the model, and OpenCode leaves no message behind
  // that would end the run. So the module is told why, and ends the run with that
  // reason once OpenCode reports the session idle. Refusals the module made itself are
  // already recorded there.
  async function context(ctx, event) {
    // The request's render is timed from here to the hook's return; `timing` gets the
    // part spent waiting on the module's answer, which includes any wait on the session's
    // compaction provider, and the view the request rendered from.
    const started = now();
    const timing = { wait_ms: 0, view_version: null };
    try {
      await render(ctx, event, timing);
    } catch (error) {
      const code = typeof error?.code === "string" ? error.code : "thalamus_step_failed";
      if (!MODULE_REFUSALS.has(code)) {
        // `detail` names what failed, such as which message a trace couldn't account for,
        // so the module's log can say it; message ids only, never message text.
        const detail = typeof error?.message === "string" ? error.message.slice(0, 300) : undefined;
        await call("/oc2/step/refused", { session_id: event.sessionID, reason: code, detail }).catch(() => {});
      }
      throw error;
    }
    // Sent after the hook has returned and never awaited, so the report holds no request
    // up; a report that fails is dropped. The plugin renders every request afresh, never
    // reusing an earlier one's output.
    const report = {
      session_id: event.sessionID, elapsed_ms: now() - started, wait_ms: timing.wait_ms,
      entries: Array.isArray(event.messages) ? event.messages.length : 0,
      view_version: timing.view_version, cached: false,
    };
    setTimeout(() => {
      Promise.resolve().then(() => call("/oc2/step/rendered", report, ROUTE_MS)).catch(() => {});
    }, 0);
  }

  async function render(ctx, event, timing) {
    const asked = now();
    const surface = await surfaceOf(event.sessionID, true, event.model?.id);
    timing.wait_ms = now() - asked;
    timing.view_version = Number.isSafeInteger(surface.view_version) ? surface.view_version : null;
    // The session's live turn notes, which the auth plugin reads through the routing
    // accessor's `turn_notes()` when it writes this request. The module has already taken
    // them out of the plan's rides, so none is appended to its tool result here.
    rememberTurnNotes(event.sessionID, surface.turn_notes);
    const names = new Set(surface.tools.map((tool) => tool.name));
    allowed.set(event.sessionID, names);
    const offered = event.tools ?? {};
    const missing = surface.tools.filter((tool) => !offered[tool.name]);
    if (missing.length) {
      // Registered now for the next request; this one can't carry them. A plan change
      // offered for install is reported not installed, so it stays pending (and a
      // required one stops the run).
      await ensure(ctx, surface.tools);
      if (surface.install === true) {
        await confirm(event.sessionID, surface.generation, false, "plan_tools_unregistered");
      }
      throw failure("thalamus_plan_tools_unregistered");
    }
    // The plan's system text replaces OpenCode's own prompt, and a plan without any sends
    // none: OpenCode's agent prompt describes its own harness, which a sealed session
    // never runs.
    event.system = typeof surface.system_text === "string" ? [{ type: "text", text: surface.system_text }] : [];
    // A session whose plan names a compaction provider renders from its view's plan.
    let rows;
    if (surface.plan) {
      rememberHostMedia(event.messages);
      rows = await ctx.session.context({ sessionID: event.sessionID });
      let messages = event.messages;
      // After a compaction marker, OpenCode builds the request only from the marker on.
      // The rows the view keeps below the marker are read back from OpenCode through
      // the module and rebuilt as OpenCode would build them.
      if (rows[0]?.type === "compaction") {
        const below = await keptBelow(event.sessionID, rows[0].id);
        messages = [...below.flatMap((row) => restoreRow(row, event.model)), ...messages];
        rows = [...below, ...rows];
      }
      event.messages = renderWithPlan(messages, rows, surface.plan, await clean());
    }
    // The sends the module delivered with a tool result follow that result, on this
    // request and every later one, so the request's bytes never change. They come only
    // from a plan: the compaction plan's tool parts, or the rides-only plan the module
    // answers a session without one.
    const items = surface.plan?.items ?? surface.ride_plan?.items;
    if (carriesRides(items)) {
      rows ??= await ctx.session.context({ sessionID: event.sessionID });
      event.messages = withRides(event.messages, rows, items);
    }
    // The run's output cap (runner contract `max_output_tokens`): never above what the
    // send asked for, nor above the model's own limit, which OpenCode puts here first.
    const cap = surface.limits?.max_output_tokens;
    if (Number.isSafeInteger(cap) && cap > 0) {
      const own = event.options?.maxTokens;
      event.options = { ...event.options, maxTokens: Number.isSafeInteger(own) && own > 0 ? Math.min(own, cap) : cap };
    }
    event.tools = Object.fromEntries(surface.tools.map((tool) => [tool.name, {
      description: typeof tool.description === "string" ? tool.description : "",
      input: structuredClone(inputSchema(tool)),
    }]));
    if (surface.install === true) await confirm(event.sessionID, surface.generation, true);
  }

  // The rows the view keeps below compaction marker `marker`, oldest first. They don't
  // change while the marker is the session's newest, so they're read once per marker.
  const kept = new Map();
  async function keptBelow(sessionID, marker) {
    const cached = kept.get(sessionID);
    if (cached?.marker === marker) return cached.rows;
    const answer = await call("/oc2/rows", { session_id: sessionID, marker });
    if (!Array.isArray(answer?.rows)) throw failure("thalamus_rows_unavailable");
    kept.set(sessionID, { marker, rows: answer.rows });
    return answer.rows;
  }

  // OpenCode writes a compaction marker only when the module asks it to (the module
  // places one at a view's cut). The module supplies the marker's text and the numbering
  // checkpoint it stores, so no model call is made. A compaction the module didn't ask
  // for (a person's `/compact`) is refused, so OpenCode never summarises a session with
  // its own model.
  async function compaction(event) {
    const answer = await call("/oc2/marker", { session_id: event.sessionID });
    if (typeof answer?.summary !== "string" || !answer.checkpoint) throw failure("thalamus_compaction_refused");
    // `keepID` left undefined, not unset: OpenCode's default would keep a text copy of
    // the recent tail beside the summary.
    event.result = { summary: answer.summary, metadata: { keepID: undefined, cortexkit_checkpoint: answer.checkpoint } };
  }

  // Report whether an offered plan change is in effect on this request. The module puts a
  // verified change in effect; an unverified one stays pending, and when it was required
  // the module answers `abort` (its reason, such as `host_relaunch_failed`): the run must
  // stop before any model request.
  async function confirm(sessionID, generation, verified, reason) {
    const body = { session_id: sessionID, generation, verified };
    if (reason) body.reason = reason;
    const answer = await call("/oc2/surface/confirm", body);
    if (answer?.abort) throw failure("host_relaunch_failed");
  }

  // No tool runs for a hosted session unless its plan names it, whatever asked for it.
  function gate(event) {
    const names = allowed.get(event?.sessionID);
    if (!names || !names.has(event?.tool)) throw failure("tool_not_selected");
  }

  // Every prompt registers the session's plan tools first. Text the person typed into an
  // attached terminal then passes the session's pre-user hooks before OpenCode stores it;
  // the runner's own deliveries passed them when written. When the module can't be asked
  // (it is restarting, or doesn't answer in time) the hooks haven't run, and the plan may
  // require one of them, so the text is refused as a hook planned to refuse would refuse
  // it. The plugin doesn't know which sessions have such hooks, so this holds for every
  // session the module hosts; admitting the prompt just above needs the module anyway.
  async function prompt(ctx, event) {
    await admit(ctx, event.sessionID);
    if (event?.metadata?.[DELIVERY_KEY]) return;
    const text = event?.prompt?.text;
    if (typeof text !== "string") return;
    let reply;
    try {
      reply = await call("/oc2/pre_user",
        { session_id: event.sessionID, blocks: [text], deadline_ms: PRE_USER_DEADLINE_MS },
        PRE_USER_DEADLINE_MS + 1_000);
    } catch (error) {
      onError(error);
      throw failure("pre_user_unavailable");
    }
    if (reply?.managed === false) return;
    if (reply?.refused === "pre_user_unavailable") throw failure("pre_user_unavailable");
    const blocks = reply?.blocks;
    if (Array.isArray(blocks) && blocks.length === 1 && typeof blocks[0] === "string") event.prompt.text = blocks[0];
  }

  return { context, gate, prompt, ensure, compaction };
}

// What a permission prompt is answered with on a hosted session. Nobody watches the
// shared server's own prompt, so a request left waiting there would hold the run with no
// sign of why; the plan already chose the session's tools, so a check that would need a
// person's answer is answered no, and the tool fails with this message, which the model
// and the transcript both show.
export function answerPermission(event) {
  if (event.effect !== "ask") return;
  event.effect = "deny";
  event.message = `Thalamus answers permission prompts by rule on hosted sessions: `
    + `${event.action} needs approval, which this session's plan doesn't give`;
}

// The plugin for one project folder. Its hooks are registered before anything that can
// fail: if setup threw first, OpenCode would skip the plugin for the folder and send its
// requests unmanaged. When the module can't be reached, every hook refuses instead.
export function setupWith(ctx, makeCall) {
  let thalamus;
  let broken;
  try {
    const call = makeCall();
    thalamus = createThalamus({ call });
    // Auth plugins on this server choose accounts through routing, per session.
    installRouting(call);
  } catch (error) {
    broken = failure(error?.code ?? "thalamus_unavailable");
  }
  const ready = () => {
    if (broken) throw broken;
    return thalamus;
  };
  return [
    ctx.session.hook("context", (event) => ready().context(ctx, event)),
    ctx.session.hook("prompt", (event) => ready().prompt(ctx, event)),
    ctx.session.hook("compaction", (event) => ready().compaction(event)),
    ctx.tool.hook("execute.before", (event) => ready().gate(event)),
    // Answered by rule even when the module can't be reached: a prompt would wait unseen.
    ctx.permission.hook("evaluate", (event) => answerPermission(event)),
    // Auxiliary model requests have no plan: a title or summary run would send the
    // session's history under OpenCode's own system text and tools.
    ...["title", "generate"].map((kind) =>
      ctx.session.hook(kind, () => { throw failure(`thalamus_${kind}_refused`); })),
  ];
}

export default {
  id: "thalamus",
  async setup(ctx) {
    await Promise.all(setupWith(ctx, () => createClient(linkFromEnv(process.env))));
  },
};
