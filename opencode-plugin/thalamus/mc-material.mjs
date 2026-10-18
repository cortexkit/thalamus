// Collects the system strings and tool definitions one OpenCode 1 model request
// carries, so Magic Context (MC) can count them before it moves the native
// compaction marker. This file never estimates tokens: MC counts the raw
// strings and schemas. Every rule fails closed. If the request's final system
// strings or its complete set of tool names cannot be known, `requestMaterial`
// returns undefined and the marker waits. A tool whose name is known but whose
// sent definition is not observable is listed by name in `unobserved_tools`.
//
// The examined private OpenCode 1.18.35 bundle runs SessionPrompt.run in this order:
// tool definitions -> system.transform -> in-place system fold ->
// messages.transform -> serialize messages -> LLMRequestPrep.prepare -> params.
// The messages hook can therefore manage the retained system array after MC
// publishes history but BEFORE prepare snapshots its strings. Params is too
// late to rewrite those snapshots; it only verifies management and advances
// the marker. That bundle's ensureTitle bypasses both transform hooks entirely.
//
// The pinned source with the same version differs: prompt.ts:1255 transforms
// messages before request.ts:68 transforms system; request.ts:99-112 snapshots
// strings before params:114. Manage stock arrays at the system hook, and early
// private arrays at the messages hook, always after MC publishes this pass.
// A pass holds exact array identities, not a previous request's authorization;
// multiple candidate arrays refuse the conversation rather than guessing.
// See docs/harness-bridge-protocol.md for both paths and the bundle fingerprint.
//
// plugin/index.ts:284-297 runs each hook for every plugin in turn and awaits
// it. Reading at `chat.params` therefore sees what every plugin left, not just
// what this plugin's own handler saw.

import { stockTitleSystem } from "./mc-title.mjs";

const MAX_DEFINITIONS = 4096;
const MAX_SESSIONS = 1024;
// Side requests that reuse the conversation's session ID but are not a model
// step of the conversation. OpenCode marks them only by agent name: title
// generation uses the hidden `title` agent and compaction uses `compaction`.
// Params exposes the agent name; the system hook exposes only session/model.
// The private title request fires params without either transform hook; stock
// title calls the system hook. Neither may consume the conversation's pass.
const SIDE_AGENTS = new Set(["title", "compaction"]);

const DEFAULT_TITLE = /^(New session - |Child session - )\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/;
const realUser = (message) => message?.info?.role === "user" && Array.isArray(message.parts) &&
  !message.parts.every((part) => "synthetic" in part && part.synthetic);

/** True for a `chat.params` call that belongs to a title or compaction request. */
export function sideRequest(input) {
  return SIDE_AGENTS.has(input?.agent);
}

// The one registered tool OpenCode never sends to the provider (see requestMaterial).
const UNSENT_TOOL = "invalid";
// registry.ts:325-331 appends text to these tools' descriptions after the hook.
const SUFFIXED_TOOLS = new Set(["task", "execute"]);

const plain = (value) => value !== null && typeof value === "object" && !Array.isArray(value);

// MessageV2.latest picks the request's user message by creation time, then ID
// (session/message-v2.ts:595-617); session/prompt.ts:1096,1170 takes the step's
// agent from it, and request.ts:118-121 passes both to `chat.params`.
function latestUser(messages) {
  let user;
  for (const message of messages) {
    const info = message?.info;
    if (info?.role !== "user") continue;
    if (!user || info.time?.created > user.time?.created ||
        (info.time?.created === user.time?.created && info.id > user.id)) user = info;
  }
  return user;
}

export function createMaterialTracker() {
  let sequence = 0;
  let observing = false;
  let batch = [];
  let overflow = false;
  let batchStart = 0;
  const sessions = new Map();

  function session(id) {
    if (typeof id !== "string" || !id) return;
    let state = sessions.get(id);
    if (!state && sessions.size < MAX_SESSIONS) {
      state = { windowStart: 0, pass: undefined, pending: new Set(), pendingAmbiguous: false, info: undefined, users: undefined, titleSeen: false };
      sessions.set(id, state);
    }
    return state;
  }

  return {
    /** Set once this plugin's `tool.definition` hook is installed; without it no tool set can be known. */
    observe() { observing = true; },
    /**
     * Records one `tool.definition` call. `owned` is the schema object this
     * plugin's native-tool handler just set, or undefined for any other tool.
     */
    definition(input, output, owned) {
      if (batch.length >= MAX_DEFINITIONS) { overflow = true; return; }
      batch.push({ id: input?.toolID, output, owned });
    },
    /** A user prompt starts a session loop; its tool pass follows (session/prompt.ts:999-1006, 1081). */
    message(sessionID, output) {
      const state = session(sessionID);
      if (!state) return;
      state.windowStart = ++sequence;
      state.pass = undefined;
      state.pending.clear();
      state.pendingAmbiguous = false;
      state.titleSeen = false;
      if (realUser({ info: output?.message, parts: output?.parts })) {
        state.users?.add(output.message.id);
      }
    },
    info(info) {
      const state = session(info?.id);
      if (state) state.info = { title: info.title, parentID: info.parentID };
    },
    /**
     * Runs first in every `experimental.chat.messages.transform` call, for any
     * session, so each call takes the tool definitions seen since the previous
     * one. It also notes when the calling session's current window opened,
     * before a prompt queued during the pass can move it.
     */
    rotate(sessionID) {
      // Invalidate the previous pass before admission or MC can fail. A refused
      // messages hook never reaches chat.params to consume its claim.
      const state = session(sessionID);
      const pass = { published: false, consumed: false, systems: new Set(state?.pending), ambiguous: state?.pendingAmbiguous, claim: undefined };
      if (state) { state.pass = pass; state.pending.clear(); state.pendingAmbiguous = false; }
      const windowStart = typeof sessionID === "string" ? sessions.get(sessionID)?.windowStart ?? 0 : 0;
      const taken = { definitions: batch, overflow, start: batchStart, observing, windowStart, pass };
      batch = [];
      overflow = false;
      batchStart = ++sequence;
      return taken;
    },
    /**
     * Binds the rotated definitions and the host's message window to the
     * session's next model request. The definitions belong to this request
     * only if no other `messages.transform` ran since this session's previous
     * step request or prompt, and no tool ID appears twice. A second
     * registry pass in that window could otherwise have taken some of this
     * session's definitions, leaving a partial set.
     */
    claim(sessionID, taken, messages) {
      const state = session(sessionID);
      if (!state) return;
      if (!taken || !Array.isArray(messages) || state.pass !== taken.pass) return;
      const ids = taken.definitions.map((definition) => definition.id);
      const user = latestUser(messages);
      state.users = new Set(messages.filter(realUser).map((message) => message.info.id));
      const claim = {
        attributed: taken.observing && !taken.overflow && taken.windowStart > taken.start &&
          ids.every((id) => typeof id === "string" && id) && new Set(ids).size === ids.length,
        definitions: taken.definitions,
        // MC's marker needs the host's original window, not the view MC returns.
        // The bridge replaces the array's contents with that view afterwards.
        messages: [...messages],
        agent: user?.agent,
        userID: user?.id,
      };
      taken.pass.claim = claim;
      taken.pass.published = true;
      return true;
    },
    /** Return the pass's sole request if its retained system still needs management. */
    deferred(sessionID, taken) {
      const state = sessions.get(sessionID);
      if (state?.pass !== taken.pass || taken.pass.ambiguous || taken.pass.systems.size !== 1) return;
      const [request] = taken.pass.systems;
      return request.manage && !request.managed ? request : undefined;
    },
    managed(sessionID, request) {
      const pass = sessions.get(sessionID)?.pass;
      if (!pass?.published || !pass.systems.has(request)) return false;
      request.managed = [...request.system];
      request.agent = pass.claim?.agent;
      request.userID = pass.claim?.userID;
      return true;
    },
    failed(sessionID, taken) {
      const state = sessions.get(sessionID);
      if (state?.pass === taken.pass) state.pass = undefined;
    },
    rejectedSystem(sessionID, request) {
      const state = sessions.get(sessionID);
      if (state?.pass?.systems.has(request)) state.pass = undefined;
      state?.pending.delete(request);
    },
    /**
     * Retains the system-array object OpenCode supplied to the system hook.
     * The operator's OpenCode prompt runner (SessionPrompt.run) folds that
     * array in place before the messages hook. Release v1.18.35 request
     * preparation (LLMRequestPrep) invokes the system hook after messages.
     * Magic Context's guidance must replace the array's strings before request
     * preparation copies them into the provider request; params is too late.
     * A previous request's successful replacement cannot authorize a new array,
     * and title text alone never permits a conversation provider send.
     */
    system(sessionID, output, model) {
      const state = session(sessionID);
      if (!state) return;
      if (state.pass?.consumed) state.pass = undefined;
      const titled = state.info && (state.info.parentID ||
        (typeof state.info.title === "string" && !DEFAULT_TITLE.test(state.info.title)));
      const mayTitle = !titled && !state.titleSeen && (!state.users || state.users.size === 1);
      const readable = Array.isArray(output?.system) && output.system.some((text) => typeof text === "string" && text.length > 0);
      // Known stock title text is exempt. Other readable text is selected for
      // management, including custom titles when a publication seam is available.
      // Only opaque possibly-title input stays undecided.
      const request = { system: output?.system, model, managed: undefined, manage: !stockTitleSystem(output?.system) && (!mayTitle || readable) };
      if (!request.manage) return request;
      const pass = state.pass;
      if (pass && !pass.consumed) {
        if (pass.systems.size < 2) pass.systems.add(request);
        else pass.ambiguous = true;
        request.ready = pass.published;
      } else {
        // A new system hook cannot reuse the completed request's authorization.
        state.pass = undefined;
        if (state.pending.size < 2) state.pending.add(request);
        else state.pendingAmbiguous = true;
      }
      return request;
    },
    /**
     * Array identity means the original system-array object from OpenCode's
     * hook, not another array containing equal strings. If this step has more
     * than one recorded array, report no validated system rather than pick one.
     * A claim records the host's original messages, collected tool definitions,
     * user ID and agent. It lets the bridge describe this request's input to
     * Magic Context when checking whether OpenCode's native compaction marker
     * may advance. Title and compaction params calls leave both records alone.
     * A retry without new transform hooks may reuse the rewritten array, but
     * not the earlier attempt's claim for another marker check: no new messages
     * or tool-definition pass has identified the retry's input.
     */
    request(input) {
      const state = session(input?.sessionID);
      if (!state) return;
      if (sideRequest(input)) {
        if (input.agent === "title") state.titleSeen = true;
        return;
      }
      const pass = state.pass;
      const request = pass?.systems.size === 1 && !pass.ambiguous ? [...pass.systems][0] : undefined;
      const managed = request?.model === input.model && typeof request?.agent === "string" && request.agent === input.agent &&
        typeof request.userID === "string" && request.userID === input.message?.id && Array.isArray(request.system) &&
        Array.isArray(request.managed) && request.system.length === request.managed.length &&
        request.system.every((text, index) => text === request.managed[index]);
      const claim = pass && !pass.consumed ? pass.claim : undefined;
      if (pass) pass.consumed = true;
      // This session's next tool pass starts after this request is sent.
      state.windowStart = ++sequence;
      // A request without a fresh claim, such as a provider retry that reruns
      // the request hooks (session/processor.ts:674), still reaches the caller
      // so the earlier attempt's material is not reused for its usage fact.
      return { claim, system: managed ? [...request.system] : undefined, managed, input };
    },
    forget(sessionID) { sessions.delete(sessionID); },
  };
}

// OpenCode changes some requests' tool definitions after `tool.definition` has
// run, so no hook sees what is sent, although the tool names stay the same.
// session/tools.ts:98 passes each registry schema through
// ProviderTransform.schema, which adds, removes or rewrites schema keywords for
// these models (provider/transform.ts:1575-1713), and session/llm/request.ts:152-158
// adds `strict:false` to every tool for the OpenAI-family packages. Every tool
// of such a request is therefore listed by name only.
function rewritesToolDefinitions(model) {
  const npm = model.api.npm;
  const api = model.api.id;
  const provider = model.providerID;
  return ["@ai-sdk/openai", "@ai-sdk/azure", "@ai-sdk/amazon-bedrock/mantle"].includes(npm) ||
    provider === "moonshotai" || api.toLowerCase().includes("kimi") ||
    provider === "google" || api.includes("gemini");
}

// OpenCode's wildcard match for permission rules (packages/core/src/util/wildcard.ts:3-14).
function wildcard(input, pattern) {
  const normalized = input.replaceAll("\\", "/");
  let escaped = pattern.replaceAll("\\", "/").replace(/[.+^${}()|[\]\\]/g, "\\$&").replace(/\*/g, ".*").replace(/\?/g, ".");
  if (escaped.endsWith(" .*")) escaped = escaped.slice(0, -3) + "( .*)?";
  return new RegExp("^" + escaped + "$", process.platform === "win32" ? "si" : "s").test(normalized);
}

// Permission.disabled (permission/index.ts:204-213): the last rule whose
// permission matches the tool's permission name decides; only a deny for
// pattern "*" removes the tool from the request.
function permissionDisabled(tool, ruleset) {
  const permission = ["edit", "write", "apply_patch"].includes(tool) ? "edit" :
    ["list_mcp_resources", "list_mcp_resource_templates", "read_mcp_resource"].includes(tool) ? "read" : tool;
  const rule = ruleset.findLast((candidate) => wildcard(permission, candidate.permission));
  return rule?.pattern === "*" && rule.action === "deny";
}

const ruleset = (value) => Array.isArray(value) && value.every((rule) => plain(rule) &&
  typeof rule.permission === "string" && typeof rule.pattern === "string" && ["allow", "ask", "deny"].includes(rule.action));

// request.ts:210-216 removes tools denied by the merged agent and session
// permission rules. The request uses the step's agent (session/prompt.ts:1170)
// and session (prompt.ts:1086, 1275); both are read back through the SDK here.
// Unreadable or unexpected rule shapes give no ruleset, and the material is omitted.
async function requestRuleset(client, sessionID, agentName) {
  if (typeof client?.app?.agents !== "function" || typeof client?.session?.get !== "function") return;
  try {
    const [agents, session] = await Promise.all([
      client.app.agents().then((response) => response?.data),
      client.session.get({ path: { id: sessionID } }).then((response) => response?.data),
    ]);
    const agent = Array.isArray(agents) ? agents.find((candidate) => candidate?.name === agentName) : undefined;
    if (!agent || !ruleset(agent.permission) || !plain(session) ||
        (session.permission !== undefined && !ruleset(session.permission))) return;
    return [...agent.permission, ...(session.permission ?? [])];
  } catch {
    return undefined;
  }
}

// MCP tools and MCP resource tools are added to the request directly, without
// passing through `tool.definition` (session/tools.ts:136-387 and 390-489), and
// no OpenCode surface lists the names they are sent under: /experimental/tool
// covers registry tools only (server/routes/instance/httpapi/handlers/experimental.ts:94-104)
// and /mcp reports server status only. Such tools need an MCP client, and
// clients exist only for servers that MCP.status lists (every configured or
// dynamically added server, mcp/index.ts:591-608). An empty status therefore
// means the request carries no MCP tool; any listed server omits the material.
async function withoutMcp(client) {
  if (typeof client?.mcp?.status !== "function") return false;
  try {
    const status = (await client.mcp.status())?.data;
    return plain(status) && Object.keys(status).length === 0;
  } catch {
    return false;
  }
}

/**
 * Returns `{system, tools, unobserved_tools}` for one model request, or
 * undefined when its system strings or its complete tool-name set cannot be known.
 *
 * MC bounds the envelope of a request from a completed provider_response of an
 * earlier request with the same model, the same system digest and the same
 * sorted tool-name set, counting `tools` and `unobserved_tools` together. The
 * names must therefore be exactly the names on the wire: a name too many or too
 * few lets a reading from a different envelope stand in for this one.
 * `tools` holds only definitions whose sent schema is provably this plugin's;
 * every other carried tool is named in `unobserved_tools`, never in both.
 *
 * `unobservedTools` says whether the loaded MC counts `unobserved_tools`. When
 * it is false, a request with any unobserved tool omits the material.
 */
export async function requestMaterial({ claim, system, input }, client, { unobservedTools = false } = {}) {
  const user = input?.message;
  const model = input?.model;
  if (!claim?.attributed || typeof claim.agent !== "string" || claim.agent !== input.agent ||
      typeof claim.userID !== "string" || claim.userID !== user?.id) return;
  if (!Array.isArray(system) || !system.every((text) => typeof text === "string")) return;
  if (typeof model?.api?.npm !== "string" || typeof model.api.id !== "string" || typeof model.providerID !== "string") return;
  // Structured output adds a StructuredOutput tool that never passes through
  // `tool.definition` (session/prompt.ts:1243-1249). GitHub Copilot can add a
  // `_noop` tool depending on the converted history (request.ts:159-175).
  if (user.format?.type === "json_schema" || model.providerID.includes("github-copilot")) return;
  const rules = claim.definitions.length ? await requestRuleset(client, input.sessionID, input.agent) : [];
  if (!rules) return;
  const rewritten = rewritesToolDefinitions(model);
  const tools = [];
  const unobserved = [];
  for (const { id, output, owned } of claim.definitions) {
    // OpenCode registers `invalid` (tool/registry.ts:101, tool/invalid.ts:10)
    // but never sends it: session/llm.ts:317 at v1.18.35 passes
    // `activeTools: Object.keys(prepared.tools).filter((x) => x !== "invalid")`.
    // Only that exact name is excluded, the same way.
    if (id === UNSENT_TOOL) continue;
    // Tools the user message disables or a permission denies are not sent.
    if (user.tools?.[id] === false || permissionDisabled(id, rules)) continue;
    // Only schemas this plugin set are provably the ones OpenCode sends.
    // registry.ts:319-322 ignores a hook's jsonSchema when another plugin
    // replaced `parameters` but left the original jsonSchema, and built-in
    // tools carry only an Effect schema (tool/json-schema.ts:24-26). This
    // plugin's handler always sets a fresh object, which OpenCode then uses.
    // After all hooks ran, OpenCode appends the subagent list to `task` and the
    // MCP catalogue to `execute` (registry.ts:325-331); the hook never sees it.
    let inputSchema;
    if (!rewritten && !SUFFIXED_TOOLS.has(id) && owned !== undefined && output?.jsonSchema === owned &&
        typeof output.description === "string") {
      try {
        inputSchema = JSON.parse(JSON.stringify(owned));
      } catch {
        inputSchema = undefined;
      }
    }
    if (plain(inputSchema)) {
      tools.push({ name: id, description: output.description, inputSchema });
      continue;
    }
    // When the loaded MC does not count unobserved tools, one such tool omits the material.
    if (!unobservedTools) return;
    unobserved.push(id);
  }
  if (!(await withoutMcp(client))) return;
  // The request carries tools sorted by name (request.ts:184). Names are
  // sorted by code unit so the set does not depend on the process locale; the
  // tool IDs are already unique (a repeated ID leaves the claim unattributed).
  tools.sort((a, b) => a.name.localeCompare(b.name));
  return { system: [...system], tools, unobserved_tools: [...new Set(unobserved)].sort() };
}
