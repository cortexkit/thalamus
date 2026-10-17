// Collects the system strings and tool definitions one OpenCode 1 model request
// carries, so Magic Context (MC) can count them before it moves the native
// compaction marker. This file never estimates tokens: MC counts the raw
// strings and schemas. Every rule fails closed. If the request's final system
// strings, or the description and JSON schema of any tool it carries, cannot
// be observed, `requestMaterial` returns undefined and the marker waits.
//
// Hook order for one model step, OpenCode v1.18.35 (paths below
// packages/opencode/src):
//  1. session/prompt.ts:1226 SessionTools.resolve -> tool/registry.ts:310-339
//     fires `tool.definition` once per registry tool. Its input names the tool,
//     not the session (packages/plugin/src/index.ts:334).
//  2. session/prompt.ts:1255 `experimental.chat.messages.transform`, MC's pass.
//  3. session/prompt.ts:1272 -> session/llm/request.ts:68-78 fires
//     `experimental.chat.system.transform`, then folds that array in place.
//     request.ts:114 then fires `chat.params` with the same session and model.
// The system strings therefore exist only after MC's pass. The request's
// material is complete when `chat.params` runs, so the marker advances there.
//
// plugin/index.ts:284-297 runs each hook for every plugin in turn and awaits
// it. Reading at `chat.params` therefore sees what every plugin left, not just
// what this plugin's own handler saw.

const MAX_DEFINITIONS = 4096;
const MAX_SESSIONS = 1024;
// Side requests that reuse the conversation's session ID but are not a model
// step of the conversation. OpenCode marks them only by agent name: title
// generation uses the hidden `title` agent (session/prompt.ts:216, request at
// 224-235, forked at 1133-1139 while step 1 resolves its tools) and
// compaction uses `compaction` (session/compaction.ts:399,425). The `small`
// flag they set (prompt.ts:230) never reaches a hook: `chat.params` gets only
// the agent's name (session/llm/request.ts:114-122), and the system hook gets
// only the session and model (request.ts:69-73). Other side requests use a
// fresh session ID (server/routes/instance/httpapi/handlers/project-copy.ts:33)
// or none (agent/agent.ts:381).
const SIDE_AGENTS = new Set(["title", "compaction"]);

/** True for a `chat.params` call that belongs to a title or compaction request. */
export function sideRequest(input) {
  return SIDE_AGENTS.has(input?.agent);
}

// A title request runs only for a top-level session that still has OpenCode's
// default title and exactly one real user message (session/prompt.ts:198-206;
// session/session.ts:48-55). Reminders add only synthetic parts to existing user
// messages (session/reminders.ts:28-88), so counting the step's window matches.
const DEFAULT_TITLE = /^(New session - |Child session - )\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/;
const realUser = (message) => message?.info?.role === "user" && Array.isArray(message.parts) &&
  !message.parts.every((part) => "synthetic" in part && part.synthetic);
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
      state = { windowStart: 0, claim: undefined, systems: [], outstanding: 0, confused: false,
        info: undefined, stepOpen: false, mayTitle: true, titleSeen: false };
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
    message(sessionID) {
      const state = session(sessionID);
      if (!state) return;
      state.windowStart = ++sequence;
      // Each loop forks its own title request at step 1 (session/prompt.ts:1133-1139).
      state.titleSeen = false;
    },
    /** A finished loop's title request no longer stands for the next loop's. */
    idle(sessionID) {
      const state = sessions.get(sessionID);
      if (state) state.titleSeen = false;
    },
    /** Session title and parent, from `session.created`/`session.updated` events. */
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
      const windowStart = typeof sessionID === "string" ? sessions.get(sessionID)?.windowStart ?? 0 : 0;
      const taken = { definitions: batch, overflow, start: batchStart, observing, windowStart };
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
      if (!taken || !Array.isArray(messages)) { state.claim = undefined; state.stepOpen = false; return; }
      const ids = taken.definitions.map((definition) => definition.id);
      const user = latestUser(messages);
      // Unknown session info leaves a title possible: absence proves nothing.
      const titled = state.info && (state.info.parentID ||
        (typeof state.info.title === "string" && !DEFAULT_TITLE.test(state.info.title)));
      state.mayTitle = !titled && messages.filter(realUser).length === 1;
      state.stepOpen = true;
      state.claim = {
        attributed: taken.observing && !taken.overflow && taken.windowStart > taken.start &&
          ids.every((id) => typeof id === "string" && id) && new Set(ids).size === ids.length,
        definitions: taken.definitions,
        // MC's marker needs the host's original window, not the view MC returns.
        // The bridge replaces the array's contents with that view afterwards.
        messages: [...messages],
        agent: user?.agent,
        userID: user?.id,
      };
    },
    /**
     * Whether a system hook call is provably the conversation's model request,
     * so its `system_prompt` fact may be sent. The step's request always fires
     * the hook after the step's messages pass (session/prompt.ts:1255, 1272).
     * A title request fires the same hook with nothing marking it, so while a
     * title request may still be on its way to `chat.params`, the answer is no:
     * sending no system fact is safer than sending the title prompt as the
     * conversation's.
     */
    mainSystem(sessionID) {
      const state = sessions.get(sessionID);
      return Boolean(state?.stepOpen && !(state.mayTitle && !state.titleSeen));
    },
    /**
     * Holds the array OpenCode passed to `experimental.chat.system.transform`.
     * request.ts:58-78 keeps using that same array, including its in-place fold
     * after the hook, so it is read when `chat.params` runs.
     */
    system(sessionID, output) {
      const state = session(sessionID);
      if (!state) return;
      state.outstanding++;
      state.systems.push(output?.system);
    },
    /**
     * Pairs `chat.params` with its request's system array, then hands back the
     * step's claim. Each request fires the system hook and then `chat.params`
     * (request.ts:68-132). When requests of one session overlap, such as the
     * forked title request, the pairing becomes ambiguous and stays refused
     * until every open request has reached `chat.params`.
     */
    request(input) {
      const state = session(input?.sessionID);
      if (!state) return;
      const open = state.outstanding;
      const array = open === 1 && state.systems.length === 1 && !state.confused ? state.systems[0] : undefined;
      state.outstanding = Math.max(0, open - 1);
      state.systems = [];
      state.confused = state.outstanding > 0;
      if (sideRequest(input)) {
        if (input.agent === "title") state.titleSeen = true;
        return;
      }
      const claim = state.claim;
      state.claim = undefined;
      // This session's next tool pass starts after this request is sent.
      state.windowStart = ++sequence;
      // A request without a fresh claim, such as a provider retry that reruns
      // the request hooks (session/processor.ts:674), still reaches the caller
      // so the earlier attempt's material is not reused for its usage fact.
      if (!claim) return { claim: undefined };
      return { claim, system: Array.isArray(array) ? [...array] : undefined, input };
    },
    forget(sessionID) { sessions.delete(sessionID); },
  };
}

// OpenCode changes some requests' tools after `tool.definition` has run, so the
// hook output no longer matches what is sent. session/tools.ts:98 passes each
// registry schema through ProviderTransform.schema, which adds, removes or
// rewrites schema keywords for these models (provider/transform.ts:1575-1713).
// session/llm/request.ts:152-158 adds `strict:false` to every tool for the
// OpenAI-family packages, and request.ts:159-175 can add a whole `_noop` tool
// for GitHub Copilot.
function changesToolsAfterHooks(model) {
  const npm = model?.api?.npm;
  const api = model?.api?.id;
  const provider = model?.providerID;
  if (typeof npm !== "string" || typeof api !== "string" || typeof provider !== "string") return true;
  return ["@ai-sdk/openai", "@ai-sdk/azure", "@ai-sdk/amazon-bedrock/mantle"].includes(npm) ||
    provider === "moonshotai" || api.toLowerCase().includes("kimi") ||
    provider === "google" || api.includes("gemini") || provider.includes("github-copilot");
}

// MCP tools and MCP resource tools are added to the request directly, without
// passing through `tool.definition` (session/tools.ts:136-387 and 390-489), so
// the recorded definitions cannot list them. Such tools need an MCP client, and
// clients exist only for servers that MCP.status lists (every configured or
// dynamically added server, mcp/index.ts:591-608). An empty status therefore
// means the request carries no MCP tool.
async function withoutMcp(client) {
  if (typeof client?.mcp?.status !== "function") return false;
  try {
    const status = (await client.mcp.status())?.data;
    return plain(status) && Object.keys(status).length === 0;
  } catch {
    return false;
  }
}

/** Returns `{system, tools}` for one model request, or undefined when any part cannot be observed. */
export async function requestMaterial({ claim, system, input }, client) {
  const user = input?.message;
  if (!claim?.attributed || typeof claim.agent !== "string" || claim.agent !== input.agent ||
      typeof claim.userID !== "string" || claim.userID !== user?.id) return;
  if (!Array.isArray(system) || !system.every((text) => typeof text === "string")) return;
  // Structured output adds a StructuredOutput tool that never passes through
  // `tool.definition` (session/prompt.ts:1243-1249), so the set would be partial.
  if (user.format?.type === "json_schema" || changesToolsAfterHooks(input.model)) return;
  const tools = [];
  for (const { id, output, owned } of claim.definitions) {
    // A tool the user message disables is not sent (request.ts:210-216). Tools
    // removed by permissions are not visible here and stay listed; MC then
    // counts a tool the request lacks, which can only raise its estimate.
    if (user.tools?.[id] === false) continue;
    // After all hooks ran, OpenCode appends the subagent list to `task` and the
    // MCP catalogue to `execute` (registry.ts:325-331); the hook never sees it.
    if (SUFFIXED_TOOLS.has(id)) return;
    // Only schemas this plugin set are provably the ones OpenCode sends.
    // registry.ts:319-322 ignores a hook's jsonSchema when another plugin
    // replaced `parameters` but left the original jsonSchema, and built-in
    // tools carry only an Effect schema (tool/json-schema.ts:24-26). This
    // plugin's handler always sets a fresh object, which OpenCode then uses.
    if (owned === undefined || output?.jsonSchema !== owned || typeof output.description !== "string") return;
    let inputSchema;
    try {
      inputSchema = JSON.parse(JSON.stringify(owned));
    } catch {
      return;
    }
    if (!plain(inputSchema)) return;
    tools.push({ name: id, description: output.description, inputSchema });
  }
  if (!(await withoutMcp(client))) return;
  // The request carries tools sorted by name (request.ts:184).
  tools.sort((a, b) => a.name.localeCompare(b.name));
  return { system, tools };
}
