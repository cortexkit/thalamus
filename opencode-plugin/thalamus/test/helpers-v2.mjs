// A stand-in for the OpenCode 2 plugin context: a hook registry with the
// `session.hook`, `tool.hook` and `tool.transform` registration calls that
// 2.0.26's Promise adapter exposes, and a tool editor with the
// list/get/add/update/remove calls a transform receives.
export function fakeHostV2({ builtins = ["read", "shell", "edit"] } = {}) {
  const registered = { session: new Map(), tool: new Map() };
  const transforms = [];
  const registry = (domain) => async (name, callback) => {
    if (registered[domain].has(name)) throw new Error(`duplicate ${domain} hook ${name}`);
    registered[domain].set(name, callback);
    return { dispose: async () => { registered[domain].delete(name); } };
  };
  const ctx = {
    session: { hook: registry("session") },
    tool: {
      hook: registry("tool"),
      async transform(callback) {
        transforms.push(callback);
        return { dispose: async () => { transforms.splice(transforms.indexOf(callback), 1); } };
      },
    },
  };
  // The host awaits each hook and treats a rejection as the hook's refusal.
  const fire = (domain, name, event) => {
    const callback = registered[domain].get(name);
    if (!callback) throw new Error(`no ${domain} hook ${name}`);
    return Promise.resolve().then(() => callback(event));
  };
  return {
    ctx, registered, transforms,
    session: (name, event) => fire("session", name, event),
    tool: (name, event) => fire("tool", name, event),
    // Runs every registered transform over a fresh editor seeded with built-ins.
    editor() {
      const tools = new Map(builtins.map((name) => [name, { id: name, name, description: `builtin ${name}`, input: {}, options: undefined }]));
      const editor = {
        list: () => [...tools.values()],
        get: (id) => tools.get(id),
        namespace() {},
        add: (tool) => { tools.set(tool.name, { ...tool, id: tool.name }); },
        update: (id, update) => { const tool = tools.get(id); if (tool) update(tool); },
        remove: (id) => { tools.delete(id); },
      };
      for (const transform of transforms) transform(editor);
      return tools;
    },
  };
}

// Production reads the bridge token once from a pipe the host passes as an inherited
// descriptor, and refuses one in the environment. Tests seed that per-process read
// (transport.mjs's shared cache) for a descriptor number nothing here opens.
const TEST_TOKEN_FD = 999998;
(globalThis[Symbol.for("thalamus.bridge.inheritedToken")] ??= new Map()).set(TEST_TOKEN_FD, "private-test-token");

export function envV2(url) {
  return { THALAMUS_BRIDGE_URL: url, THALAMUS_BRIDGE_TOKEN_FD: String(TEST_TOKEN_FD), THALAMUS_OPENCODE_VERSION: "2.0.26" };
}

// These fixtures encode OpenCode 2.0.26's `session.prompt` and context event shapes: prompt
// text and delivery metadata, plus model/context fields and a mixed user/tool history. The
// host payloads they mirror are documented in
// `.cortexkit/internal-docs/investigations/harness-step3-opencode2.md` section 3.7.
export function promptEvent(sessionID = "ses_v2") {
  return { sessionID, messageID: "msg_user", prompt: { text: "Fix the failing test" }, delivery: "steer" };
}

export function contextEvent(sessionID = "ses_v2") {
  return {
    sessionID, agent: "build", model: { id: "probe", providerID: "probe" }, system: [], options: {}, tools: {},
    messages: [
      { id: "msg_user", role: "user", content: [{ type: "text", text: "PRIVATE_HISTORY" }] },
      { id: "msg_assistant", role: "assistant", content: [{ type: "tool-call", id: "call_v2", name: "shell", input: { command: "printf PRIVATE_ARGS" } }] },
      { role: "tool", content: [{ type: "tool-result", id: "call_v2", name: "shell", result: "PRIVATE_RESULT" }] },
    ],
  };
}

export function beforeEvent(sessionID = "ses_v2") {
  return { tool: "shell", sessionID, agent: "build", messageID: "msg_assistant", id: "call_v2", input: { command: "npm test" } };
}

export function afterEvent(sessionID = "ses_v2") {
  return { ...beforeEvent(sessionID), status: "completed", result: { content: [{ type: "text", text: "ok" }] } };
}
