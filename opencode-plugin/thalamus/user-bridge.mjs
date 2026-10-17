// User-OpenCode mode: this plugin runs inside an OpenCode server the user
// started, next to Magic Context's own OpenCode plugin. Only sessions the
// Thalamus harness module has enrolled are bridged; every other session is left
// entirely to the other plugins.
//
// Files, in the module's data directory (THALAMUS_HARNESS_DATA_DIR, else
// ${XDG_DATA_HOME:-~/.local/share}/cortexkit/thalamus-harness), folder user-bridge/:
//   endpoint.json  {"version":1,"url":"http://127.0.0.1:<port>","secret":"<hex>","module_instance":"<id>"}
//   enrolled.json  {"version":1,"sessions":{"<session id>":{"project_root":"...","enrolled_at_ms":n}}}
// The folder must be mode 0700 and both files 0600, owned by this user.
//
// Ownership marker: before this plugin does anything for an enrolled session it
// records the session in globalThis[Symbol.for("cortexkit.bridged-sessions")],
// a Map from session ID to {product:"thalamus", version}. Magic Context's plugin
// reads that Map and stands down for the session. Once marked, a session stays
// bridged until this OpenCode process exits, even if it is later removed from
// enrolled.json, so it never moves back to Magic Context's plugin mid-life.
// Hidden historian child sessions this plugin creates are marked the same way,
// with role:"historian-child", as soon as they exist and before their first
// prompt; they are never classified or admitted as user sessions.
import { closeSync, constants, fstatSync, lstatSync, openSync, readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join, isAbsolute } from "node:path";
import { PLUGIN_VERSION, exchange, failure } from "./transport.mjs";
import { eventSession } from "./bridge.mjs";

// Every request this plugin sends the module for a user-mode session, and
// nothing else. mc-relay.mjs sends the Magic Context relay and cancel requests;
// bridge.mjs sends `ready` and the historian host's check-ins. All except
// `admit` (which carries the endpoint secret) carry the session token.
export const USER_MODE_REQUESTS = Object.freeze([
  "/bridge/v2/user/admit",
  "/bridge/v2/magic-context/ready",
  "/bridge/v2/mc/request",
  "/bridge/v2/mc/cancel",
  "/bridge/v2/historian/check-in",
]);

export const BRIDGED_SESSIONS = Symbol.for("cortexkit.bridged-sessions");
// This process's own record of the sessions it has marked. A marked session
// stays bridged for the life of the process even if another plugin rewrites
// or replaces the shared Map.
const MARKED = Symbol.for("thalamus.user-bridge.marked-sessions");
export const USER_ADMIT_MS = 10_000;
const MAX_FILE_BYTES = 1_048_576;

export function userBridgeDir(env = process.env) {
  const configured = env.THALAMUS_HARNESS_DATA_DIR;
  const xdg = env.XDG_DATA_HOME;
  const base = typeof configured === "string" && configured ? configured
    : join(typeof xdg === "string" && isAbsolute(xdg) ? xdg : join(homedir(), ".local", "share"), "cortexkit", "thalamus-harness");
  return join(base, "user-bridge");
}

function refused(code, path) {
  const error = failure(code);
  error.path = path;
  return error;
}

function ownerOnly(stat, mode) {
  const uid = typeof process.getuid === "function" ? process.getuid() : undefined;
  return (stat.mode & 0o777) === mode && (uid === undefined || stat.uid === uid);
}

const printable = (value, max) => typeof value === "string" && value.length > 0 && value.length <= max && /^[\x21-\x7e]+$/.test(value);

function parseEndpoint(value) {
  const match = /^http:\/\/(127\.0\.0\.1|\[::1\]):([0-9]{1,5})\/?$/.exec(value?.url ?? "");
  if (value?.version !== 1 || !match || Number(match[2]) < 1 || Number(match[2]) > 65535 ||
      typeof value.secret !== "string" || !/^[0-9a-fA-F]{16,512}$/.test(value.secret) ||
      !printable(value.module_instance, 128)) return undefined;
  return Object.freeze({ origin: new URL(value.url).origin, secret: value.secret, instance: value.module_instance });
}

function parseEnrolled(value) {
  const sessions = value?.sessions;
  if (value?.version !== 1 || !sessions || typeof sessions !== "object" || Array.isArray(sessions)) return undefined;
  return sessions;
}

/**
 * Synchronous readers for the two files. Each read stats the folder and the
 * file; the file is parsed again only when its mtime, size or inode changed, so
 * classifying a session never waits on anything.
 */
export function createUserFiles({ dir, report = () => {} }) {
  const caches = new Map();
  const reported = new Set();
  function warn(error, key) {
    const id = `${error.code}:${error.path}:${key}`;
    if (reported.has(id)) return;
    reported.add(id);
    report({ code: "THALAMUS_USER_BRIDGE_FILE_REFUSED", reason: error.code, file: error.path });
  }
  // Returns the parsed value, or undefined when the folder or file is absent;
  // throws a named refusal for an insecure or malformed file.
  function read(name, parse) {
    let folder;
    try {
      folder = lstatSync(dir);
    } catch (error) {
      if (error?.code === "ENOENT") return undefined;
      throw refused("user_bridge_dir_unreadable", dir);
    }
    if (!folder.isDirectory() || !ownerOnly(folder, 0o700)) throw refused("user_bridge_dir_not_0700", dir);
    const path = join(dir, name);
    let stat;
    try {
      stat = lstatSync(path);
    } catch (error) {
      if (error?.code === "ENOENT") return undefined;
      throw refused("user_bridge_file_unreadable", path);
    }
    const cached = caches.get(name);
    const key = `${stat.mtimeMs}:${stat.size}:${stat.ino}`;
    if (!stat.isFile() || !ownerOnly(stat, 0o600)) throw refused("user_bridge_file_not_0600", path);
    if (cached?.key === key) return cached.value;
    let fd;
    try {
      fd = openSync(path, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0));
    } catch (error) {
      if (error?.code === "ENOENT") return undefined;
      throw refused("user_bridge_file_unreadable", path);
    }
    try {
      // Check the opened file itself: the path may have been replaced since lstat.
      const opened = fstatSync(fd);
      if (!opened.isFile() || !ownerOnly(opened, 0o600)) throw refused("user_bridge_file_not_0600", path);
      if (opened.size > MAX_FILE_BYTES) throw refused("user_bridge_file_invalid", path);
      let value;
      try {
        value = parse(JSON.parse(readFileSync(fd, "utf8")));
      } catch {
        value = undefined;
      }
      if (value === undefined) throw refused("user_bridge_file_invalid", path);
      caches.set(name, { key: `${opened.mtimeMs}:${opened.size}:${opened.ino}`, value });
      return value;
    } finally {
      closeSync(fd);
    }
  }
  function guarded(name, parse) {
    try {
      return read(name, parse);
    } catch (error) {
      warn(error, name);
      throw error;
    }
  }
  return {
    dir,
    endpoint: () => guarded("endpoint.json", parseEndpoint),
    enrolled: () => guarded("enrolled.json", parseEnrolled),
  };
}

/**
 * Records the session as Thalamus-owned in the shared Map. Throws when the
 * global holds something other than a Map: then Magic Context's plugin cannot
 * be told to stand down, so the session's step must not run.
 */
export function markBridged(sessionID) {
  setMarker(sessionID, Object.freeze({ product: "thalamus", version: PLUGIN_VERSION }));
  ((globalThis[MARKED] ??= new Set())).add(sessionID);
}

/**
 * Marks a hidden historian child session this plugin created, so Magic
 * Context's plugin stands down for it as well. Children are not added to this
 * process's set of bridged user sessions: they are never classified or
 * admitted as user sessions and keep the bridge's own child handling.
 */
export function markHistorianChild(sessionID) {
  setMarker(sessionID, Object.freeze({ product: "thalamus", version: PLUGIN_VERSION, role: "historian-child" }));
}

function setMarker(sessionID, value) {
  if (typeof sessionID !== "string" || !sessionID) throw failure("invalid_identity");
  let map = globalThis[BRIDGED_SESSIONS];
  if (map === undefined) map = globalThis[BRIDGED_SESSIONS] = new Map();
  if (!(map instanceof Map)) throw failure("bridged_sessions_marker_unavailable");
  const entry = map.get(sessionID);
  if (entry?.product !== value.product || entry.version !== value.version || entry.role !== value.role) {
    map.set(sessionID, value);
  }
}

// OpenCode's version is a build constant inside the host, not visible to
// plugins; the server's own health route reports it. The SDK client the host
// passes to plugins already carries the server's address and credentials.
async function hostVersion(client) {
  const raw = client?._client;
  if (typeof raw?.get !== "function") throw failure("opencode_version_unavailable");
  const reply = await raw.get({ url: "/global/health" });
  const version = (reply?.data ?? reply)?.version;
  if (typeof version !== "string" || !version.trim() || version.length > 64) throw failure("opencode_version_unavailable");
  return version;
}

/**
 * The per-plugin-instance user-mode controller handed to createBridge as `user`.
 * `directory` is this OpenCode instance's directory, the directory of every
 * session whose hooks reach this instance.
 */
export function createUserBridge({ env = process.env, directory, client, opencodeVersion, now = () => performance.now(),
  report = (entry) => process.stderr.write(JSON.stringify(entry) + "\n"), files } = {}) {
  files ??= createUserFiles({ dir: userBridgeDir(env), report });
  let version = typeof opencodeVersion === "string" && opencodeVersion ? Promise.resolve(opencodeVersion) : null;

  function marked(sessionID) {
    return globalThis[MARKED]?.has(sessionID) === true;
  }

  return {
    files,
    // Given to the historian executor as `onChild`, so each hidden child
    // session it creates is marked Thalamus-owned before its first prompt.
    markChild: markHistorianChild,
    /**
     * "skip" for a session this plugin must leave alone; "bridged" after the
     * session has been marked. Throws a named refusal when the session is
     * enrolled but cannot be marked.
     */
    classify(sessionID) {
      if (typeof sessionID !== "string" || !sessionID) return "skip";
      if (!marked(sessionID)) {
        let sessions;
        try {
          sessions = files.enrolled();
        } catch {
          // An insecure or malformed enrolled.json enrols nobody; it is reported by name.
          return "skip";
        }
        if (!sessions || !Object.hasOwn(sessions, sessionID)) return "skip";
      }
      markBridged(sessionID);
      return "bridged";
    },
    /** The module instance currently advertised; throws when the endpoint is unusable. */
    instance() {
      const endpoint = files.endpoint();
      if (!endpoint) throw failure("module_endpoint_missing");
      return endpoint.instance;
    },
    /** One admission request; resolves to the session's credential and Magic Context binding. */
    async admit(sessionID) {
      const endpoint = files.endpoint();
      if (!endpoint) throw failure("module_endpoint_missing");
      if (typeof directory !== "string" || !isAbsolute(directory)) throw failure("project_root_unavailable");
      if (!version) version = hostVersion(client);
      let opencode;
      try {
        opencode = await version;
      } catch (error) {
        version = null;
        throw error;
      }
      const reply = await exchange({ origin: endpoint.origin, token: endpoint.secret }, "/bridge/v2/user/admit", {
        session: sessionID, project_root: directory, opencode_version: opencode,
      }, now() + USER_ADMIT_MS, now, { envelope: false });
      if (reply.decision === "not_enrolled") throw failure("module_reports_not_enrolled");
      if (reply.decision !== "bridged") throw failure(reply.decision === "deny" ? "denied" : "invalid_reply");
      if (!printable(reply.session_token, 512) || !reply.binding || typeof reply.binding !== "object") throw failure("invalid_reply");
      return {
        instance: endpoint.instance,
        binding: reply.binding,
        // The same shape as the launch settings, with the session token in the launch token's place.
        settings: Object.freeze({ origin: endpoint.origin, token: reply.session_token, version: opencode }),
      };
    },
  };
}

function refusal(marker, cause) {
  const error = failure(marker);
  error.retryable = true;
  error.reason = "refused";
  error.detail = cause?.code ?? "refused";
  error.message = `${marker}: ${error.detail}`;
  return error;
}

/**
 * Wraps the bridge's hooks so each per-session hook first classifies its
 * session. A skipped session sees no change to input or output and causes no
 * request. A bridged session is marked synchronously, before this hook's first
 * await and so before any later plugin's hook for the same event runs
 * (OpenCode 1.18.35 runs plugins in config order: packages/opencode/src/plugin/index.ts:284-297
 * awaits each hook in turn; :255-262 calls each `event` hook in turn).
 */
export function userHooks(bridge, user) {
  const inner = bridge.hooks;
  function route(sessionID, marker) {
    if (bridge.ownsChild(sessionID)) return "child";
    try {
      return user.classify(sessionID);
    } catch (error) {
      throw refusal(marker, error);
    }
  }
  function sessionHook(name, marker, sessionOf) {
    return function (input, output) {
      if (route(sessionOf(input, output), marker) === "skip") return;
      return inner[name](input, output);
    };
  }
  const MODEL = "THALAMUS_MODEL_SEND_REFUSED";
  const hooks = {
    config: inner.config,
    // OpenCode calls this once per registry tool and names no session; it only
    // records definitions in memory and never changes them.
    "tool.definition": inner["tool.definition"],
    // OpenCode does not await `event` hooks, so this one never throws.
    event(input) {
      try {
        if (route(eventSession(input?.event), MODEL) === "skip") return;
        return inner.event(input);
      } catch {
        // An enrolled session that cannot be marked is refused at its model step.
      }
    },
    "chat.message": sessionHook("chat.message", MODEL, (input) => input?.sessionID),
    "chat.params": sessionHook("chat.params", MODEL, (input) => input?.sessionID),
    "experimental.chat.system.transform": sessionHook("experimental.chat.system.transform", MODEL, (input) => input?.sessionID),
    "experimental.chat.messages.transform"(input, output) {
      const sessionID = output?.messages?.[0]?.info?.sessionID;
      if (route(sessionID, MODEL) === "skip") {
        // Keep the tool-definition batch per step, as the bridge does for
        // every session; this touches only this plugin's memory.
        bridge.rotateDefinitions(sessionID);
        return;
      }
      return inner["experimental.chat.messages.transform"](input, output);
    },
    "experimental.session.compacting": sessionHook("experimental.session.compacting", MODEL, (input) => input?.sessionID),
    "tool.execute.before": sessionHook("tool.execute.before", "THALAMUS_TOOL_REFUSED", (input) => input?.sessionID),
    "tool.execute.after": sessionHook("tool.execute.after", "THALAMUS_TOOL_REFUSED", (input) => input?.sessionID),
  };
  for (const [name, hook] of Object.entries(hooks)) if (typeof hook !== "function") delete hooks[name];
  return hooks;
}
