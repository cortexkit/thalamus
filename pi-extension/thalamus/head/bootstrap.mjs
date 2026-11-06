import { readFile, realpath } from "node:fs/promises";
import { basename, dirname, join } from "node:path";
import { createHeadConnector } from "./connect.mjs";

// The Pi versions a head attaches from: those whose session journal, extension events
// and exported helpers this extension has been proven against on real Pi. The module
// keeps the same list (`SUPPORTED_PI_VERSIONS`), and a module test keeps the two equal.
// Only 1.5.0: thalamus-pi starts every head from that release, and plan tools check a
// call's arguments with the schema validator it ships (head/arguments.mjs), which
// earlier releases don't have.
export const SUPPORTED_VERSIONS = new Set(["1.5.0"]);
// The variable the Pi heads module gives a Pi it starts its launch token in
// (`pi_hosted::LAUNCH_ENV`). The attach names the token, which ties the session to the
// RPC pipe of that Pi: the module reads from it whether a turn runs, stops turns and
// sets each run's model, so this extension does none of those.
export const LAUNCH_ENV = "THALAMUS_HEAD_LAUNCH";
// How the module must say it controls this Pi's turns in its attach reply
// (`RUN_CONTROL` in the module's pi_head/open.rs). A module that doesn't would expect
// this extension to report and stop turns, which it no longer does, so it doesn't
// attach to one.
export const RUN_CONTROL = "rpc";
const MC_TOOLS = new Set(["ctx_reduce", "ctx_expand", "ctx_search", "ctx_memory", "ctx_note"]);
const MC_PATH = /(?:^|[/\\@])(?:magic-context(?:-pi)?|pi-magic-context)(?:[/\\@.]|$)/i;

// The attach-time version check and renderer share the CLI's package resolution. An
// extension-local development dependency must not select a different Pi host.
// The CLI is `dist/cli.js`, or `dist/bundle/cli.js` when run through the package's
// npm bin (Pi 1.5.0 package.json `bin.pi`). Either way the exported helpers come from
// the package's own `dist/index.js`, and `root` is the package's own folder.
export async function readPiPackage({ entry = process.argv[1] } = {}) {
  const unknown = () => Object.assign(new Error("unknown_pi_install"), { code: "unknown_pi_install" });
  const cli = await realpath(entry);
  if (basename(cli) !== "cli.js") throw unknown();
  const parent = dirname(cli);
  const dist = basename(parent) === "bundle" && basename(dirname(parent)) === "dist" ? dirname(parent)
    : basename(parent) === "dist" ? parent : null;
  if (!dist) throw unknown();
  const pkg = JSON.parse(await readFile(join(dist, "..", "package.json"), "utf8"));
  if (pkg.name !== "@earendil-works/pi-coding-agent") throw unknown();
  return { version: pkg.version, entry: join(dist, "index.js"), root: dirname(dist) };
}

export async function readPiVersion(options) {
  return (await readPiPackage(options)).version;
}

function configuredPaths(settings) {
  const extensions = Array.isArray(settings.extensions) ? settings.extensions : [];
  const packages = Array.isArray(settings.packages) ? settings.packages : [];
  return [...extensions, ...packages.map((entry) => typeof entry === "string" ? entry : entry?.source)]
    .filter((entry) => typeof entry === "string");
}

export function magicContextSignal(pi, settings) {
  const tools = pi.getAllTools();
  const commands = pi.getCommands();
  for (const tool of tools) {
    if (MC_TOOLS.has(tool.name)) return `tool ${tool.name}`;
  }
  for (const command of commands) {
    if (/^\/?ctx-/.test(command.name)) return `command /${command.name.replace(/^\//, "")}`;
  }
  // Configured resources may be disabled or fail to load. Refusing those too is
  // intentional: two compactors on one session is worse than an unmanaged Pi.
  for (const path of configuredPaths(settings)) {
    if (MC_PATH.test(path)) return `configured path ${path}`;
  }
  for (const entry of [...tools, ...commands]) {
    if (MC_PATH.test(entry.sourceInfo?.path ?? "")) return `loaded path ${entry.sourceInfo.path}`;
  }
  return null;
}

// The model and limits Pi reports for a session, in the shape the module records.
function reportedModel(model) {
  return model ? {
    provider: model.provider, id: model.id, api: model.api,
    ...(Number.isInteger(model.contextWindow) && model.contextWindow > 0
      ? { context_window: model.contextWindow } : {}),
    ...(Number.isInteger(model.maxTokens) && model.maxTokens > 0
      ? { max_output_tokens: model.maxTokens } : {}),
  } : null;
}

// Takes the launch token once, at extension load, and removes it from the process
// environment, so the tools Pi runs don't inherit it. Answers undefined when there is
// none, or it isn't a token the module makes (64 lowercase hex characters).
export function takeLaunchToken(env = process.env) {
  const token = env[LAUNCH_ENV];
  delete env[LAUNCH_ENV];
  return typeof token === "string" && /^[0-9a-f]{64}$/.test(token) ? token : undefined;
}

export function registerHead(pi, { readVersion = readPiVersion, connect = createHeadConnector, env = process.env,
  launch = takeLaunchToken(env) } = {}) {
  const sessions = new Map();
  function warn(ctx, message) {
    ctx.ui.notify(`Thalamus did not attach this Pi. ${message}`, "warning");
  }

  // session_start is emitted after Pi has loaded every extension, so standalone
  // Magic Context's registrations are visible regardless of extension load order.
  // Pi 1.3: core/agent-session.js:2650-2653,2948-2959; 1.4:2679-2682,2977-2988.
  pi.on("session_start", async (_event, ctx) => {
    let id;
    try { id = ctx.sessionManager.getSessionId(); } catch { /* Report missing session metadata below. */ }
    if (sessions.has(id)) return sessions.get(id).opening;
    const session = { connection: null, initial: null, opening: null };
    sessions.set(id, session);
    session.opening = (async () => {
      let connection;
      try {
        // A Pi the module didn't start has no RPC pipe the module holds, so nothing
        // could tell the module whether its turns run or stop them.
        if (!launch) {
          warn(ctx, "Only a Pi head that thalamus-pi starts attaches; this Pi has no launch token from it.");
          return;
        }
        const version = await readVersion();
        if (!SUPPORTED_VERSIONS.has(version)) {
          warn(ctx, `Unsupported Pi version ${typeof version === "string" ? version : "unknown"}; use Pi 1.5.0.`);
          return;
        }
        const settings = pi.getSettings();
        if (settings?.compaction?.enabled !== false || settings?.cacheWarming !== "off") {
          warn(ctx, 'Set compaction.enabled to false and cacheWarming to "off" in Pi settings.');
          return;
        }
        const signal = magicContextSignal(pi, settings);
        if (signal) {
          warn(ctx, `Standalone Magic Context detected (${signal}); remove or disable that plugin in Pi's extensions/packages.`);
          return;
        }
        const file = ctx.sessionManager.getSessionFile();
        if (typeof id !== "string" || !id || typeof file !== "string" || !file || typeof ctx.cwd !== "string" || !ctx.cwd) {
          warn(ctx, "A persisted Pi session and project directory are required.");
          return;
        }
        connection = connect();
        const initial = await connection.open({
          session_id: id, session_file: file, cwd: ctx.cwd, pi_version: version,
          model: reportedModel(ctx.model), launch,
        });
        if (sessions.get(id) !== session) { connection.close(); return; }
        if (initial?.run_control !== RUN_CONTROL) {
          // The module expects an extension that reports and stops turns itself. Half
          // the work done twice and half not at all is worse than no head: Pi is asked
          // to shut down.
          connection.close();
          ctx.ui.notify("Thalamus did not attach this Pi: the Pi heads module doesn't control Pi's turns as this extension needs; Pi shuts down.", "error");
          ctx.shutdown();
          return;
        }
        session.connection = connection;
        session.initial = initial;
      } catch (error) {
        connection?.close();
        // Never surface a transport error's text, which can contain URLs or credentials.
        // Our refusal codes and Node's system error codes (ECONNREFUSED) are fixed names,
        // so the log says which step failed.
        // A JavaScript fault names only its kind, such as TypeError.
        const named = typeof error?.code === "string" && /^[A-Za-z][A-Za-z0-9_]{0,63}$/.test(error.code) ? error.code
          : ["TypeError", "RangeError", "ReferenceError", "SyntaxError"].includes(error?.name) ? error.name : "";
        const code = named ? ` (${named})` : "";
        warn(ctx, `Could not verify Pi safety or connect to the Pi heads module${code}; check its private discovery file and module availability.`);
      }
    })();
    return session.opening;
  });
  pi.on("session_shutdown", (_event, ctx) => {
    const id = ctx.sessionManager.getSessionId();
    sessions.get(id)?.connection?.close();
    sessions.delete(id);
  });
  return {
    session: (id) => {
      const session = sessions.get(id);
      return session?.connection ? { connection: session.connection, initial: session.initial } : undefined;
    },
    // Settles once this session's attach finished or was declined; never rejects.
    opened: (id) => sessions.get(id)?.opening ?? Promise.resolve(),
  };
}
