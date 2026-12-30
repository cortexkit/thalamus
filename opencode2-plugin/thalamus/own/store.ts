// Where a person's own OpenCode keeps its chats. A plugin isn't told, so this follows
// OpenCode's own rule (packages/cli/src/database-path.ts and packages/util/src/global-roots.ts,
// the same in 2.6.7 and 2.7.0), inside the process that uses it.
import { readdir, readFile } from "node:fs/promises";
import { homedir } from "node:os";
import { dirname, join, resolve } from "node:path";

export type Store = {
  // The database, and the folder that holds the chats' larger files beside it. They are named
  // apart because OPENCODE_DB moves only the first.
  database: string; data: string;
  config: string;
};

const SHARED_CHANNELS = ["latest", "dev", "beta", "next", "prod"];

export function storeOf(channel: string, env: NodeJS.ProcessEnv = process.env, home: string = homedir()): Store | undefined {
  const data = join(env.XDG_DATA_HOME || join(home, ".local", "share"), "opencode");
  const shared = SHARED_CHANNELS.includes(channel) || env.OPENCODE_DISABLE_CHANNEL_DB === "1" || env.OPENCODE_DISABLE_CHANNEL_DB === "true";
  const name = env.OPENCODE_DB ?? (shared ? "opencode.db" : `opencode-${channel.replace(/[^a-zA-Z0-9._-]/g, "-")}.db`);
  // Chats that OpenCode keeps only in memory can't be read by another program.
  if (name === ":memory:") return undefined;
  return { database: resolve(data, name), data, config: env.OPENCODE_CONFIG_DIR ?? join(env.XDG_CONFIG_HOME || join(home, ".config"), "opencode") };
}

// Whether OpenCode compacts a chat by itself when it gets full, which is its default. A plugin
// can't ask for the settings in force, so this reads the files that they come from and takes
// one "no" among them for a no, also one that another file overrules. The mistake to avoid is
// leaving a chat to an OpenCode that never compacts it. Settings that an organization's server
// or a management profile delivers aren't in these files and stay unseen.
export async function compactsByItself(folder: string, store: Store, env: NodeJS.ProcessEnv = process.env, managed: string = managedFolder()): Promise<boolean> {
  const texts = await settingsTexts(folder, store, env, managed);
  return !texts.some(({ text }) => /"compaction"\s*:[\s\S]{0,2000}?"auto"\s*:\s*false/.test(text));
}

// The settings files that OpenCode reads in this folder and that are there, without comments.
export async function settingsTexts(folder: string, store: Store, env: NodeJS.ProcessEnv = process.env, managed: string = managedFolder()): Promise<{ file: string; text: string }[]> {
  const projects = join(store.config, "project");
  const folders = [store.config, managed, ...(await absent(readdir(projects), [])).map((name) => join(projects, name))];
  for (let at = resolve(folder); ; at = dirname(at)) {
    folders.push(at, join(at, ".opencode"));
    if (dirname(at) === at) break;
  }
  const files = folders.flatMap((at) => ["opencode.json", "opencode.jsonc"].map((name) => join(at, name)));
  if (env.OPENCODE_CONFIG) files.push(resolve(folder, env.OPENCODE_CONFIG));
  const texts = await Promise.all(files.map(async (file) => ({ file, text: await absent(readFile(file, "utf8"), "") })));
  return [...texts, { file: "OPENCODE_CONFIG_CONTENT", text: env.OPENCODE_CONFIG_CONTENT ?? "" }]
    .flatMap(({ file, text }) => text === "" ? [] : [{ file, text: withoutComments(text) }]);
}

// The folder of an administrator's settings (OpenCode's packages/core/src/config/discovery.ts).
function managedFolder(): string {
  if (process.platform === "darwin") return "/Library/Application Support/opencode";
  return process.platform === "win32" ? "C:\\ProgramData\\opencode" : "/etc/opencode";
}

const absent = <T>(read: Promise<T>, instead: T): Promise<T> => read.catch((error: { code?: unknown }) => {
  if (["ENOENT", "ENOTDIR", "EACCES", "EPERM"].includes(error.code as string)) return instead;
  throw error;
});

// A string is matched first, so that slashes in one don't start a comment.
const withoutComments = (text: string) => text.replace(/"(?:\\.|[^"\\])*"|\/\/[^\n]*|\/\*[\s\S]*?\*\//g, (found) => (found[0] === '"' ? found : ""));
