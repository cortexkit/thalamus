// Where the plugin in a person's own app keeps its files, and whether it is in such an app at
// all. opencode2-plugin/thalamus/own and pi-extension/thalamus/own hold the same copy of this
// file, because each app loads its plugin's folder as it is.
import { createHash, randomUUID } from "node:crypto";
import { realpath as callbackRealpath } from "node:fs";
import { chmod, mkdir, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { homedir } from "node:os";
import { basename, dirname, join } from "node:path";
import { replaceFile } from "./replace.ts";
import type { KeptTools } from "./tools.ts";
import type { OwnTool } from "./wire.ts";

// Variables of the processes that CortexKit starts for its Fonsos, and of the commands that a
// Fonso runs. The managed plugin deletes some of the first when it loads, which is why its
// link counts, too.
const MANAGED = /^(THALAMUS_(BRIDGE_|HOLDER_|PI_|HEAD_LAUNCH$|MANAGED_HEAD$|OPENCODE_VERSION$|VAULT_RELAY)|CORTEXKIT_MANAGED_CHAT$)/;
const LINKS = ["thalamus.opencode2.link", "thalamus.pi.holder-link.v1"];

// Whether a Fonso's chat runs in this process, or a Fonso started it. The person's plugin
// then registers nothing: such a chat must never turn into a personal one.
export function managedProcess(env: NodeJS.ProcessEnv = process.env, world: object = globalThis): boolean {
  return Object.keys(env).some((name) => MANAGED.test(name)) || LINKS.some((name) => Symbol.for(name) in world);
}

// CortexKit's data folder for the module, by the rule that the module itself follows.
export function dataFolder(env: NodeJS.ProcessEnv = process.env, platform: NodeJS.Platform = process.platform, home: string = homedir()): string {
  const local = platform === "win32"
    ? env.LOCALAPPDATA || (env.USERPROFILE ? join(env.USERPROFILE, "AppData", "Local") : undefined)
    : undefined;
  return join(env.XDG_DATA_HOME || local || join(home, ".local", "share"), "cortexkit", "thalamus-harness", "personal");
}

const digest = (text: string) => createHash("sha256").update(text).digest("hex").slice(0, 32);

// A place's one name, however it is written. What isn't there yet is named by its folder.
async function canonical(path: string): Promise<string> {
  try {
    return await realpath(path);
  } catch {
    const folder = dirname(path);
    return folder === path ? path : join(await canonical(folder), basename(path));
  }
}

export function windowsSpelling(path: string): string {
  const native = path.replaceAll("/", "\\");
  return native.startsWith("\\\\?\\UNC\\") ? "\\\\" + native.slice(8)
    : native.startsWith("\\\\?\\") ? native.slice(4) : native;
}

async function canonicalWindows(path: string): Promise<string> {
  try {
    // The JS realpath can keep the caller's case. The native one asks Windows for the
    // actual spelling, matching Rust when opening the same store under another name.
    return await new Promise<string>((resolve, reject) => {
      callbackRealpath.native(path, (error, resolved) => error ? reject(error) : resolve(resolved));
    });
  } catch (error) {
    const folder = dirname(path);
    if ((error as NodeJS.ErrnoException).code !== "ENOENT" || folder === path) throw error;
    return join(await canonicalWindows(folder), basename(path));
  }
}

export function viewStoreKey(harness: "opencode2" | "pi", canonicalPath: string): string {
  return digest(`${harness}\0${process.platform === "win32" ? windowsSpelling(canonicalPath) : canonicalPath}`);
}

// The folder for the views of the chats in `store`, the file or folder where the app keeps
// them. It can be found without CortexKit, and the module, which removes the files of deleted
// chats, finds it by the same rule.
export async function viewsFolder(data: string, harness: "opencode2" | "pi", store: string): Promise<string> {
  const path = process.platform === "win32" ? await canonicalWindows(windowsSpelling(store)) : await canonical(store);
  return join(data, "views", viewStoreKey(harness, path));
}

const FORMAT = 1;
const isTool = (tool: unknown): tool is OwnTool => typeof (tool as OwnTool | null)?.name === "string" && (tool as OwnTool).name !== "";

// The tools that the module last offered in `folder`.
export async function keptTools(data: string, harness: "opencode2" | "pi", folder: string): Promise<KeptTools> {
  const dir = join(data, "tools");
  const path = join(dir, `${digest(`${harness}\0${await canonical(folder)}`)}.json`);
  return {
    async read() {
      let text: string;
      try {
        text = await readFile(path, "utf8");
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
        throw error;
      }
      const kept = JSON.parse(text) as { format?: unknown; tools?: unknown };
      if (kept?.format !== FORMAT || !Array.isArray(kept.tools) || !kept.tools.every(isTool)) return undefined;
      return kept.tools;
    },
    async write(tools) {
      await mkdir(dir, { recursive: true, mode: 0o700 });
      await chmod(dir, 0o700);
      const part = `${path}.${randomUUID()}.part`;
      try {
        await writeFile(part, JSON.stringify({ format: FORMAT, tools }), { mode: 0o600 });
        await replaceFile(part, path);
      } catch (error) {
        await rm(part, { force: true });
        throw error;
      }
    },
  };
}
