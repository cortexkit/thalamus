import { randomUUID } from "node:crypto";
import { readFile, rename, rm, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

type Pin = { format: 1; folder: string; version: string };
type Choice<T> = { pin: Pin; plugin: T };
type Start<T> = { chosen?: Promise<Choice<T> | undefined>; stopped?: boolean };

// OpenCode can set up several project folders and Pi can reload a session. Neither
// should start using a version that arrived after this process chose its plugin.
export function ownLoader<T>(url: string, harness: "opencode2" | "pi", name: string, accepts: (plugin: unknown) => plugin is T, window = false) {
  const folder = dirname(fileURLToPath(url));
  // A working server can come from an older version that doesn't have a window entry.
  const suffix = window ? "-window" : "";
  const workedFile = `worked${suffix}.json`;
  const failedFile = `failed${suffix}.json`;
  const slot = Symbol.for(`cortexkit.own-loader:${folder}${suffix}`);
  const processState = globalThis as Record<symbol, Start<T> | undefined>;
  const state = processState[slot] ??= {};
  const valid = new RegExp(`^versions/${harness}-[a-f0-9]{64}$`);

  async function read(file: string): Promise<unknown> {
    try { return JSON.parse(await readFile(join(folder, file), "utf8")); }
    catch { return undefined; }
  }

  async function pin(file: string): Promise<Pin | undefined> {
    const value = await read(file) as Partial<Pin> | undefined;
    return value?.format === 1 && typeof value.folder === "string" && valid.test(value.folder)
      && typeof value.version === "string" ? value as Pin : undefined;
  }

  async function failed(): Promise<string[]> {
    const value = await read(failedFile) as { format?: unknown; folders?: unknown } | undefined;
    return value?.format === 1 && Array.isArray(value.folders)
      ? value.folders.filter((path): path is string => typeof path === "string" && valid.test(path)) : [];
  }

  async function put(file: string, value: unknown): Promise<void> {
    const stage = join(folder, `.loader-${randomUUID()}`);
    try {
      await writeFile(stage, JSON.stringify(value), { mode: 0o600, flag: "wx" });
      await rename(stage, join(folder, file));
    } catch {
      // The app can still use a plugin when the bookkeeping cannot be written.
      await rm(stage, { force: true }).catch(() => {});
    }
  }

  const noteFailure = async (choice: Pin) => {
    const folders = await failed();
    if (!folders.includes(choice.folder)) await put(failedFile, { format: 1, folders: [...folders, choice.folder] });
  };

  async function choose(): Promise<Choice<T> | undefined> {
    const [current, worked, rejected] = await Promise.all([pin("current.json"), pin(workedFile), failed()]);
    for (const candidate of [current, worked?.folder === current?.folder ? undefined : worked]) {
      if (!candidate || rejected.includes(candidate.folder)) continue;
      try {
        const entry = window ? "window/index.ts" : "index.ts";
        const { default: plugin } = await import(pathToFileURL(join(folder, "..", candidate.folder, "own", entry)).href);
        if (accepts(plugin)) return { pin: candidate, plugin };
      } catch {
        // An import hasn't set the plugin up, so it's safe to try the last good one.
      }
      await noteFailure(candidate);
    }
    return undefined;
  }

  return async <R>(setup: (plugin: T) => R | Promise<R>): Promise<R | undefined> => {
    const choice = await (state.chosen ??= choose());
    if (state.stopped) return undefined;
    if (choice) {
      try {
        const result = await setup(choice.plugin);
        if (!state.stopped && (await pin(workedFile))?.folder !== choice.pin.folder) await put(workedFile, choice.pin);
        return result;
      } catch {
        if (state.stopped) return undefined;
        state.stopped = true;
        await noteFailure(choice.pin);
      }
    } else {
      state.stopped = true;
    }
    console.warn(`CortexKit could not load its ${name} plugin. ${name} will continue without CortexKit.`);
    return undefined;
  };
}
