// Where a person's own Pi keeps its chats. The OpenCode plugin's counterpart is
// opencode2-plugin/thalamus/own/store.ts.
import { realpathSync } from "node:fs";
import { basename, dirname, isAbsolute, join, relative } from "node:path";
import { windowsSpelling } from "./place.ts";

// `sessions` is the folder that holds the chats' files, directly or in one folder for each
// project, and `config` the one with Pi's settings.
export type Store = { sessions: string; config: string };

// Pi's default is one folder for each project inside `sessions`. All of them are one store,
// so that a chat keeps its name when it is opened from another project. A folder that the
// person chose (`--session-dir`, or the setting) is a store of its own.
export function storeOf(agentDir: string, sessionDir: string): Store {
  const usual = join(agentDir, "sessions");
  const own = sessionDir !== "" && outside(usual, sessionDir);
  return { sessions: own ? sessionDir : usual, config: agentDir };
}

function outside(usual: string, sessionDir: string): boolean {
  if (process.platform !== "win32") {
    const inside = relative(usual, sessionDir);
    return inside.startsWith("..") || isAbsolute(inside);
  }
  const root = physical(windowsSpelling(usual));
  const selected = physical(windowsSpelling(sessionDir));
  // path.relative is case-insensitive on Windows, even for directories that distinguish case.
  // Compare only after Windows has resolved each existing component to its actual name.
  return selected !== root && !selected.startsWith(root + "\\");
}

function physical(path: string): string {
  try {
    return windowsSpelling(realpathSync.native(path));
  } catch (error) {
    const folder = dirname(path);
    if ((error as NodeJS.ErrnoException).code !== "ENOENT" || folder === path) throw error;
    return join(physical(folder), basename(path));
  }
}
