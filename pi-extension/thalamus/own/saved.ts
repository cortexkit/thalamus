// The last compaction view of each chat, on disk, for a request that goes out while the
// module can't be reached and the plugin has just been loaded. opencode2-plugin/thalamus/own
// and pi-extension/thalamus/own hold the same copy of this file, because each app loads its
// plugin's folder as it is.
//
// A file holds text of the chat: its summaries, and in OpenCode the messages between the
// view's cut and the compaction marker, which OpenCode no longer hands to a plugin. So the
// folder and its files are for the person's account alone, a new view replaces the file,
// and a deleted chat takes its file with it.
//
// Two windows can show one chat, and each saves what the module answered it. So a file says when
// its answer was asked for, and an older answer never replaces a newer one. When the module gives
// a chat's history back to the app, a note to that effect takes the view's place.
import { randomUUID } from "node:crypto";
import { chmod, mkdir, open, readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import type { HostPlan } from "../wire.ts";
import { replaceFile } from "./replace.ts";

export type SavedView = {
  generation: number;
  // The version of the view in use, or null while the chat has none: its messages are then
  // only numbered.
  view: number | null;
  epoch: number;
  plan: HostPlan;
  guidance: string | undefined;
  // OpenCode's compaction marker that the request was built from, and the rows the view
  // keeps from before it, each as the JSON text that OpenCode serves. Pi hands its whole
  // chat to an extension, so there the marker is null and no rows are kept.
  marker: string | null;
  below: string[];
};

const FORMAT = 1;
const unreadable = () => Object.assign(new Error("a saved view can't be read"), { code: "cortexkit_view_unreadable" });
// A larger view isn't written. A note takes its place that `read` can't read as a view, so
// the chat still counts as one that had a view.
const LARGEST = 64 * 1024 * 1024;
// How a file begins (`textOf`), so that its age can be read without the rest.
const HEAD = /^\{"format":1,"asked_at":(\d{1,15}),("app":true)?/;
const textOf = (asked_at: number, rest: object) => JSON.stringify({ format: FORMAT, asked_at, ...rest });
const missing = (error: unknown) => (error as NodeJS.ErrnoException).code === "ENOENT";

// When the kept answer was asked for and whether it gave the history to the app. A file that
// can't be read so far counts as old. Undefined when there is none.
async function ageOf(path: string): Promise<{ asked_at: number; app: boolean } | undefined> {
  let file;
  try {
    file = await open(path, "r");
  } catch (error) {
    if (missing(error)) return undefined;
    throw error;
  }
  try {
    const { buffer, bytesRead } = await file.read(Buffer.alloc(64), 0, 64, 0);
    const found = HEAD.exec(buffer.toString("latin1", 0, bytesRead));
    return { asked_at: Number(found?.[1] ?? 0), app: found?.[2] !== undefined };
  } finally {
    await file.close();
  }
}

export function createSavedViews(dir: string | undefined, largest = LARGEST) {
  // Only a plain id names a file, so no chat id can reach outside the folder.
  const file = (chat: string) => (dir !== undefined && /^[A-Za-z0-9_-]{1,128}$/.test(chat) ? join(dir, `${chat}.json`) : undefined);
  // One write at a time for each chat.
  const writing = new Map<string, Promise<void>>();
  const after = (chat: string, work: () => Promise<void>) => {
    const next = (writing.get(chat) ?? Promise.resolve()).then(work);
    const settled = next.catch(() => {}).then(() => { if (writing.get(chat) === settled) writing.delete(chat); });
    writing.set(chat, settled);
    return next;
  };
  async function put(path: string, asked_at: number, text: string): Promise<void> {
    await mkdir(dir!, { recursive: true, mode: 0o700 });
    await chmod(dir!, 0o700);
    // Its own name for each write: another window of the app writes here, too.
    const part = `${path}.${randomUUID()}.part`;
    try {
      await writeFile(part, text, { mode: 0o600 });
      // Looked at last, because a large view takes a while to write. A time that is still to
      // come is from before the computer's clock was set back.
      const kept = await ageOf(path);
      if (kept !== undefined && kept.asked_at > asked_at && kept.asked_at <= Date.now()) await rm(part, { force: true });
      else await replaceFile(part, path);
    } catch (error) {
      await rm(part, { force: true });
      throw error;
    }
  }

  return {
    // Keeps the view from an answer that was asked for at `asked_at`.
    write: (chat: string, view: SavedView, asked_at: number) => after(chat, async () => {
      const path = file(chat);
      if (path === undefined) return;
      const text = textOf(asked_at, view);
      await put(path, asked_at, text.length > largest ? textOf(asked_at, { too_large: true }) : text);
    }),
    // The app keeps the chat's history again, by an answer that was asked for at `asked_at`.
    giveBack: (chat: string, asked_at: number) => after(chat, async () => {
      const path = file(chat);
      const kept = path === undefined ? undefined : await ageOf(path);
      if (kept !== undefined && !kept.app) await put(path!, asked_at, textOf(asked_at, { app: true }));
    }),
    // The chat's view, or undefined when none was written or the app keeps the history again:
    // by the file, or by an answer asked for at `since` whose note may not be written yet. A file
    // that is there but can't be read throws: its chat had a view, so it mustn't pass for one
    // that never had any.
    async read(chat: string, since = 0): Promise<SavedView | undefined> {
      const path = file(chat);
      if (path === undefined) return undefined;
      await writing.get(chat);
      let text: string;
      try {
        text = await readFile(path, "utf8");
      } catch (error) {
        if (missing(error)) return undefined;
        throw error;
      }
      let kept: Partial<SavedView> & { format?: unknown; asked_at?: unknown; app?: unknown };
      try {
        kept = JSON.parse(text);
      } catch {
        throw unreadable();
      }
      if (kept?.format === FORMAT && Number.isSafeInteger(kept.asked_at) && (kept.app === true || (kept.asked_at as number) < since)) return undefined;
      const whole = kept?.format === FORMAT && Number.isSafeInteger(kept.generation) && Number.isSafeInteger(kept.epoch)
        && (kept.view === null || Number.isSafeInteger(kept.view)) && Array.isArray(kept.plan?.items)
        && Number.isSafeInteger(kept.plan.last_tag) && (kept.marker === null || typeof kept.marker === "string")
        && Array.isArray(kept.below) && kept.below.every((row) => typeof row === "string");
      if (!whole) throw unreadable();
      return kept as SavedView;
    },
    // Every write begun so far has ended.
    settled: async () => { await Promise.all(writing.values()); },
    remove: (chat: string) => after(chat, async () => {
      const path = file(chat);
      if (path !== undefined) await rm(path, { force: true });
    }),
  };
}

export type SavedViews = ReturnType<typeof createSavedViews>;
