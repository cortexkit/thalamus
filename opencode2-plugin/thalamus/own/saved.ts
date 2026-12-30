// The last compaction view of each chat, on disk, for a request that goes out while the
// module can't be reached and the plugin has just been loaded. opencode2-plugin/thalamus/own
// and pi-extension/thalamus/own hold the same copy of this file, because each app loads its
// plugin's folder as it is.
//
// A file holds text of the chat: its summaries, and in OpenCode the messages between the
// view's cut and the compaction marker, which OpenCode no longer hands to a plugin. So the
// folder and its files are for the person's account alone, a new view replaces the file,
// and a deleted chat takes its file with it.
import { randomUUID } from "node:crypto";
import { chmod, mkdir, readFile, rm, writeFile } from "node:fs/promises";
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
const TOO_LARGE = JSON.stringify({ format: FORMAT, too_large: true });

export function createSavedViews(dir: string | undefined, largest = LARGEST) {
  // Only a plain id names a file, so no chat id can reach outside the folder.
  const file = (chat: string) => (dir !== undefined && /^[A-Za-z0-9_-]{1,128}$/.test(chat) ? join(dir, `${chat}.json`) : undefined);
  // One write at a time for each chat, so an older view never lands on a newer one.
  const writing = new Map<string, Promise<void>>();
  const after = (chat: string, work: () => Promise<void>) => {
    const next = (writing.get(chat) ?? Promise.resolve()).then(work);
    const settled = next.catch(() => {}).then(() => { if (writing.get(chat) === settled) writing.delete(chat); });
    writing.set(chat, settled);
    return next;
  };
  return {
    write: (chat: string, view: SavedView) => after(chat, async () => {
      const path = file(chat);
      if (path === undefined) return;
      let text = JSON.stringify({ format: FORMAT, ...view });
      if (text.length > largest) text = TOO_LARGE;
      await mkdir(dir!, { recursive: true, mode: 0o700 });
      await chmod(dir!, 0o700);
      // Its own name for each write: an app that reloads its plugins can have two copies of this
      // one at work for a moment.
      const part = `${path}.${randomUUID()}.part`;
      try {
        await writeFile(part, text, { mode: 0o600 });
        await replaceFile(part, path);
      } catch (error) {
        await rm(part, { force: true });
        throw error;
      }
    }),
    // The chat's view, or undefined when none was written. A file that is there but can't be
    // read throws: its chat had a view, so it mustn't pass for one that never had any.
    async read(chat: string): Promise<SavedView | undefined> {
      const path = file(chat);
      if (path === undefined) return undefined;
      await writing.get(chat);
      let text: string;
      try {
        text = await readFile(path, "utf8");
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
        throw error;
      }
      let kept: Partial<SavedView> & { format?: unknown };
      try {
        kept = JSON.parse(text);
      } catch {
        throw unreadable();
      }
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
