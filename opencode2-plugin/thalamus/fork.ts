// Fork answers (llm-runner `fork_answer`): a side question asked against a head's newest
// model request, answered in an empty child session of the head, so the head's history,
// events and usage never change.
//
// The fork's request must start with the head's request byte for byte. Only then does the
// provider read the head's request from its prompt cache instead of paying for it again.
// The plugin keeps each session's last few requests as they went out (stitch.ts), so a
// fork's base is those kept messages themselves, with nothing rebuilt and nothing to
// compare (`forkBase` in index.ts): the request that was the head's newest when the fork
// was prepared, whatever the head has sent since. A head whose request of that moment is
// no longer kept has no base: the fork is refused (`fork_base_unavailable`) rather than
// answered from another request.
import { mkdirSync, readFileSync, readdirSync, renameSync, rmSync, statSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import type { Message } from "./render.ts";

// The module's refusal when a fork has no base.
export const FORK_BASE_UNAVAILABLE = "fork_base_unavailable";

// The fork's own messages: from the child session's request messages, the ones built
// from the rows the module lists for the fork's branch (`kept`, its earlier questions and
// answers) and the new question. A message OpenCode builds without an id (a tool result)
// goes with the message before it.
export function branchMessages(messages: readonly Message[], kept: ReadonlySet<string>): Message[] {
  let keep = false;
  return messages.filter((message) => {
    if (typeof message.id === "string" && message.id) keep = kept.has(message.id);
    return keep;
  });
}

// A fork's base as a fork's requests start with it: the system text and tools, the
// messages, and what the auth plugin writes beside them (the head's turn notes).
export type ForkBase = { head: { system: unknown; tools: unknown }; messages: readonly Message[]; notes: readonly unknown[] | undefined };

// Whether `value` is made only of what JSON carries (null, booleans, finite numbers,
// strings, arrays, plain objects), so that written out and read back it is serialized to
// the same bytes. A member that is `undefined` is left out both times, which is the same.
export function carriedByJson(value: unknown): boolean {
  if (value === null || typeof value === "string" || typeof value === "boolean") return true;
  if (typeof value === "number") return Number.isFinite(value);
  if (Array.isArray(value)) return value.every((item) => item !== undefined && carriedByJson(item));
  if (typeof value !== "object") return false;
  const proto = Object.getPrototypeOf(value);
  if (proto !== Object.prototype && proto !== null) return false;
  return Object.values(value as object).every((member) => member === undefined || carriedByJson(member));
}

// How long a fork's base file is kept. A fork ends ten minutes after its last answered
// question, but one asked steadily lives on; a fork older than this whose server is
// replaced is refused, and its caller prepares a new one.
export const BASE_FILE_KEPT_MS = 6 * 3_600_000;

// Fork bases on disk, one file per fork in `dir`, which is in the server's own state
// folder. A fork's base lives in this plugin's memory, and a fork must keep answering
// from the same base after the server is replaced (a deploy, a crash): the new server's
// plugin starts with nothing in memory and no request of the head kept. So a base is
// written here when it is taken, and read back when a fork asks again and its base
// isn't in memory. The file holds what the fork's requests send, which the server's own
// database beside it holds too, and is readable by this user only. Without a folder,
// nothing is written and a fork doesn't outlive its server.
export function createBaseFiles(dir: string | undefined, now: () => number = Date.now) {
  // A fork id is `fork_` and hexadecimal digits; anything else names no file.
  const file = (id: string) => (dir !== undefined && /^[A-Za-z0-9_-]{1,128}$/.test(id) ? join(dir, `${id}.json`) : undefined);
  return {
    // Write `base` for fork `id`, and let go of files past their time. A base holding a
    // value JSON can't carry (bytes of an attachment, say) is not written: read back, it
    // would not be the bytes the fork sent. Failing to write loses nothing a running
    // server needs, so it is reported and not thrown.
    save(id: string, base: ForkBase, onError: (error: unknown) => void = () => {}) {
      const path = file(id);
      if (path === undefined || dir === undefined) return;
      try {
        if (!carriedByJson(base)) return;
        mkdirSync(dir, { recursive: true, mode: 0o700 });
        for (const name of readdirSync(dir)) {
          const other = join(dir, name);
          if (now() - statSync(other).mtimeMs > BASE_FILE_KEPT_MS) rmSync(other, { force: true });
        }
        writeFileSync(`${path}.part`, JSON.stringify(base), { mode: 0o600 });
        renameSync(`${path}.part`, path);
      } catch (error) {
        onError(error);
      }
    },
    // Fork `id`'s base as it was written, or undefined when there is none to read.
    load(id: string): ForkBase | undefined {
      const path = file(id);
      if (path === undefined) return undefined;
      try {
        const base = JSON.parse(readFileSync(path, "utf8")) as Partial<ForkBase> | null;
        if (!base || typeof base.head !== "object" || base.head === null || !Array.isArray(base.messages)) return undefined;
        return { head: base.head, messages: base.messages, notes: Array.isArray(base.notes) ? base.notes : undefined };
      } catch {
        return undefined;
      }
    },
  };
}

export type BaseFiles = ReturnType<typeof createBaseFiles>;
