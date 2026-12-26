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
//
// A head the plugin keeps no request of at all is different: OpenCode unloads a
// directory's plugins after an idle hour, and a replaced server starts with nothing kept.
// That head's own next request would be rendered in full from its stored rows, so the
// fork's base is rendered the same way (`rebuiltBase` in index.ts).
import { mkdirSync, readFileSync, readdirSync, renameSync, rmSync, statSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import type { Message } from "./render.ts";
import { restoreRow } from "./restore.ts";
import type { ModelRef, StoredRow } from "./host.ts";

// The module's refusal when a fork has no base.
export const FORK_BASE_UNAVAILABLE = "fork_base_unavailable";
export const FORK_TOOL_REFUSAL = "This tool isn't available on a quick question.";

// The model messages OpenCode builds for a session's stored rows from its newest
// compaction marker on, as it hands them to the hook. Each row is rebuilt with
// OpenCode's own member order (`"handed"`), which is not the order restore.ts writes for
// a row kept below the marker. The marker row itself is OpenCode's summary of what came
// before, which it sends as a user message carrying the marker's id.
export function rebuildFromMarker(rows: readonly StoredRow[], model: ModelRef): Message[] {
  return rows.flatMap((row): Message[] => {
    if (row.type === "compaction") {
      const summary = (row as { summary?: unknown }).summary;
      return typeof summary === "string" && summary !== ""
        ? [{ id: row.id, role: "user", content: [{ type: "text", text: summary }] } as Message]
        : [];
    }
    return restoreRow(row, model, "handed", "2.3.0");
  });
}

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

// The effort a fork's question runs at, when the module lowered it (`fork_effort`): the
// lowered effort and the head's, which the request keeps as its top-level effort.
export type ForkEffortChange = { effort: string; previous: string };

// Whether `message` is OpenCode's effort marker: a system message whose only item is an
// effort change.
function effortOnly(message: Message) {
  return message.role === "system" && Array.isArray(message.content) && message.content.length === 1
    && message.content[0]?.type === "effort";
}

// The fork's own messages for the question `question` (`branchMessages`), without the
// effort markers OpenCode builds from the fork session's own model switches, and with one
// marker right before the question when `effort` lowers it. The module switches the fork's
// session to the lowered variant before it asks. OpenCode keeps a request's markers only when
// the last one names the request's own effort, and then sends the first one's `previous` as
// the top-level effort. That is the head's effort, so the head's cached prefix still matches.
// An earlier question's lowering is never carried: each question runs at its own effort.
// Undefined when `effort` is given and the question isn't among the messages, so the
// request is refused rather than sent at an effort the module would report wrongly.
export function forkQuestionMessages(messages: readonly Message[], kept: ReadonlySet<string>, question: string,
  effort: ForkEffortChange | undefined, framing?: string): Message[] | undefined {
  const asked = branchMessages(messages, kept).filter((message) => !effortOnly(message));
  if (!effort && framing === undefined) return asked;
  const at = asked.findIndex((message) => message.id === question);
  if (at < 0) return undefined;
  if (framing !== undefined) {
    const message = asked[at];
    if (message.role !== "user") return undefined;
    if (typeof message.content === "string") {
      asked[at] = { ...message, content: `${framing}\n\n${message.content}` };
    } else {
      const [first, ...rest] = message.content;
      if (first?.type !== "text") return undefined;
      asked[at] = { ...message, content: [{ ...first, text: `${framing}\n\n${first.text}` }, ...rest] };
    }
  }
  if (!effort) return asked;
  const marker = { role: "system", content: [{ type: "effort", effort: effort.effort, previous: effort.previous }] } as Message;
  return [...asked.slice(0, at), marker, ...asked.slice(at)];
}

// The host's native assistant reply and tool results, after the current question only.
// Use the hook's messages directly so provider metadata and block order survive.
export function forkSuffix(messages: readonly Message[], question: string, append?: string): Message[] {
  const at = messages.findIndex((message) => message.id === question);
  const suffix = at < 0 ? [] : messages.slice(at + 1).filter((message) => !effortOnly(message));
  if (append !== undefined) suffix.push({ role: "user", content: [{ type: "text", text: append }] });
  return suffix;
}

// OpenCode records an unresolvable call as a native error without invoking an
// executable. Keep the assistant's call intact; carry the refusal as an ordinary
// result under that same call id, including on later asks that carry the branch.
export function forkToolResults(messages: readonly Message[], offered: object): Message[] {
  return messages.map((message) => {
    if (message.role !== "tool" || !Array.isArray(message.content)) return message;
    return {
      ...message,
      content: message.content.map((part) => part.type === "tool-result" && !Object.hasOwn(offered, part.name)
        ? { ...part, result: { type: "text", value: FORK_TOOL_REFUSAL } }
        : part),
    };
  });
}

// A fork's base as a fork's requests start with it: the system text and tools, the
// messages, and what the auth plugin writes beside them (the head's turn notes).
export type ForkBase = { head: { system: unknown; tools: unknown }; messages: readonly Message[]; notes: readonly unknown[] | undefined; generation?: number };

// Why `value`, written out as JSON and read back, would not be sent as the same bytes:
// the place of the first member that JSON changes, or undefined when there is none.
// Null, booleans, finite numbers, strings, arrays and objects read back as themselves; an
// object of any class does too, by its own members, and a member that is `undefined` is
// left out both times. What doesn't: bytes (an attachment's `Uint8Array`), a `URL`, a
// `Date`, a `Map` or `Set`, anything with its own `toJSON`, a function, a `bigint`, a
// number that isn't finite, and an empty slot in an array. Those are read back as another
// kind of value, which the code that builds the provider's request treats differently.
export function notCarriedByJson(value: unknown, at = "base"): string | undefined {
  if (value === null || typeof value === "string" || typeof value === "boolean") return undefined;
  if (typeof value === "number") return Number.isFinite(value) ? undefined : `${at}: a number that isn't finite`;
  if (typeof value !== "object") return `${at}: a ${typeof value}`;
  if (Array.isArray(value)) {
    for (let index = 0; index < value.length; index++) {
      if (value[index] === undefined) return `${at}[${index}]: undefined in an array`;
      const why = notCarriedByJson(value[index], `${at}[${index}]`);
      if (why) return why;
    }
    return undefined;
  }
  if (ArrayBuffer.isView(value) || value instanceof ArrayBuffer || value instanceof URL || value instanceof Date
    || value instanceof Map || value instanceof Set || typeof (value as { toJSON?: unknown }).toJSON === "function") {
    return `${at}: a ${Object.getPrototypeOf(value)?.constructor?.name ?? "value"} JSON reads back as something else`;
  }
  for (const [name, member] of Object.entries(value)) {
    if (member === undefined) continue;
    const why = notCarriedByJson(member, `${at}.${name}`);
    if (why) return why;
  }
  return undefined;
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
  // A fork id names a file only when it is 1 to 128 ASCII letters, digits, `_` or `-`,
  // so no id can reach outside the folder.
  const file = (id: string) => (dir !== undefined && /^[A-Za-z0-9_-]{1,128}$/.test(id) ? join(dir, `${id}.json`) : undefined);
  return {
    // Write `base` for fork `id`, and let go of files past their time. A base holding a
    // value JSON reads back as something else (bytes of an attachment, say) is not
    // written: it would not be the bytes the fork sent. That, like a failure to write,
    // loses nothing a running server needs, so it is reported and not thrown; the fork
    // then doesn't outlive its server.
    save(id: string, base: ForkBase, onError: (error: unknown) => void = () => {}) {
      const path = file(id);
      if (path === undefined || dir === undefined) return;
      try {
        const why = notCarriedByJson(base);
        if (why) {
          onError(new Error(`fork ${id}'s base is not written, so the fork won't outlive this server: ${why}`));
          return;
        }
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
    // Fork `id`'s base as it was written, or undefined when there is none. Throws when it is
    // there and can't be read now: another base must not take its place.
    load(id: string): ForkBase | undefined {
      const path = file(id);
      if (path === undefined) return undefined;
      let text: string;
      try {
        text = readFileSync(path, "utf8");
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
        throw error;
      }
      try {
        const base = JSON.parse(text) as Partial<ForkBase> | null;
        if (!base || typeof base.head !== "object" || base.head === null || !Array.isArray(base.messages)) return undefined;
        const generation = Number.isSafeInteger(base.generation) ? { generation: base.generation } : {};
        return { head: base.head, messages: base.messages, notes: Array.isArray(base.notes) ? base.notes : undefined, ...generation };
      } catch {
        return undefined;
      }
    },
  };
}

export type BaseFiles = ReturnType<typeof createBaseFiles>;
