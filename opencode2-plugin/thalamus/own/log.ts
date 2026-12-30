// Why CortexKit didn't take part in something, in a file that the person, or whoever helps
// them, can read. The app goes on without CortexKit and mostly shows nothing, so this is the
// only trace of it. opencode2-plugin/thalamus/own and pi-extension/thalamus/own hold the same
// copy of this file, because each app loads its plugin's folder as it is.
import { appendFile, mkdir, rename, stat } from "node:fs/promises";
import { dirname, join } from "node:path";

export type Log = (message: string, error?: unknown) => void;

const LIMIT = 256 * 1024;
// While CortexKit is away, every request of a chat fails in the same way.
const REPEAT_MS = 60_000;

export function createLog(data: string, harness: "opencode2" | "pi", now: () => number = Date.now): Log & { written: () => Promise<void> } {
  const path = join(data, "logs", `${harness}.log`);
  const told = new Map<string, number>();
  let last = Promise.resolve();

  async function write(line: string): Promise<void> {
    await mkdir(dirname(path), { recursive: true, mode: 0o700 });
    const size = await stat(path).then(({ size }) => size, () => 0);
    if (size > LIMIT) await rename(path, `${path}.1`);
    await appendFile(path, line, { mode: 0o600 });
  }

  const log: Log = (message, error) => {
    const line = [message, ...said(error)].join(": ").replace(/\s+/g, " ").slice(0, 500);
    const at = now();
    if (at - (told.get(line) ?? -Infinity) < REPEAT_MS) return;
    if (told.size >= 100) told.clear();
    told.set(line, at);
    // A full disk or a folder that can't be written must not end anything in the app.
    last = last.then(() => write(`${new Date(at).toISOString()} ${line}\n`)).catch(() => {});
  };
  return Object.assign(log, { written: () => last });
}

// What an error says about itself. The message of a parser quotes the text that it read, which
// can be the chat's, so of such an error only the kind goes into the file.
function said(error: unknown): string[] {
  if (error === undefined) return [];
  if (error instanceof SyntaxError) return ["SyntaxError"];
  const { code, message } = (error ?? {}) as { code?: unknown; message?: unknown };
  return [code, message].filter((part): part is string => typeof part === "string" && part !== "");
}
