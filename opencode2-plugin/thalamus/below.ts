// The rows a compaction view keeps from before OpenCode's compaction marker. OpenCode
// builds a request only from the marker on, so these rows are read back from the module.
import type { StoredRow } from "./host.ts";
import type { RowsAnswer, RowsBody } from "./wire.ts";

const RETRY_MS = 100;
const SESSIONS_KEPT = 64;

const unavailable = () => Object.assign(new Error("thalamus_rows_unavailable"), { code: "thalamus_rows_unavailable" });

export type RowsBelow = { rows: StoredRow[]; texts: string[]; cached: boolean };

// `read` asks the module for one page.
export function createRowsBelow(read: (body: RowsBody) => Promise<RowsAnswer>) {
  const kept = new Map<string, { marker: string; view: number | undefined; rows: StoredRow[]; texts: string[] }>();

  // The texts of the rows kept below `marker`, read a page at a time: one answer holding a
  // large session's rows could pass what the module's link to OpenCode carries in one
  // message. A page that answers `rows_changed` means the view moved between pages, so the
  // rows are read again from the first.
  async function rowTexts(sessionID: string, marker: string): Promise<string[]> {
    for (let restart = 0; restart < 3; restart++) {
      const texts: string[] = [];
      let set: string | undefined;
      for (;;) {
        const page = set === undefined ? { from: texts.length } : { from: texts.length, set };
        const answer = await read({ session_id: sessionID, marker, page });
        if (answer?.refused === "rows_changed") break;
        // The session changed while the module read the rows. Reading them again is harmless.
        if (answer?.reason === "shim_unavailable" && restart < 2) {
          await new Promise((resolve) => setTimeout(resolve, RETRY_MS));
          break;
        }
        const part = answer?.row_texts;
        if (!Array.isArray(part) || !part.every((text) => typeof text === "string")) throw unavailable();
        texts.push(...part);
        set = typeof answer.set === "string" ? answer.set : undefined;
        if (answer.next === undefined) return texts;
        // Each page must move on, so a wrong answer can't keep the request waiting.
        if (part.length === 0 || answer.next !== texts.length || set === undefined) throw unavailable();
      }
    }
    throw unavailable();
  }

  // The rows view `view` keeps below compaction marker `marker`, oldest first, and
  // whether they came from this cache. A view keeps the session's history from its cut,
  // the oldest message it keeps, and the module answers only the rows from that cut up to
  // the marker. A later view that cuts earlier keeps rows an earlier answer left out, so
  // the cache holds one answer per marker and view, and a new view reads again. The
  // module sends each row as the JSON text OpenCode served it, and a row is parsed here
  // from that text, so its objects keep OpenCode's own key order: a message rebuilt from
  // it is the same bytes OpenCode built for that row before the marker. Only the sessions
  // that rendered most lately keep their rows: these can hold large tool outputs, and the
  // plugin lives as long as its OpenCode server. A session dropped here reads its rows
  // again at its next request.
  return async (sessionID: string, marker: string, view: number | undefined): Promise<RowsBelow> => {
    const cached = kept.get(sessionID);
    if (cached?.marker === marker && cached.view === view) {
      kept.delete(sessionID);
      kept.set(sessionID, cached);
      return { rows: cached.rows, texts: cached.texts, cached: true };
    }
    const texts = await rowTexts(sessionID, marker);
    const rows = parseRows(texts);
    kept.delete(sessionID);
    kept.set(sessionID, { marker, view, rows, texts });
    if (kept.size > SESSIONS_KEPT) kept.delete(kept.keys().next().value!);
    return { rows, texts, cached: false };
  };
}

export function parseRows(texts: readonly string[]): StoredRow[] {
  try {
    return texts.map((text) => JSON.parse(text) as StoredRow);
  } catch {
    throw unavailable();
  }
}
