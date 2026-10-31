import { pathToFileURL } from "node:url";
import { readPiPackage } from "./bootstrap.mjs";
import { tagRows } from "./tags.mjs";

// Pi 1.4.0 dist/core/extensions/loader.js:40-64,475-484 supplies host aliases
// to jiti, but native .mjs imports bypass them. Resolve the executing CLI with
// the version check's resolver so an adjacent development copy cannot win.
export async function loadPiRenderer({ entry, ...options } = {}) {
  try {
    const host = await readPiPackage({ entry });
    const pi = await import(pathToFileURL(host.entry).href);
    if (pi.VERSION !== host.version || !["1.3.0", "1.4.0"].includes(host.version)) throw new Error("pi_version_mismatch");
    return createRenderer({ ...options, entryToMessages: pi.sessionEntryToContextMessages,
      project: pi.buildSessionProjection, convertToLlm: pi.convertToLlm });
  } catch {
    throw Object.assign(new Error("pi_host_package_unresolved"), { code: "pi_host_package_unresolved" });
  }
}

const counted = (entry) => ["message", "custom_message", "branch_summary"].includes(entry.type);
const PART_OPS = ["remove_part", "replace_part", "replace_text"];
const invalid = () => Object.assign(new Error("invalid_view"), { code: "invalid_view" });

// Conversion is injected once at attachment, using the host's exported helpers.
// The window and every model hook remain synchronous and never load packages.
export function createRenderer({ entryToMessages, project, convertToLlm, cost = {} }) {
  let raw = [];
  let summary = [];
  let control;
  let pending;
  let dirty = true;
  let cachedCount = 0;
  let prefix = [];
  let highest = 0;
  let tags = new Map();

  function contextMessages(messages) {
    return messages.filter((message) => message.role !== "system").flatMap((message) =>
      ["bashExecution", "branchSummary"].includes(message.role) ? convertToLlm([message]) : [message]);
  }

  function compile(state) {
    const edits = state.view?.edits ?? [];
    if (!Array.isArray(edits) || !Number.isSafeInteger(state.view?.view_version ?? 0)
      || (state.view?.view_version ?? 0) < 0) throw invalid();
    // Part edits change one block of a message the view otherwise keeps, keyed by the
    // entry id and the block's index in the served content (the part key tags use).
    const partEdits = new Map();
    for (const edit of edits) {
      if (!PART_OPS.includes(edit.op)) continue;
      if (typeof edit.mid !== "string" || !Number.isSafeInteger(edit.part) || edit.part < 0
        || (edit.op === "replace_part" && typeof edit.value?.type !== "string")
        || (edit.op === "replace_text" && typeof edit.text !== "string")) throw invalid();
      if (!partEdits.has(edit.mid)) partEdits.set(edit.mid, new Map());
      partEdits.get(edit.mid).set(edit.part, edit);
    }
    const ranges = edits.filter((edit) => !PART_OPS.includes(edit.op)).map((edit, order) => {
      if (!["drop", "replace"].includes(edit.op)
        || !Number.isSafeInteger(edit.from) || edit.from < 0
        || !Number.isSafeInteger(edit.to) || edit.to < edit.from
        || (edit.op === "replace" && !Array.isArray(edit.messages))) throw invalid();
      const messages = edit.op === "drop" ? [] : edit.messages.flatMap((entry) => {
        if (!entry || !counted(entry) || typeof entry.id !== "string") throw invalid();
        return contextMessages(entryToMessages(entry));
      });
      return { from: edit.from, to: edit.to, messages: structuredClone(messages), order, replace: edit.op === "replace" };
    }).sort((a, b) => a.from - b.from || a.order - b.order);
    return { ...state, ranges, partEdits, bits: new Map(state.tag_rendered ?? []),
      replacesSummary: ranges[0]?.replace && ranges[0].from === state.first_ordinal };
  }

  function apply(rows, ordinals) {
    const boundary = (ordinal) => {
      const index = rows.findIndex((row) => (ordinals.get(row.mid) ?? Infinity) >= ordinal);
      return index < 0 ? rows.length : index;
    };
    const output = control.replacesSummary ? [] : [...summary];
    let next = 0;
    for (const range of control.ranges) {
      const from = boundary(range.from), to = boundary(range.to);
      if (from < next) continue;
      for (; next < from; next++) output.push(...rows[next].messages);
      output.push(...range.messages);
      next = to;
    }
    for (; next < rows.length; next++) output.push(...rows[next].messages);
    return output;
  }

  return {
    install(state) {
      const previous = pending ?? control;
      if (previous && previous.lineage === state.lineage
        && previous.view?.view_version === state.view?.view_version
        && previous.first_ordinal === state.first_ordinal
        && previous.cut?.first_mid === state.cut?.first_mid
        && previous.checkpoint === state.checkpoint
        && previous.render_tags === state.render_tags) return;
      pending = compile(state);
    },
    reset(entries) {
      const projection = project(entries, entries.at(-1)?.id ?? null, new Map(entries.map((entry) => [entry.id, entry])));
      raw = [];
      summary = [];
      for (const { sourceEntry, messages } of projection.entries) {
        if (sourceEntry.type === "compaction") summary.push(...contextMessages(messages));
        else if (counted(sourceEntry)) raw.push({ mid: sourceEntry.id, messages: contextMessages(messages) });
      }
      dirty = true;
    },
    append(entries) {
      for (const entry of entries) {
        if (entry.type === "compaction") {
          const kept = entry.firstKeptEntryId === null ? raw.length : raw.findIndex((row) => row.mid === entry.firstKeptEntryId);
          if (kept < 0) throw Object.assign(new Error("cut_missing"), { code: "cut_missing" });
          raw = raw.slice(kept);
          summary = contextMessages(entryToMessages(entry));
          dirty = true;
        } else if (counted(entry)) raw.push({ mid: entry.id, messages: contextMessages(entryToMessages(entry)) });
      }
    },
    context(ordinals) {
      if (pending) {
        control = pending;
        pending = undefined;
        raw = raw.filter((row) => (ordinals.get(row.mid) ?? Infinity) >= control.first_ordinal);
        dirty = true;
      }
      const bits = control.bits;
      if (dirty) {
        cost.prefixRenders?.increment();
        const tagged = tagRows(raw, { checkpoint: control.checkpoint ?? 0,
          cutMid: control.cut?.first_mid ?? null, renderTags: control.render_tags ?? false, bits,
          edits: control.partEdits });
        prefix = apply(tagged.rows, ordinals);
        highest = tagged.highest;
        tags = tagged.tags;
        cachedCount = raw.length;
        dirty = false;
      } else if (cachedCount < raw.length) {
        const tagged = tagRows(raw.slice(cachedCount), { checkpoint: highest, renderTags: control.render_tags ?? false, bits,
          edits: control.partEdits });
        for (const row of tagged.rows) prefix.push(...row.messages);
        for (const [mid, values] of tagged.tags) tags.set(mid, values);
        highest = tagged.highest;
        cachedCount = raw.length;
      }
      // Pi may mutate a returned array; never hand out the cache's array itself.
      return { messages: [...prefix], tags, renderTags: control.render_tags ?? false };
    },
  };
}
