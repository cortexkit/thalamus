import { digest } from "./digest.mjs";
import { compile, render } from "./view.mjs";
import { ordinalMap, ordinalRanges } from "./persist.mjs";

const finished = (message) => message?.info?.role === "user" || typeof message?.info?.time?.completed === "number" || message?.info?.error != null;
const midOf = (message) => message?.info?.id;
const lastPart = (message) => message?.parts?.at(-1)?.id ?? null;
const invalid = () => Object.assign(new Error("invalid_window"), { code: "invalid_window" });

// Counter storage is deliberately injected: the host can collect just the hook's
// work separately from acknowledgement, watch rendering and transport draining.
export function createWindow({ initial, numberParts, exposeModelText = (text) => text, cost = {}, persist = () => {}, resync = () => {} } = {}) {
  if (typeof numberParts !== "function") throw invalid();
  const count = (name, n = 1) => { cost[name] = (cost[name] ?? 0) + n; };
  const hash = (message) => { count("digested"); return digest(message); };
  let ordinals = ordinalMap(initial?.ordinals);
  let current = metadata(initial ?? {});
  let pending = null;
  let raw = [];
  let positions = new Map();
  let entries = new Map();
  let unacknowledged = [];
  let steps = [];
  const removed = new Set();
  let removalBelowCursor = false;
  let started = false;
  let deleted = false;

  function metadata(value, previous = {}) {
    const next = { ...previous, ...value };
    if (typeof next.lineage !== "string" || !Number.isSafeInteger(next.first_ordinal) || next.first_ordinal < 0) throw invalid();
    if (next.cut != null && [next.cut.mid, next.cut.summary_mid, next.cut.first_mid, next.cut.digest].some((value) => typeof value !== "string")) throw invalid();
    next.checkpoint ??= 0;
    if (!Number.isSafeInteger(next.checkpoint) || next.checkpoint < 0) throw invalid();
    next.view ??= { view_version: 0, edits: [] };
    next.compiled = compile(next.view.view_version, next.view.edits);
    return next;
  }

  const hiddenMarker = (message, state) => midOf(message) === state.cut?.mid || midOf(message) === state.cut?.summary_mid;
  const snapshot = (state, map = ordinals) => ({
    lineage: state.lineage, first_ordinal: state.first_ordinal, cut: state.cut ?? null,
    checkpoint: state.checkpoint, view: state.view, ordinals: ordinalRanges(map),
  });

  function tag(messages, checkpoint, cutMid = null) {
    const parts = [];
    for (const message of messages) for (const part of message.parts) {
      parts.push({ mid: midOf(message), role: message.info.role, part, tagRendered: message.tagRendered ?? true });
    }
    count("tagged", parts.length);
    const numbers = numberParts(checkpoint, cutMid, parts);
    if (!Array.isArray(numbers) || numbers.length !== parts.length) throw invalid();
    const tags = new Map();
    let offset = 0, highest = checkpoint;
    const output = messages.map((message) => {
      const rendered = [];
      const messageTags = [];
      for (const part of message.parts) {
        const n = numbers[offset++];
        if (n !== null && (!Number.isSafeInteger(n) || n <= 0)) throw invalid();
        if (n !== null) { highest = Math.max(highest, n); messageTags.push({ part_id: part.id, n }); }
        const prefix = n === null ? "" : `§${n}§ `;
        const expose = (text) => prefix + exposeModelText(text, message.tagRendered ?? true);
        if (typeof part.text === "string" && part.type === "text") rendered.push({ ...part, text: expose(part.text) });
        else if (part.type === "tool" && typeof part.state?.output === "string") rendered.push({ ...part, state: { ...part.state, output: expose(part.state.output) } });
        else if (part.type === "tool" && part.state?.status === "error" && typeof part.state?.metadata?.output === "string" && part.state.metadata.interrupted === true) {
          rendered.push({ ...part, state: { ...part.state, metadata: { ...part.state.metadata, output: expose(part.state.metadata.output) } } });
        } else if (part.type === "tool" && part.state?.status === "error" && typeof part.state?.error === "string") rendered.push({ ...part, state: { ...part.state, error: expose(part.state.error) } });
        else rendered.push(part);
      }
      tags.set(midOf(message), messageTags);
      return { ...message, parts: rendered };
    });
    return { output, highest, tags };
  }

  function build(state, source = raw, map = ordinals) {
    count("prefixRenders");
    const visible = source.filter((message) => !hiddenMarker(message, state));
    try {
      const tagged = tag(render(visible, state.compiled, map), state.checkpoint, state.cut?.first_mid ?? null);
      return { ...state, prefix: tagged.output, highest: tagged.highest, tags: tagged.tags };
    } catch (error) {
      if (error.code === "cut_missing") resync({ lineage: state.lineage, cut: state.cut, reason: "cut_missing", messages: source });
      throw error;
    }
  }

  function recoverCursor(state, source = raw, indexes = positions, map = ordinals) {
    const through = indexes.get(state.acked?.mid);
    if (through !== undefined) {
      let ordinal = state.acked.ordinal;
      for (let index = through; index >= 0; index--) {
        if (!hiddenMarker(source[index], state) && ordinal >= state.first_ordinal) map.set(midOf(source[index]), ordinal--);
      }
    }
    let cursor = null;
    for (let index = 0; index < source.length; index++) {
      const message = source[index], ordinal = map.get(midOf(message));
      if (ordinal !== undefined) cursor = { mid: midOf(message), ordinal, position: index, last_part_id: lastPart(message), last_digest: null };
    }
    if (cursor) cursor.last_digest = hash(source[cursor.position]);
    state.acked = cursor;
  }

  function capture(messages) {
    raw = [];
    positions = new Map();
    for (const message of messages) {
      if (typeof midOf(message) !== "string" || !Array.isArray(message.parts)) throw invalid();
      if (!finished(message)) break;
      positions.set(midOf(message), raw.length);
      raw.push(message);
    }
    // A rebuild is window-sized, and discards references and ordinals belonging
    // to a window the host no longer exposes.
    ordinals = new Map([...ordinals].filter(([mid]) => positions.has(mid)));
    entries = new Map();
    unacknowledged = [];
    steps = [];
  }

  function sentry(state, source = raw, indexes = positions) {
    state.head = midOf(source[0]) ?? null;
    state.end = source.length - 1;
    state.endMid = midOf(source.at(-1)) ?? null;
    state.cutPosition = state.cut ? indexes.get(state.cut.mid) : undefined;
    state.summaryPosition = state.cut?.summary_mid ? indexes.get(state.cut.summary_mid) : undefined;
  }

  function check(messages) {
    if ((midOf(messages[0]) ?? null) !== current.head) return "window_start";
    if (current.cutPosition !== undefined && midOf(messages[current.cutPosition]) !== current.cut.mid) return "cut";
    if (current.summaryPosition !== undefined && midOf(messages[current.summaryPosition]) !== current.cut.summary_mid) return "cut_summary";
    const cursor = current.acked;
    if (cursor) {
      const message = messages[cursor.position];
      if (midOf(message) !== cursor.mid) return "cursor_id";
      if (lastPart(message) !== cursor.last_part_id) return "last_part";
      if (hash(message) !== cursor.last_digest) return "last_digest";
    }
    if (removalBelowCursor) return "removed";
    if (current.end >= 0 && midOf(messages[current.end]) !== current.endMid) return "reported_tail";
    return null;
  }

  function suffixView() {
    return { ...current.compiled, ranges: [] };
  }

  function remember(messages, tags) {
    for (const message of messages) {
      const mid = midOf(message);
      if (hiddenMarker(message, current) || ordinals.has(mid) || entries.has(mid)) continue;
      const entry = { mid, message, tags: tags.get(mid) ?? [] };
      entries.set(mid, entry);
      unacknowledged.push(entry);
    }
  }

  function replay() {
    // Replay runs in the drain. Refresh references to the latest host objects
    // without copying messages or building another suffix array.
    for (const entry of unacknowledged) entry.message = raw[positions.get(entry.mid)];
    return { messages: unacknowledged, steps };
  }

  function push(change, { save = true } = {}) {
    if (deleted) return;
    const prior = pending ?? current;
    const state = metadata(change, prior);
    const changed = state.lineage !== prior.lineage || state.cut?.mid !== prior.cut?.mid || state.cut?.summary_mid !== prior.cut?.summary_mid || state.cut?.first_mid !== prior.cut?.first_mid || state.cut?.digest !== prior.cut?.digest || state.view.view_version !== prior.view.view_version;
    if (changed) {
      if (started) {
        // If the pushed cut is already in the raw window, build the cut-starting
        // suffix and its message-position index now, not in the next model hook.
        const source = raw.slice(state.cut ? positions.get(state.cut.mid) ?? 0 : 0);
        const indexes = new Map(source.map((message, index) => [midOf(message), index]));
        const map = new Map([...ordinals].filter(([mid, ordinal]) => indexes.has(mid) && ordinal >= state.first_ordinal));
        recoverCursor(state, source, indexes, map);
        pending = build(state, source, map);
        sentry(pending, source, indexes);
        pending.frame = { raw: source, positions: indexes, ordinals: map,
          unacknowledged: unacknowledged.filter((entry) => indexes.has(entry.mid)),
          steps: steps.filter((step) => indexes.has(step.included_through_mid)) };
        pending.frame.entries = new Map(pending.frame.unacknowledged.map((entry) => [entry.mid, entry]));
      }
      else current = state;
      if (save) persist(snapshot(state, pending?.frame.ordinals ?? ordinals));
    } else if (Object.hasOwn(change, "acked") && started) {
      recoverCursor(state);
      current.acked = state.acked;
    }
  }

  function acknowledge(reply) {
    if (deleted || reply.accepted !== true || (reply.lineage !== undefined && reply.lineage !== current.lineage)) return;
    let last = current.acked;
    for (const { mid, ordinal } of reply.assigned ?? []) {
      const position = positions.get(mid);
      if (position === undefined || !Number.isSafeInteger(ordinal) || ordinal < current.first_ordinal) continue;
      ordinals.set(mid, ordinal);
      if (!last || position > last.position) last = { mid, ordinal, position, last_part_id: lastPart(raw[position]), last_digest: null };
    }
    if (last && last.last_digest === null) last.last_digest = hash(raw[last.position]);
    current.acked = last;
    if (pending && pending.lineage === current.lineage) {
      for (const { mid, ordinal } of reply.assigned ?? []) if (pending.frame.positions.has(mid)) pending.frame.ordinals.set(mid, ordinal);
      recoverCursor(pending, pending.frame.raw, pending.frame.positions, pending.frame.ordinals);
      pending.frame.unacknowledged = pending.frame.unacknowledged.filter((entry) => !pending.frame.ordinals.has(entry.mid));
      pending.frame.entries = new Map(pending.frame.unacknowledged.map((entry) => [entry.mid, entry]));
      pending.frame.steps = pending.frame.steps.filter((step) => !pending.frame.ordinals.has(step.included_through_mid));
    }
    unacknowledged = unacknowledged.filter((entry) => !ordinals.has(entry.mid));
    for (const mid of entries.keys()) if (ordinals.has(mid)) entries.delete(mid);
    steps = steps.filter((step) => !ordinals.has(step.included_through_mid));
  }

  return {
    push, acknowledge,
    replay,
    snapshot: () => snapshot(pending ?? current, pending?.frame.ordinals ?? ordinals),
    get view() { return current.view; },
    get prefix() { return current.prefix ?? null; },
    get acked() { return current.acked ?? null; },
    remove(mid) {
      const position = positions.get(mid);
      if (position !== undefined && position <= current.end) {
        removed.add(mid);
        removalBelowCursor = true;
      }
    },
    dispose() { deleted = true; raw = []; entries.clear(); unacknowledged = []; steps = []; current.prefix = []; pending = null; removed.clear(); },
    step(messages) {
      if (deleted || !Array.isArray(messages)) throw invalid();
      if (pending) {
        current = pending;
        pending = null;
        ({ raw, positions, ordinals, unacknowledged, steps, entries } = current.frame);
        delete current.frame;
      }
      let reason = started ? check(messages) : null;
      if (!started || reason) {
        capture(messages);
        recoverCursor(current);
        current = build(current);
        sentry(current);
        started = true;
        removed.clear();
        removalBelowCursor = false;
        remember(raw, current.tags);
        if (reason) resync({ lineage: current.lineage, cut: current.cut, reason, messages: raw });
      }
      const suffix = [];
      let split = current.end + 1;
      while (split < messages.length && finished(messages[split])) {
        const message = messages[split++];
        if (typeof midOf(message) !== "string" || !Array.isArray(message.parts)) throw invalid();
        positions.set(midOf(message), raw.length);
        raw.push(message);
        suffix.push(message);
      }
      const visible = suffix.filter((message) => !hiddenMarker(message, current));
      const tagged = tag(render(visible, suffixView(visible), ordinals), current.highest);
      for (const message of tagged.output) current.prefix.push(message);
      current.highest = tagged.highest;
      remember(suffix, tagged.tags);
      sentry(current);
      const unfinished = messages.slice(split).filter((message) => !hiddenMarker(message, current));
      const tail = tag(render(unfinished, suffixView(unfinished), ordinals), current.highest);
      // Retain the newest raw pointers before the host array is overwritten. This
      // updates only message references; it does not copy message contents.
      for (let index = 0; index < raw.length; index++) raw[index] = messages[index];
      // OpenCode keeps the array it passed in. Moving references preserves that
      // identity, avoids argument-count limits and never reads cached bodies.
      let index = 0;
      for (const message of current.prefix) messages[index++] = message;
      for (const message of tail.output) messages[index++] = message;
      messages.length = index;
      const through = midOf(raw.at(-1)) ?? null;
      steps.push({ included_through_mid: through });
      return { lineage: current.lineage, base: current.acked ? { mid: current.acked.mid, ordinal: current.acked.ordinal } : null,
        messages: unacknowledged, steps, replay };
    },
  };
}
