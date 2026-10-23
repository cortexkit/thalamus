import { digest } from "./digest.mjs";
import { compile, render } from "./view.mjs";
import { ordinalMap, ordinalRanges } from "./persist.mjs";
import { createCost } from "./cost.mjs";
import { numberParts as defaultNumberParts, exposeModelText as defaultExposeModelText } from "./tags.mjs";
import { requestModel } from "./rides.mjs";

const finished = (message) => message?.info?.role === "user" || typeof message?.info?.time?.completed === "number" || message?.info?.error != null;
const midOf = (message) => message?.info?.id;
const lastPart = (message) => message?.parts?.at(-1)?.id ?? null;
const invalid = () => Object.assign(new Error("invalid_window"), { code: "invalid_window" });

// Counter storage is deliberately injected: the host can collect just the hook's
// work separately from acknowledgement, watch rendering and transport draining.
export function createWindow({ initial, numberParts = defaultNumberParts, exposeModelText = defaultExposeModelText, cost = createCost(), persist = () => {}, resync = () => {} } = {}) {
  if (typeof numberParts !== "function") throw invalid();
  const hash = (message) => { cost.digested.increment(); return digest(message); };
  let ordinals = ordinalMap(initial?.ordinals);
  let tagRendered = new Map();
  for (const [mid, bit] of initial?.tag_rendered ?? []) {
    if (typeof mid !== "string" || typeof bit !== "boolean" || tagRendered.has(mid)) throw invalid();
    tagRendered.set(mid, bit);
  }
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
  let latestModel;
  let prepared;

  function rememberModel(message) {
    if (message?.info?.role === "user") latestModel = requestModel(message.info) ?? latestModel;
  }

  function metadata(value, previous = {}) {
    const next = { ...previous, ...value };
    if (typeof next.lineage !== "string" || !Number.isSafeInteger(next.first_ordinal) || next.first_ordinal < 0) throw invalid();
    if (next.cut != null && [next.cut.mid, next.cut.summary_mid, next.cut.first_mid, next.cut.digest].some((value) => typeof value !== "string")) throw invalid();
    next.checkpoint ??= 0;
    next.render_tags ??= false;
    if (typeof next.render_tags !== "boolean") throw invalid();
    if (!Number.isSafeInteger(next.checkpoint) || next.checkpoint < 0) throw invalid();
    next.view ??= { view_version: 0, edits: [] };
    next.compiled = compile(next.view.view_version, next.view.edits);
    return next;
  }

  const hiddenMarker = (message, state) => midOf(message) === state.cut?.mid || midOf(message) === state.cut?.summary_mid;
  const snapshot = (state, map = ordinals, bits = tagRendered) => ({
    lineage: state.lineage, first_ordinal: state.first_ordinal, cut: state.cut ?? null,
    checkpoint: state.checkpoint, view: state.view, ordinals: ordinalRanges(map),
    render_tags: state.render_tags, tag_rendered: [...bits],
  });

  function freeze(message) {
    // OpenCode supplies fresh objects each step, so retain each message's cleaning
    // policy by message id rather than reading it from those objects again.
    const mid = midOf(message);
    if (!tagRendered.has(mid)) tagRendered.set(mid, current.render_tags);
  }

  function tag(messages, checkpoint, cutMid = null, state = current, bits = tagRendered) {
    // Every counted part advances numbering. Historical bits select cleaning;
    // the session's current policy separately controls visible number prefixes.
    const parts = [];
    for (const message of messages) for (const part of message.parts) {
      parts.push({ mid: midOf(message), role: message.info.role, part, tagRendered: bits.get(midOf(message)) ?? state.render_tags });
    }
    cost.tagged.increment(parts.length);
    const numbers = numberParts(checkpoint, cutMid, parts);
    if (!Array.isArray(numbers) || numbers.length !== parts.length) throw invalid();
    const tags = new Map();
    let offset = 0, highest = checkpoint;
    const output = messages.map((message) => {
      const bit = bits.get(midOf(message)) ?? state.render_tags;
      const rendered = [];
      const messageTags = [];
      for (const part of message.parts) {
        const n = numbers[offset++];
        if (n !== null && (!Number.isSafeInteger(n) || n <= 0)) throw invalid();
        if (n !== null) {
          highest = Math.max(highest, n);
          if (state.render_tags) messageTags.push({ part_id: part.id, n });
        }
        const prefix = n === null || !state.render_tags ? "" : `§${n}§ `;
        const expose = (text) => prefix + exposeModelText(text, bit);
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

  function build(state, source = raw, map = ordinals, bits = tagRendered) {
    cost.prefixRenders.increment();
    const visible = source.filter((message) => !hiddenMarker(message, state));
    try {
      const tagged = tag(render(visible, state.compiled, map), state.checkpoint, state.cut?.first_mid ?? null, state, bits);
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
    const mids = new Set(messages.map(midOf));
    tagRendered = new Map([...tagRendered].filter(([mid]) => mids.has(mid)));
    for (const message of messages) freeze(message);
    for (const message of messages) {
      rememberModel(message);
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
    const added = [];
    for (const message of messages) {
      const mid = midOf(message);
      if (hiddenMarker(message, current) || ordinals.has(mid) || entries.has(mid)) continue;
      const entry = { mid, message, tag_rendered: tagRendered.get(mid), tags: tags.get(mid) ?? [] };
      entries.set(mid, entry);
      unacknowledged.push(entry);
      added.push(entry);
    }
    return added;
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
    if (changed || state.render_tags !== prior.render_tags) {
      if (started) {
        // If the pushed cut is already in the raw window, build the cut-starting
        // suffix and its message-position index now, not in the next model hook.
        const source = raw.slice(state.cut ? positions.get(state.cut.mid) ?? 0 : 0);
        const indexes = new Map(source.map((message, index) => [midOf(message), index]));
        const map = new Map([...ordinals].filter(([mid, ordinal]) => indexes.has(mid) && ordinal >= state.first_ordinal));
        const bits = new Map([...tagRendered].filter(([mid]) => !positions.has(mid) || indexes.has(mid)));
        recoverCursor(state, source, indexes, map);
        pending = build(state, source, map, bits);
        sentry(pending, source, indexes);
        pending.frame = { raw: source, positions: indexes, ordinals: map, tagRendered: bits,
          unacknowledged: unacknowledged.filter((entry) => indexes.has(entry.mid)),
          steps: steps.filter((step) => indexes.has(step.included_through_mid)) };
        pending.frame.entries = new Map(pending.frame.unacknowledged.map((entry) => [entry.mid, entry]));
      }
      else current = state;
      if (changed && save) persist(snapshot(state, pending?.frame.ordinals ?? ordinals, pending?.frame.tagRendered ?? tagRendered));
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

  function swapPending() {
    current = pending;
    pending = null;
    ({ raw, positions, ordinals, tagRendered, unacknowledged, steps, entries } = current.frame);
    delete current.frame;
  }

  // Capture metadata in the same traversal that retains the new raw suffix. The
  // rebuild detector then sees the newest user's model, never a task assistant's.
  function prepare(messages) {
    if (deleted || !Array.isArray(messages)) throw invalid();
    if (pending) swapPending();
    const reason = started ? check(messages) : null;
    const rebuild = !started || !!reason;
    if (rebuild) {
      capture(messages);
      recoverCursor(current);
      removed.clear();
      removalBelowCursor = false;
    }
    const suffix = [];
    let split = rebuild ? raw.length : current.end + 1;
    while (split < messages.length && finished(messages[split])) {
      const message = messages[split++];
      if (typeof midOf(message) !== "string" || !Array.isArray(message.parts)) throw invalid();
      rememberModel(message);
      freeze(message);
      positions.set(midOf(message), raw.length);
      raw.push(message);
      suffix.push(message);
    }
    sentry(current);
    started = true;
    return { messages, reason, rebuild, suffix, split };
  }

  return {
    push, acknowledge,
    replay,
    snapshot: () => snapshot(pending ?? current, pending?.frame.ordinals ?? ordinals, pending?.frame.tagRendered ?? tagRendered),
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
    dispose() { deleted = true; raw = []; entries.clear(); tagRendered.clear(); unacknowledged = []; steps = []; current.prefix = []; pending = null; removed.clear(); },
    async before(messages, hook) {
      prepared = prepare(messages);
      await hook(latestModel);
    },
    step(messages) {
      if (deleted || !Array.isArray(messages)) throw invalid();
      let phase = prepared?.messages === messages ? prepared : prepare(messages);
      prepared = null;
      let rememberAll = phase.rebuild;
      let reason = phase.reason;
      if (pending) {
        // A ride or watch may have rendered the freshly captured suffix while
        // the hook waited. Reuse that render instead of appending the suffix twice.
        phase = prepare(messages);
        rememberAll = true;
        reason ??= phase.reason;
      }
      let added = [];
      if (phase.rebuild) {
        current = build(current);
      }
      if (rememberAll) added = remember(phase.suffix.length ? raw.slice(0, raw.length - phase.suffix.length) : raw, current.tags);
      if (reason) resync({ lineage: current.lineage, cut: current.cut, reason, messages: raw });
      const { suffix, split } = phase;
      const visible = suffix.filter((message) => !hiddenMarker(message, current));
      const tagged = tag(render(visible, suffixView(visible), ordinals), current.highest);
      for (const message of tagged.output) current.prefix.push(message);
      current.highest = tagged.highest;
      for (const entry of remember(suffix, tagged.tags)) added.push(entry);
      sentry(current);
      const unfinished = messages.slice(split);
      for (const message of unfinished) freeze(message);
      const visibleTail = unfinished.filter((message) => !hiddenMarker(message, current));
      const tail = tag(render(visibleTail, suffixView(), ordinals), current.highest);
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
      const confirmation = { included_through_mid: through };
      steps.push(confirmation);
      return { lineage: current.lineage, base: current.acked ? { mid: current.acked.mid, ordinal: current.acked.ordinal } : null,
        messages: added, steps: [confirmation], replay };
    },
  };
}
