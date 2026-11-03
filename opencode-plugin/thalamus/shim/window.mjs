import { digest, frozenDigest } from "./digest.mjs";
import { createHash, randomUUID } from "node:crypto";
import { compile, render } from "./view.mjs";
import { ordinalMap, ordinalRanges } from "./persist.mjs";
import { createCost } from "./cost.mjs";
import { numberParts as defaultNumberParts, exposeModelText as defaultExposeModelText } from "./tags.mjs";
import { requestModel } from "./rides.mjs";
import { stampRender } from "./queue.mjs";
import { completedOpeners, isEntry } from "./numbered.mjs";

// A dead step: an assistant with no parts, never completed and never marked with an
// error. The running step's own assistant is created after the step loads its messages
// (OpenCode 1.18.35 `session/prompt.ts`, step loop), so one here is a step whose loop died
// before the model call. OpenCode never finalizes it and never sends it to the model.
const deadStep = (message) => message?.info?.role === "assistant" && Array.isArray(message?.parts) && message.parts.length === 0 &&
  typeof message?.info?.time?.completed !== "number" && message?.info?.error == null;
// A dead step never changes again, so it must not hold back the messages after it.
const finished = (message) => message?.info?.role === "user" || typeof message?.info?.time?.completed === "number" || message?.info?.error != null || deadStep(message);
const midOf = (message) => message?.info?.id;
// A counted message is a transcript entry (compaction contract W4.2, the rule llm-runner
// 0.8 numbers by): every row but the two rows of a compaction pair whose summary
// completed, which are the host's marker. A dead step and an unfinished pair count,
// with no numbered parts. `openers` names the completed pairs' opening user messages,
// found over the step's whole message list. The runner never stores, orders, numbers
// or serves an uncounted row.
export const counted = (message, openers = new Set()) => isEntry(message, openers);
const lastPart = (message) => message?.parts?.at(-1)?.id ?? null;
const invalid = () => Object.assign(new Error("invalid_window"), { code: "invalid_window" });
const bytes = (text) => Buffer.byteLength(text ?? "");
const landingEdit = (edit) => (edit.op === "append" && edit.field === "output") ||
  (edit.op === "insert" && edit.messages?.some((message) => midOf(message)?.startsWith("thalamus-send-")));
const messageChars = (message) => message.parts.reduce((sum, part) => sum + (part.type === "text" || part.type === "reasoning" ? bytes(part.text) : part.type === "tool" ? bytes(JSON.stringify(part.state?.input ?? null)) + bytes(part.state?.output) : part.type === "file" ? bytes(part.url) : 0), 0);

function changeText(part, expose, labelMedia = false) {
  if (typeof part.text === "string" && part.type === "text") return { ...part, text: expose(part.text) };
  if (labelMedia && part.type === "tool" && part.state?.status === "completed" &&
      !(typeof part.state.output === "string" && part.state.output.length > 0) &&
      Array.isArray(part.state.attachments) && part.state.attachments.length > 0) {
    const label = part.state.attachments.every((file) => typeof file.mime === "string" && file.mime.startsWith("image/")) ? "[image]" : "[media]";
    return { ...part, state: { ...part.state, output: expose(label) } };
  }
  if (part.type === "tool" && typeof part.state?.output === "string") return { ...part, state: { ...part.state, output: expose(part.state.output) } };
  if (part.type === "tool" && part.state?.status === "error" && typeof part.state?.metadata?.output === "string" && part.state.metadata.interrupted === true) return { ...part, state: { ...part.state, metadata: { ...part.state.metadata, output: expose(part.state.metadata.output) } } };
  if (part.type === "tool" && part.state?.status === "error" && typeof part.state?.error === "string") return { ...part, state: { ...part.state, error: expose(part.state.error) } };
  return part;
}

// Counter storage is deliberately injected: the host can collect just the hook's
// work separately from acknowledgement, watch rendering and transport draining.
// The open reply's model-view digests by message id, or null when it carries none.
function frozenMap(value) {
  if (value == null) return null;
  if (typeof value !== "object" || Array.isArray(value)) throw invalid();
  const map = new Map();
  for (const [mid, digest] of Object.entries(value)) {
    if (typeof digest !== "string") throw invalid();
    map.set(mid, digest);
  }
  return map.size ? map : null;
}

export function createWindow({ initial, numberParts = defaultNumberParts, exposeModelText = defaultExposeModelText, cost = createCost(), persist = () => {}, resync = () => {}, synchronize } = {}) {
  // The opening user messages of the completed compaction pairs in the step's messages.
  let openers = new Set();
  const countedHere = (message) => counted(message, openers);
  if (typeof numberParts !== "function") throw invalid();
  const hash = (message, of = digest) => { cost.digested.increment(); return of(message); };
  let ordinals = ordinalMap(initial?.ordinals);
  let tagRendered = new Map();
  for (const [mid, bit] of initial?.tag_rendered ?? []) {
    if (typeof mid !== "string" || typeof bit !== "boolean" || tagRendered.has(mid)) throw invalid();
    tagRendered.set(mid, bit);
  }
  let current = metadata(initial ?? {});
  let captureSteps = initial?.capture_steps === true;
  let captureSource = initial?.capture_source ?? null;
  const authoredMessages = new WeakSet();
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
  // The model-view digests the runner holds for the window's messages, from the open
  // reply. They are compared once, at the first step after the open, with OpenCode's
  // current copies: a message changed while the host was stopped would otherwise
  // reach the model on the same lineage.
  let frozen = frozenMap(initial?.frozen_digests);
  let latestModel;
  let prepared;

  function rememberModel(message) {
    if (message?.info?.role === "user") latestModel = requestModel(message.info) ?? latestModel;
  }
  let receipts = initial?.landing_receipts ?? [];
  let templates = new Map((initial?.landing_templates ?? []).map((landing) => [landing.id, landing]));
  let desired = (initial?.staged_landings ?? []).map((id) => templates.get(id)).filter(Boolean);
  let staged = desired.filter((landing) => ![...receipts, ...(initial?.steer_receipts ?? [])].some((receipt) => receipt.slot === landing.slot));
  let stagedSteers = (initial?.staged_steers ?? []).filter((steer) => ![...receipts, ...(initial?.steer_receipts ?? [])].some((receipt) => receipt.slot === steer.slot));
  let steerReceipts = initial?.steer_receipts ?? [];
  let nativeWithdrawals = [];
  let withdrawn = [];
  let passed = new Set();
  let lastTail = [];
  let ownedRanges = initial?.owned_ranges ?? [];

  function metadata(value, previous = {}) {
    const next = { ...previous, ...value };
    if (next.lineage === previous.lineage && next.cut?.mid === previous.cut?.mid && next.cut && !next.cut.first_mid && previous.cut.first_mid) next.cut = { ...next.cut, first_mid: previous.cut.first_mid };
    if (typeof next.lineage !== "string" || !Number.isSafeInteger(next.first_ordinal) || next.first_ordinal < 0) throw invalid();
    if (next.cut != null && [next.cut.mid, next.cut.summary_mid, next.cut.first_mid, next.cut.digest].some((value) => typeof value !== "string")) throw invalid();
    next.checkpoint ??= 0;
    next.render_tags ??= false;
    if (typeof next.render_tags !== "boolean") throw invalid();
    if (!Number.isSafeInteger(next.checkpoint) || next.checkpoint < 0) throw invalid();
    next.view ??= { view_version: 0, edits: [] };
    if (!Object.hasOwn(value, "view") && previous.compiled) {
      next.compiled = previous.compiled;
      next.landed = previous.landed;
    } else {
      const landed = landingEdit;
      next.compiled = compile(next.view.view_version, next.view.edits.filter((edit) => !landed(edit)));
      next.landed = compile(next.view.view_version, next.view.edits.filter(landed));
    }
    return next;
  }

  const hiddenMarker = (message, state) => midOf(message) === state.cut?.mid || midOf(message) === state.cut?.summary_mid;
  const snapshot = (state, map = ordinals, bits = tagRendered) => ({
    seq: state.seq ?? 0,
    lineage: state.lineage, first_ordinal: state.first_ordinal, cut: state.cut ?? null,
    checkpoint: state.checkpoint, view: state.view, ordinals: ordinalRanges(map),
    render_tags: state.render_tags, tag_rendered: [...bits],
    ...(captureSteps ? { capture_steps: true } : {}),
    limits: state.limits ?? {}, native_run_ids: state.native_run_ids ?? false,
    native_unlimited: state.native_unlimited ?? false, owned_ranges: ownedRanges,
    landing_receipts: receipts,
    staged_steers: stagedSteers, steer_receipts: steerReceipts,
    landing_templates: [...templates.values()], staged_landings: desired.map((landing) => landing.id),
  });

  function freeze(message) {
    // OpenCode supplies fresh objects each step, so retain each message's cleaning
    // policy by message id rather than reading it from those objects again.
    const mid = midOf(message);
    // A session answering its structured output as final text keeps every reply raw:
    // that text is the output, so a tag-like string inside it is never cleaned.
    if (!tagRendered.has(mid)) tagRendered.set(mid, current.render_tags && current.raw_replies !== true);
  }

  function tag(messages, checkpoint, cutMid = null, state = current, bits = tagRendered, paint = true, reservations = new Map()) {
    // Every counted part advances numbering. Historical bits select cleaning;
    // the session's current policy separately controls visible number prefixes.
    const parts = [];
    const slots = new Map(), landingSlots = new Map();
    for (const message of messages) {
      const mid = midOf(message), positions = [], fresh = [];
      let landingIndex = 0;
      if (!countedHere(message)) {
        slots.set(mid, message.parts.map(() => -1));
        landingSlots.set(mid, fresh);
        continue;
      }
      for (const [index, part] of message.parts.entries()) {
        positions.push(parts.length);
        parts.push({ mid, role: message.info.role, part, tagRendered: bits.get(mid) ?? state.render_tags });
        const saved = (state.landed.parts.get(mid) ?? []).filter((edit) => edit.part === index && typeof part.state?.output === "string").length;
        const count = reservations.get(mid)?.part === index ? reservations.get(mid).count : 0;
        // A delivered user entry renders inside its carrier tool output. Reserve
        // its number there, before later parts, on both delivery and replay.
        for (let extra = 0; extra < saved + count; extra++) {
          if (extra >= saved) fresh.push(parts.length);
          parts.push({ mid: `${mid}:landing:${landingIndex++}`, role: "user", part: { id: "text", type: "text", text: "landing" }, tagRendered: false });
        }
      }
      slots.set(mid, positions);
      landingSlots.set(mid, fresh);
    }
    cost.tagged.increment(parts.length);
    let anchor = cutMid;
    let emptyAnchor = false;
    if (anchor) {
      const at = messages.findIndex((message) => midOf(message) === anchor);
      if (at >= 0 && messages[at].parts.length === 0) {
        anchor = messages.slice(at + 1).find((message) => message.parts.length > 0)?.info.id ?? null;
        emptyAnchor = anchor === null;
      }
    }
    const numbers = emptyAnchor ? parts.map(() => null) : numberParts(checkpoint, anchor, parts);
    if (!Array.isArray(numbers) || numbers.length !== parts.length) throw invalid();
    const tags = new Map();
    const numbered = new Map();
    let highest = checkpoint;
    for (const n of numbers) {
      if (n !== null && (!Number.isSafeInteger(n) || n <= 0)) throw invalid();
      if (n !== null) highest = Math.max(highest, n);
    }
    const landingNumbers = new Map([...landingSlots].map(([mid, positions]) => [mid, positions.map((index) => numbers[index])]));
    const output = messages.map((message) => {
      const bit = bits.get(midOf(message)) ?? state.render_tags;
      const rendered = [];
      const messageTags = [];
      const partNumbers = [];
      for (const [index, part] of message.parts.entries()) {
        const slot = slots.get(midOf(message))[index];
        const n = slot < 0 ? null : numbers[slot];
        partNumbers.push(n);
        if (n !== null && (!Number.isSafeInteger(n) || n <= 0)) throw invalid();
        if (n !== null) {
          highest = Math.max(highest, n);
          if (state.render_tags) messageTags.push({ part_id: part.id, n });
        }
        const prefix = n === null || !state.render_tags || !paint ? "" : `§${n}§ `;
        const expose = (text) => prefix + exposeModelText(text, bit);
        rendered.push(changeText(part, expose, n !== null && state.render_tags && paint));
      }
      tags.set(midOf(message), messageTags);
      numbered.set(midOf(message), partNumbers);
      return { ...message, parts: rendered };
    });
    return { output, highest, tags, numbered, landingNumbers };
  }

  function renderTagged(messages, view, map, checkpoint, cutMid = null, state = current, bits = tagRendered, landingCount = 0) {
    messages = messages.filter((message) => !view.removedMessages.has(midOf(message)));
    const original = new Map(messages.map((message) => [midOf(message), message]));
    const reservations = new Map();
    if (landingCount) {
      const carrier = render(messages, view, map).findLast((message) => original.has(midOf(message)) && message.info?.role === "assistant" && message.parts.some((part) => part.type === "tool" && part.state?.status === "completed" && typeof part.state.output === "string"));
      if (carrier) {
        const removed = new Set((view.parts.get(midOf(carrier)) ?? []).filter((edit) => edit.op === "remove_part").map((edit) => edit.part));
        const positions = original.get(midOf(carrier)).parts.map((_, index) => index).filter((index) => !removed.has(index));
        const at = carrier.parts.findLastIndex((part) => part.type === "tool" && part.state?.status === "completed" && typeof part.state.output === "string");
        reservations.set(midOf(carrier), { part: positions[at], count: landingCount });
      }
    }
    const tagged = tag(messages, checkpoint, cutMid, state, bits, false, reservations);
    const output = render(tagged.output, view, map).map((message) => {
      if (view.authoredInfo?.has(message.info)) authoredMessages.add(message.info);
      const raw = original.get(midOf(message));
      if (!raw || !state.render_tags || view.authoredInfo?.has(message.info)) return message;
      const removedParts = new Set((view.parts.get(midOf(message)) ?? []).filter((edit) => edit.op === "remove_part").map((edit) => edit.part));
      const positions = raw.parts.map((_, index) => index).filter((index) => !removedParts.has(index));
      const numbers = tagged.numbered.get(midOf(message));
      return { ...message, parts: message.parts.map((part, index) => {
        const n = numbers?.[positions[index]];
        return n == null ? part : changeText(part, (text) => `§${n}§ ${text}`, true);
      }) };
    });
    return { ...tagged, output };
  }

  function build(state, source = raw, map = ordinals, bits = tagRendered) {
    cost.prefixRenders.increment();
    const visible = source.filter((message) => !hiddenMarker(message, state));
    try {
      const tagged = appendLandings(renderTagged(visible, state.compiled, map, state.checkpoint, state.cut?.first_mid || null, state, bits), state, map);
      return { ...state, prefix: tagged.output, chars: tagged.output.reduce((sum, message) => sum + messageChars(message), 0), highest: tagged.highest, tags: tagged.tags };
    } catch (error) {
      if (error.code === "cut_missing") resync({ lineage: state.lineage, cut: state.cut, reason: "cut_missing", messages: source });
      throw error;
    }
  }

  function appendLandings(tagged, state = current, map = ordinals) {
    // Clean model-authored text before adding module-authored reminders. Cleaning
    // the combined string would corrupt literal tag references in the reminder.
    tagged.output = render(tagged.output, state.landed, map);
    return tagged;
  }

  function recoverCursor(state, source = raw, indexes = positions, map = ordinals) {
    const through = indexes.get(state.acked?.mid);
    if (through !== undefined) {
      let ordinal = state.acked.ordinal;
      let owned = ownedRanges.length - 1;
      for (let index = through; index >= 0; index--) {
        while (owned >= 0 && ownedRanges[owned][0] > ordinal) owned--;
        while (owned >= 0 && ordinal >= ownedRanges[owned][0] && ordinal < ownedRanges[owned][1]) { ordinal = ownedRanges[owned--][0] - 1; }
        if (!hiddenMarker(source[index], state) && countedHere(source[index]) && !state.compiled.removedMessages.has(midOf(source[index])) && ordinal >= state.first_ordinal) {
          const mid = midOf(source[index]);
          if (map.has(mid)) ordinal = map.get(mid);
          else map.set(mid, ordinal);
          ordinal--;
        }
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
    let inferredCut = false;
    for (const message of messages) {
      rememberModel(message);
      if (typeof midOf(message) !== "string" || !Array.isArray(message.parts)) throw invalid();
      if (!finished(message)) break;
      positions.set(midOf(message), raw.length);
      raw.push(message);
      if (current.cut && !current.cut.first_mid && !hiddenMarker(message, current) && countedHere(message)) {
        current.cut = { ...current.cut, first_mid: midOf(message) };
        inferredCut = true;
      }
    }
    // A rebuild is window-sized, and discards references and ordinals belonging
    // to a window the host no longer exposes.
    ordinals = new Map([...ordinals].filter(([mid]) => positions.has(mid)));
    entries = new Map();
    unacknowledged = [];
    steps = [];
    if (inferredCut) persist(snapshot(current));
  }

  // Whether OpenCode's copy of a window message with a stored digest now shows the
  // model something different from when it was stored.
  function frozenChange() {
    for (const message of raw) {
      const expected = frozen.get(midOf(message));
      if (expected !== undefined && hash(message, frozenDigest) !== expected) return "frozen_changed";
    }
    return null;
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
      if (hiddenMarker(message, current) || !countedHere(message) || current.compiled.removedMessages.has(mid) || ordinals.has(mid) || entries.has(mid)) continue;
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

  function activateLandings(incoming) {
    const spent = new Set([...receipts, ...steerReceipts].map((receipt) => receipt.slot));
    const ids = new Set(incoming.map((landing) => landing.id));
    passed = new Set([...passed].filter((id) => ids.has(id)));
    staged = incoming.filter((landing) => !spent.has(landing.slot) && !passed.has(landing.id));
  }
  function push(change, { save = true, stage = true } = {}) {
    if (deleted) return;
    // Only an open before the first step brings digests to compare; a later one would
    // be compared against a window the first step already checked.
    if (!started && Object.hasOwn(change, "frozen_digests")) frozen = frozenMap(change.frozen_digests);
    const prior = pending ?? current;
    if (Number.isSafeInteger(change.seq) && change.seq < (prior.seq ?? 0)) return;
    if (typeof change.capture_steps === "boolean") captureSteps = change.capture_steps;
    if (Object.hasOwn(change, "capture_source")) captureSource = change.capture_source;
    if (Array.isArray(change.owned_ranges)) {
      let end = -1;
      for (const range of change.owned_ranges) {
        if (!Array.isArray(range) || range.length !== 2 || !Number.isSafeInteger(range[0]) || !Number.isSafeInteger(range[1]) || range[0] < 0 || range[0] >= range[1] || range[0] < end) throw invalid();
        end = range[1];
      }
      ownedRanges = change.owned_ranges;
    }
    if (Array.isArray(change.pending_landings)) {
      for (const landing of change.pending_landings) {
        if (typeof landing.id !== "string" || typeof landing.slot !== "string" || typeof landing.text !== "string") throw invalid();
        const old = templates.get(landing.id);
        if (old && (old.text !== landing.text || old.slot !== landing.slot)) throw invalid();
        templates.set(landing.id, landing);
      }
      desired = change.pending_landings;
      if (stage) activateLandings(desired);
      const needed = new Set([...desired, ...receipts].map((landing) => landing.id));
      for (const id of templates.keys()) if (!needed.has(id)) templates.delete(id);
    }
    const rode = new Set([...receipts, ...steerReceipts].map((receipt) => receipt.id));
    const spentSlots = new Set([...receipts, ...steerReceipts].map((receipt) => receipt.slot));
    if (Array.isArray(change.pending_steers)) stagedSteers = change.pending_steers.filter((steer) => !rode.has(steer.id) && !spentSlots.has(steer.slot));
    if (Array.isArray(change.withdrawals)) {
      const requests = change.withdrawals.map((value) => typeof value === "string" ? { id: value } : value);
      withdrawn = requests.filter((request) => !rode.has(request.id)).map((request) => request.id);
      nativeWithdrawals = requests.filter((request) => typeof request.mid === "string" && !rode.has(request.id));
      staged = staged.filter((landing) => !withdrawn.includes(landing.id));
      stagedSteers = stagedSteers.filter((steer) => !withdrawn.includes(steer.id));
    }
    if (change.view) {
      const visible = new Set(steerReceipts.map((receipt) => receipt.mid));
      change = { ...change, view: { ...change.view, edits: change.view.edits.filter((edit) => !(edit.op === "remove_message" && visible.has(edit.mid))) } };
    }
    if (Array.isArray(change.confirmed_landings)) {
      receipts = receipts.filter((receipt) => !change.confirmed_landings.includes(receipt.id));
    }
    if (Array.isArray(change.confirmed_steers)) steerReceipts = steerReceipts.filter((receipt) => !change.confirmed_steers.includes(receipt.id));
    if (change.view && receipts.length) {
      const edits = [...change.view.edits];
      for (const receipt of receipts) {
        if (!edits.some((edit) => edit.op === "append" && edit.mid === receipt.mid && edit.part === receipt.part && edit.text === receipt.rendered)) edits.push({ op: "append", mid: receipt.mid, part: receipt.part, field: "output", text: receipt.rendered });
        const file = current.view.edits.find((edit) => edit.op === "insert" && edit.anchor_mid === receipt.mid && edit.messages?.some((message) => message.info?.id === templates.get(receipt.id)?.file_message?.info?.id));
        if (file && !edits.some((edit) => edit.op === "insert" && edit.messages?.some((message) => message.info?.id === file.messages[0].info.id))) edits.push(file);
      }
      const version = JSON.stringify(edits) === JSON.stringify(prior.view.edits) ? prior.view.view_version : Math.max(2 ** 52, prior.view.view_version + 1);
      change = { ...change, view: { view_version: version, edits } };
    }
    const state = metadata(change, prior);
    const changed = state.lineage !== prior.lineage || state.cut?.mid !== prior.cut?.mid || state.cut?.summary_mid !== prior.cut?.summary_mid || state.cut?.first_mid !== prior.cut?.first_mid || state.cut?.digest !== prior.cut?.digest || state.view.view_version !== prior.view.view_version;
    if (changed || state.render_tags !== prior.render_tags) {
      if (started) {
        // If the pushed cut is already in the raw window, build the cut-starting
        // suffix and its message-position index now, not in the next model hook.
        const source = raw.slice(state.cut ? positions.get(state.cut.mid) ?? positions.get(state.cut.first_mid) ?? (positions.has(state.cut.head?.mid) ? positions.get(state.cut.head.mid) + 1 : 0) : 0);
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
    if (Number.isSafeInteger(reply.seq)) {
      current.seq = Math.max(current.seq ?? 0, reply.seq);
      if (pending) pending.seq = Math.max(pending.seq ?? 0, reply.seq);
    }
    const retired = new Set([...(reply.acknowledged_proofs ?? []).map((proof) => proof.id), ...(reply.acknowledged_withdrawals ?? [])]);
    if (retired.size) {
      receipts = receipts.filter((receipt) => !retired.has(receipt.id));
      steerReceipts = steerReceipts.filter((receipt) => !retired.has(receipt.id));
      desired = desired.filter((landing) => !retired.has(landing.id));
      staged = staged.filter((landing) => !retired.has(landing.id));
      stagedSteers = stagedSteers.filter((steer) => !retired.has(steer.id));
      nativeWithdrawals = nativeWithdrawals.filter((withdrawal) => !retired.has(withdrawal.id));
      withdrawn = withdrawn.filter((id) => !retired.has(id));
      for (const id of retired) { templates.delete(id); passed.delete(id); }
      const retireStep = (step) => stampRender(step, { ...step,
        landings: (step.landings ?? []).filter((landing) => !retired.has(landing.id)),
        steers: (step.steers ?? []).filter((id) => !retired.has(id)),
        staged: (step.staged ?? []).filter((id) => !retired.has(id)),
        withdrawn: (step.withdrawn ?? []).filter((id) => !retired.has(id)),
        passed: (step.passed ?? []).filter((id) => !retired.has(id)) });
      steps = steps.map(retireStep);
      if (pending) pending.frame.steps = pending.frame.steps.map(retireStep);
    }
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
    openers = completedOpeners(messages);
    if (pending) swapPending();
    let reason = started ? check(messages) : null;
    const rebuild = !started || !!reason;
    if (rebuild) {
      capture(messages);
      recoverCursor(current);
      removed.clear();
      removalBelowCursor = false;
    }
    if (!started && frozen) {
      reason ??= frozenChange();
      frozen = null;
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
    resynced() { started = false; prepared = null; },
    installCut(messages, state) {
      const first = state.cut.first_mid ? messages.findIndex((message) => midOf(message) === state.cut.first_mid) : messages.findIndex((message) => midOf(message) === state.cut.head?.mid) + 1;
      if (first < 0 || !Array.isArray(state.native_pair) || state.native_pair.length !== 2) throw invalid();
      const tail = messages.slice(first);
      if (!state.cut.first_mid && tail.length) state.cut.first_mid = midOf(tail[0]);
      let index = 0;
      for (const message of state.native_pair) messages[index++] = message;
      for (const message of tail) messages[index++] = message;
      messages.length = index;
      started = false;
      prepared = null;
      persist(snapshot(pending ?? current, pending?.frame.ordinals ?? ordinals, pending?.frame.tagRendered ?? tagRendered));
    },
    push, acknowledge, activateLandings,
    replay,
    snapshot: () => snapshot(pending ?? current, pending?.frame.ordinals ?? ordinals, pending?.frame.tagRendered ?? tagRendered),
    get view() { return current.view; },
    // Queued message batches use the module's new lineage before the next
    // model hook swaps in the corresponding cached render.
    get lineage() { return (pending ?? current).lineage; },
    get renderTags() { return current.render_tags; },
    get captureSteps() { return captureSteps; },
    get prefix() { return current.prefix ?? null; },
    get acked() { return current.acked ?? null; },
    get staged() { return [...staged.map((landing) => landing.id), ...stagedSteers.map((steer) => steer.id)]; },
    get desiredLandings() { return desired; },
    get stagedSteers() { return stagedSteers; },
    get steerReceipts() { return steerReceipts; },
    get nativeWithdrawals() { return nativeWithdrawals; },
    get controlVersion() { return (pending ?? current).view.view_version; },
    get receipts() { return receipts; },
    get landingState() { return { lineage: current.lineage, seq: current.seq ?? 0, landing_receipts: receipts, steer_receipts: steerReceipts,
      landing_edits: (pending ?? current).view.edits.filter(landingEdit),
      landing_templates: [...templates.values()], staged_landings: desired.map((landing) => landing.id), staged_steers: stagedSteers }; },
    get withdrawn() { return withdrawn; },
    get passed() { return [...passed]; },
    refresh(messages) {
      const source = [...raw, ...lastTail];
      const batch = this.step(source);
      let at = 0;
      for (const message of source) messages[at++] = message;
      messages.length = at;
      return batch;
    },
    remove(mid) {
      if (typeof mid !== "string") return;
      const position = positions.get(mid);
      if (position === undefined) removalBelowCursor = true;
      if (position !== undefined && position <= current.end) {
        removed.add(mid);
        removalBelowCursor = true;
      }
      const cut = (pending ?? current).cut;
      // before() remains the safety net for unknown removed IDs. shim.event uses
      // this result to fetch the host window only for a cached MID or marker.
      return position !== undefined || mid === cut?.mid || mid === cut?.summary_mid || mid === current.cut?.mid || mid === current.cut?.summary_mid;
    },
    dispose() { deleted = true; raw = []; entries.clear(); tagRendered.clear(); unacknowledged = []; steps = []; current.prefix = []; pending = null; removed.clear(); },
    async before(messages, hook) {
      prepared = prepare(messages);
      if (prepared.reason && synchronize) {
        resync({ lineage: current.lineage, reason: prepared.reason, messages: raw });
        await synchronize();
        started = false;
        prepared = prepare(messages);
      }
      await hook(latestModel);
    },
    step(messages, beforeSend = null) {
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
      if (beforeSend) {
        const map = ordinals;
        const users = [];
        const candidates = phase.rebuild ? messages : [...phase.suffix, ...messages.slice(phase.split)];
        for (const message of candidates) {
          if (message?.info?.role === "user" && !hiddenMarker(message, current) && !current.compiled.removedMessages.has(midOf(message)) && !message.parts?.some((part) => part.type === "compaction")) users.push(midOf(message));
        }
        beforeSend({ users, input: messages, ordinalOf: (mid) => map.get(mid), hidden: (mid) => current.compiled.removedMessages.has(mid) });
      }
      let added = [];
      if (phase.rebuild) {
        current = build(current);
      }
      if (rememberAll) added = remember(phase.suffix.length ? raw.slice(0, raw.length - phase.suffix.length) : raw, current.tags);
      if (reason) resync({ lineage: current.lineage, cut: current.cut, reason, messages: raw });
      const { suffix, split } = phase;
      const visible = suffix.filter((message) => !hiddenMarker(message, current));
      const tagged = appendLandings(renderTagged(visible, suffixView(), ordinals, current.highest, null, current, tagRendered, staged.length));
      const applied = [];
      // A staged send can use only a fresh result-bearing request. The suffix is
      // the new input, so a result sent before staging cannot receive a late edit.
      const carrier = tagged.output.findLast((message) => message.info?.role === "assistant" && message.parts.some((part) => part.type === "tool" && part.state?.status === "completed" && typeof part.state.output === "string"));
      if (carrier && staged.length) {
        const part = carrier.parts.findLastIndex((part) => part.type === "tool" && part.state?.status === "completed" && typeof part.state.output === "string");
        const edits = [...current.view.edits];
        for (const landing of staged) {
          const number = tagged.landingNumbers.get(carrier.info.id)[applied.length];
          const receipt = { id: landing.id, slot: landing.slot, mid: carrier.info.id, part,
            call_key: carrier.parts[part].id,
            ...(current.render_tags ? { tag: number } : {}), rendered: `\n\n${current.render_tags ? `§${number}§ ` : ""}${landing.text}` };
          receipt.rendered_sha256 = createHash("sha256").update(receipt.rendered).digest("hex");
          carrier.parts[part] = { ...carrier.parts[part], state: { ...carrier.parts[part].state, output: carrier.parts[part].state.output + receipt.rendered } };
          edits.push({ op: "append", mid: receipt.mid, part, field: "output", text: receipt.rendered });
          if (landing.file_message) {
            const message = landing.file_message;
            tagged.output.splice(tagged.output.indexOf(carrier) + 1 + applied.filter((item) => templates.get(item.id)?.file_message).length, 0, message);
            edits.push({ op: "insert", anchor_mid: receipt.mid, position: "after", messages: [message] });
          }
          applied.push(receipt);
          receipts.push(receipt);
        }
        staged = [];
        current.view = { view_version: Math.max(2 ** 52, current.view.view_version + 1), edits };
        const prepared = metadata({ view: current.view }, current);
        current.compiled = prepared.compiled;
        current.landed = prepared.landed;
      } else if (!carrier) {
        for (const landing of staged) if (landing.fallback) passed.add(landing.id);
        staged = staged.filter((landing) => !passed.has(landing.id));
      }
      for (const message of tagged.output) current.prefix.push(message);
      current.chars += tagged.output.reduce((sum, message) => sum + messageChars(message), 0);
      current.highest = tagged.highest;
      for (const entry of remember(suffix, tagged.tags)) added.push(entry);
      sentry(current);
      const unfinished = messages.slice(split);
      lastTail = unfinished;
      for (const message of unfinished) freeze(message);
      const visibleTail = unfinished.filter((message) => !hiddenMarker(message, current));
      const tail = appendLandings(renderTagged(visibleTail, suffixView(), ordinals, current.highest));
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
      const carried = stagedSteers.filter((steer) => !steerReceipts.some((receipt) => receipt.id === steer.id) && positions.has(steer.mid) && positions.get(steer.mid) <= current.end && !current.compiled.removedMessages.has(steer.mid));
      for (const steer of carried) steerReceipts.push({ id: steer.id, slot: steer.slot, mid: steer.mid });
      stagedSteers = stagedSteers.filter((steer) => !carried.some((receipt) => receipt.id === steer.id));
      const confirmation = { included_through_mid: through, landings: receipts, staged: this.staged,
        passed: this.passed,
        steers: steerReceipts.map((steer) => steer.id) };
      // The conformance recorder observes the actual window sent to OpenCode,
      // asynchronously with its existing confirmation, never a second step call.
      if (captureSteps) confirmation.model_input = { id: randomUUID(), lineage:current.lineage, source:captureSource,
        authored:messages.map((message)=>authoredMessages.has(message.info)), messages: structuredClone(messages) };
      steps = [confirmation];
      return { lineage: current.lineage, base: current.acked ? { mid: current.acked.mid, ordinal: current.acked.ordinal } : null,
        messages: added, steps: [confirmation], replay, landing_changed: applied.length > 0 || carried.length > 0,
        estimate: Math.ceil((current.chars + tail.output.reduce((sum, message) => sum + messageChars(message), 0)) / 4) };
    },
  };
}
