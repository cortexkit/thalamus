// Replacement bodies arrive already rendered by the module. Window ranges name
// ordinals; part edits and anchored inserts still name the host's message ids.

const TEXT_OPS = new Set(["prepend", "append", "replace_text"]);
const MAX_PART = 1_000_000;
// Up to this many ranges, each replaced by at most this many messages, are spliced
// out one by one; anything larger is rebuilt in one pass.
const SPLICE_LIMIT = 32;

function invalid() {
  const error = new Error("invalid_view");
  error.code = "invalid_view";
  return error;
}

function id(value) {
  if (typeof value !== "string" || !value.trim() || value.length > 512) throw invalid();
  return value;
}

function part(value) {
  if (!Number.isSafeInteger(value) || value < 0 || value > MAX_PART) throw invalid();
  return value;
}

// Validates the module's edits and indexes them for repeated application. Throws
// `invalid_view` for anything malformed, so a bad reply is never half applied.
export function compile(version, edits) {
  if (!Number.isSafeInteger(version) || version < 0 || !Array.isArray(edits)) throw invalid();
  const parts = new Map();
  const removedMessages = new Set();
  const ranges = [];
  const inserts = [];
  const authoredInfo = new WeakSet();
  for (const edit of edits) {
    if (!edit || typeof edit !== "object") throw invalid();
    if (edit.op === "remove_message") {
      removedMessages.add(id(edit.mid));
    } else if (edit.op === "insert") {
      if (edit.position !== "before" && edit.position !== "after") throw invalid();
      if (!Array.isArray(edit.messages) || !edit.messages.every((m) => m && typeof m === "object" && m.info && Array.isArray(m.parts))) throw invalid();
      inserts.push({ anchor: id(edit.anchor_mid), position: edit.position, messages: structuredClone(edit.messages) });
      for (const message of inserts.at(-1).messages) if (message.info && typeof message.info === "object") authoredInfo.add(message.info);
    } else if (edit.op === "drop" || edit.op === "replace") {
      const ordinal = edit.from !== undefined || edit.to !== undefined;
      const from = ordinal ? edit.from : id(edit.from_mid);
      const through = ordinal ? edit.to : id(edit.through_mid);
      if (ordinal && (!Number.isSafeInteger(from) || from < 0 || !Number.isSafeInteger(through) || through < from)) throw invalid();
      const range = { from, through, ordinal, messages: null };
      if (edit.op === "replace") {
        if (!Array.isArray(edit.messages) || !edit.messages.every((m) => m && typeof m === "object" && m.info && Array.isArray(m.parts))) throw invalid();
        range.messages = structuredClone(edit.messages);
        for (const message of range.messages) if (message.info && typeof message.info === "object") authoredInfo.add(message.info);
      }
      ranges.push(range);
    } else if (TEXT_OPS.has(edit.op) || edit.op === "remove_part" || edit.op === "replace_part") {
      const target = id(edit.mid);
      const change = { op: edit.op, part: part(edit.part) };
      if (edit.op === "replace_part") {
        if (!edit.value || typeof edit.value !== "object" || Array.isArray(edit.value)) throw invalid();
        change.value = structuredClone(edit.value);
      } else if (edit.op !== "remove_part") {
        if (typeof edit.text !== "string") throw invalid();
        const field = edit.field ?? "text";
        if (field !== "text" && field !== "output") throw invalid();
        change.text = edit.text;
        change.field = field;
      }
      if (!parts.has(target)) parts.set(target, []);
      parts.get(target).push(change);
    } else {
      throw invalid();
    }
  }
  const byAnchor = new Map();
  for (const insert of inserts) {
    if (!byAnchor.has(insert.anchor)) byAnchor.set(insert.anchor, []);
    byAnchor.get(insert.anchor).push(insert);
  }
  return Object.freeze({ version, parts, ranges, inserts, byAnchor, removedMessages, authoredInfo, size: edits.length });
}

function edited(text, change) {
  if (change.op === "prepend") return change.text + text;
  if (change.op === "append") return text + change.text;
  return change.text;
}

// Applies one message's part edits in edit order. Text edits address parts by their
// original index, so removals wait until every text edit has run. Edited parts and
// the parts array are copies: the host's objects are never changed.
function editParts(message, changes, reuse = false) {
  if (!Array.isArray(message.parts)) return message;
  const parts = message.parts.slice();
  let removed = null;
  for (const change of changes) {
    const current = parts[change.part];
    if (!current || typeof current !== "object") continue;
    if (change.op === "remove_part") {
      (removed ??= new Set()).add(change.part);
    } else if (change.op === "replace_part") {
      if (reuse) { parts[change.part] = change.value; continue; }
      parts[change.part] = structuredClone(change.value);
    } else if (change.field === "text" && typeof current.text === "string") {
      parts[change.part] = { ...current, text: edited(current.text, change) };
    } else if (change.field === "output" && current.state?.status === "error") {
      // A failed call reaches the model as the output it produced before an
      // interruption, when its metadata records one, else as its error text
      // (OpenCode's toModelMessages): that string is the result's text.
      const state = current.state;
      const metadata = state.metadata;
      if (metadata?.interrupted === true && typeof metadata.output === "string") {
        parts[change.part] = { ...current, state: { ...state, metadata: { ...metadata, output: edited(metadata.output, change) } } };
      } else if (typeof state.error === "string") {
        parts[change.part] = { ...current, state: { ...state, error: edited(state.error, change) } };
      }
    } else if (change.field === "output" && typeof current.state?.output === "string") {
      parts[change.part] = { ...current, state: { ...current.state, output: edited(current.state.output, change) } };
    }
  }
  if (removed) {
    for (const index of [...removed].sort((a, b) => b - a)) parts.splice(index, 1);
  }
  return { ...message, parts };
}

// Applies a compiled view to `messages` in place. The result depends only on the
// messages' content and the view, so the same input gives byte-identical output on
// every call.
//
// A range whose `through_mid` is absent is skipped. A range whose `from_mid` is
// absent but whose `through_mid` is present starts at the array's first message:
// the host has moved the array's start (a compaction marker) into the range.
// Ranges that overlap an earlier-starting range are skipped.
export function apply(messages, view, ordinals = new Map()) {
  applyRanges(messages, view, ordinals);
  let end = 0;
  for (const message of messages) {
    if (view.removedMessages.has(message?.info?.id)) continue;
    const changes = view.parts.get(message?.info?.id);
    messages[end++] = changes ? editParts(message, changes) : message;
  }
  messages.length = end;
  return messages;
}

function applyRanges(messages, view, ordinals) {
  // Validate anchors before changing anything. An insertion cannot be safely
  // replayed against a host array that no longer contains its finished anchor.
  for (const insert of view.inserts) {
    if (!messages.some((message) => message?.info?.id === insert.anchor)) throw invalid();
  }
  insertMessages(messages, view.inserts);
  if (!view.ranges.length) return messages;
  // Only the ranges' endpoint ids are indexed, not the whole history.
  const positions = new Map();
  for (const range of view.ranges) {
    positions.set(range.from, undefined);
    positions.set(range.through, undefined);
  }
  for (let index = 0; index < messages.length; index++) {
    const mid = messages[index]?.info?.id;
    for (const key of [mid, ordinals.get(mid)]) {
      if (positions.has(key) && positions.get(key) === undefined) positions.set(key, index);
    }
  }
  const spans = [];
  view.ranges.forEach((range, order) => {
    const through = positions.get(range.through);
    if (through === undefined) return;
    const from = positions.get(range.from) ?? 0;
    if (from <= through) spans.push({ from, through, order, messages: range.messages });
  });
  spans.sort((a, b) => a.from - b.from || a.order - b.order);
  const kept = [];
  let next = 0;
  for (const span of spans) {
    if (span.from < next) continue;
    kept.push(span);
    next = span.through + 1;
  }
  // OpenCode serializes this array object itself, so it is changed in place. A few
  // ranges are spliced out from the last one back; many are rebuilt in one pass.
  // Never splice(...all): a long history exceeds the argument limit.
  if (kept.length <= SPLICE_LIMIT && kept.every((span) => (span.messages?.length ?? 0) <= SPLICE_LIMIT)) {
    for (let index = kept.length - 1; index >= 0; index--) {
      const span = kept[index];
      // A fresh copy each time: the host may change the objects it is given, and
      // that must not reach the next step's replacement.
      const replacement = span.messages === null ? [] : structuredClone(span.messages);
      messages.splice(span.from, span.through - span.from + 1, ...replacement);
    }
    return messages;
  }
  const result = [];
  next = 0;
  for (const span of kept) {
    for (let index = next; index < span.from; index++) result.push(messages[index]);
    if (span.messages !== null) for (const message of structuredClone(span.messages)) result.push(message);
    next = span.through + 1;
  }
  for (let index = next; index < messages.length; index++) result.push(messages[index]);
  messages.length = 0;
  for (const message of result) messages.push(message);
  return messages;
}

// Only window rebuilds call this; normal steps reuse the resulting objects and
// append newly tagged messages without applying the view again.
export function render(messages, view, ordinals) {
  const source = [];
  for (const message of messages) {
    const inserts = view.byAnchor.get(message.info.id) ?? [];
    for (const insert of inserts) if (insert.position === "before") for (const value of insert.messages) source.push(value);
    source.push(message);
    for (const insert of inserts) if (insert.position === "after") for (const value of insert.messages) source.push(value);
  }
  const positions = [];
  source.forEach((message, index) => {
    const ordinal = ordinals.get(message.info.id);
    if (ordinal !== undefined) positions.push({ ordinal, index });
  });
  const boundary = (ordinal) => {
    let low = 0, high = positions.length;
    while (low < high) {
      const mid = (low + high) >>> 1;
      if (positions[mid].ordinal < ordinal) low = mid + 1;
      else high = mid;
    }
    return positions[low]?.index ?? (positions.at(-1)?.index + 1 || 0);
  };
  const spans = view.ranges.filter((range) => range.ordinal).map((range, order) => ({
    from: boundary(range.from), to: boundary(range.through), messages: range.messages, order,
  })).sort((a, b) => a.from - b.from || a.order - b.order);
  const result = [];
  let next = 0;
  for (const span of spans) {
    if (span.from < next) continue;
    for (; next < span.from; next++) result.push(source[next]);
    if (span.messages) for (const message of span.messages) result.push(message);
    next = span.to;
  }
  for (; next < source.length; next++) result.push(source[next]);
  // Apply crash edits after splicing so they cover retained messages, inserted
  // landings and replacement bodies alike. Range boundaries still use raw ids.
  return result.filter((message) => !view.removedMessages.has(message.info.id)).map((message) => {
    const changes = view.parts.get(message.info.id);
    return changes ? editParts(message, changes, true) : message;
  });
}

function insertMessages(messages, inserts) {
  if (!inserts.length) return;
  const byAnchor = new Map();
  for (const insert of inserts) {
    if (!byAnchor.has(insert.anchor)) byAnchor.set(insert.anchor, []);
    byAnchor.get(insert.anchor).push(insert);
  }
  const result = [];
  for (const message of messages) {
    const changes = byAnchor.get(message?.info?.id) ?? [];
    for (const insert of changes.filter((change) => change.position === "before")) {
      const replacement = structuredClone(insert.messages);
      for (const value of replacement) result.push(value);
    }
    result.push(message);
    for (const insert of changes.filter((change) => change.position === "after")) {
      const replacement = structuredClone(insert.messages);
      for (const value of replacement) result.push(value);
    }
  }
  messages.length = 0;
  for (const value of result) messages.push(value);
}
