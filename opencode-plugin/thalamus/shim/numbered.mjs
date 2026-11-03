// Which parts of OpenCode 1 messages take a tag number, for messages the module hasn't
// seen yet. The rules are the compaction contract's (`cortexkit-role-compaction`, whose
// CONTRACT.md names them by id, such as T1). The module numbers everything it
// stores and sends that with each view's render plan; a step's newer messages are
// numbered here, continuing from the plan, so the step renders without a module call.
//
// This mirrors the module's mapping of OpenCode messages to contract entries
// (`neutral/opencode1.rs`), restricted to what numbering needs. Both are tested against
// test/vectors/neutral-numbering-opencode1.json; change them together. A part takes a
// number when the model sees it as text or as a tool call it ran (contract T1):
//
// - user: text that isn't `ignored` or stored empty, and the text OpenCode sends for a
//   `compaction` or `subtask` part. Files never take a number.
// - assistant: text not stored empty, and tool calls the model provider didn't run
//   itself; reasoning never. A step that ended in an error isn't sent and holds no
//   parts, unless the error is an abort and the step wrote more than reasoning.
// - a compaction pair whose summary completed is the host's marker and holds nothing.

const truthy = (value) => Boolean(value);
const parts = (message) => (Array.isArray(message?.parts) ? message.parts : []);

const completedSummary = (info) =>
  info?.role === "assistant" && info.summary === true && truthy(info.finish) && !truthy(info.error);

const userNumbered = (part) => {
  if (part?.type === "text") return part.ignored !== true && typeof part.text === "string" && part.text.length > 0;
  return part?.type === "compaction" || part?.type === "subtask";
};

const assistantNumbered = (part) => {
  if (part?.type === "text") return typeof part.text === "string" && part.text.length > 0;
  return part?.type === "tool" && !truthy(part.metadata?.providerExecuted);
};

function assistantSent(message) {
  const error = message.info?.error;
  if (!truthy(error)) return true;
  const aborted = error?.name === "MessageAbortedError";
  return aborted && parts(message).some((part) => part?.type !== "step-start" && part?.type !== "reasoning");
}

// The ids of the user messages that open a compaction pair whose summary completed: with
// their summaries, these are the host's marker and not transcript entries (W4.2).
export function completedOpeners(messages) {
  return new Set(
    messages.filter((message) => completedSummary(message?.info)).map((message) => message.info.parentID),
  );
}

// Whether a message is a transcript entry (W4.2): every message but the two rows of a
// compaction pair whose summary completed. A dead step and an unfinished pair are
// entries, with no numbered parts.
export function isEntry(message, openers) {
  const info = message?.info ?? {};
  if (completedSummary(info)) return false;
  return !(openers.has(info.id) && parts(message).some((part) => part?.type === "compaction"));
}

// For each message, in order, the ids of its parts that take a number, in host order.
// A message that isn't an entry, or holds no numbered part, gets an empty list.
export function numberedPartIds(messages) {
  const completed = completedOpeners(messages);
  return messages.map((message) => {
    const info = message?.info ?? {};
    if (!isEntry(message, completed)) return [];
    if (info.role === "user") return parts(message).filter(userNumbered).map((part) => part.id);
    if (info.role !== "assistant" || !assistantSent(message)) return [];
    return parts(message).filter(assistantNumbered).map((part) => part.id);
  });
}

// Number `messages` continuing after `last`, the highest number already given (the
// render plan's `last_tag`). Returns a map from
// message id to a map from part id to its number.
export function numberAfter(last, messages) {
  let next = last;
  const numbers = new Map();
  numberedPartIds(messages).forEach((ids, index) => {
    if (!ids.length) return;
    const mid = messages[index].info.id;
    numbers.set(mid, new Map(ids.map((id) => [id, ++next])));
  });
  return numbers;
}
