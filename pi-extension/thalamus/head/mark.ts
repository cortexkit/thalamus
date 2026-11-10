// Pi runs RPC `prompt` and `steer` text that starts with `/` as one of its commands, a
// skill or a prompt template, so the module gives Pi such a message with one MARK in
// front (and one more in front of a message that already starts with the mark), and Pi
// stores it that way. Each model request takes that one mark off a user message's first
// text again, so the model sees the text as it was sent. The module's reads of Pi's
// journal do the same (`pi_head::unmark_entry`).

import type { AgentMessage } from "../host.ts";

// U+E000, the first of Unicode's private-use characters: no command and no ordinary
// text starts with it.
export const MARK = "\uE000";

// `messages` with the mark taken off each user message's first text, or the same array
// when no message carries one.
export function unmarked(messages: AgentMessage[]): AgentMessage[] {
  let out: AgentMessage[] | undefined;
  messages.forEach((message, index) => {
    const changed = unmarkedMessage(message);
    if (changed === message) return;
    out ??= [...messages];
    out[index] = changed;
  });
  return out ?? messages;
}

function unmarkedMessage(message: AgentMessage): AgentMessage {
  const user = message as AgentMessage & { role?: unknown; content?: unknown };
  if (user.role !== "user") return message;
  const content = user.content;
  if (typeof content === "string") {
    return content.startsWith(MARK) ? { ...user, content: content.slice(MARK.length) } as AgentMessage : message;
  }
  if (!Array.isArray(content)) return message;
  const first = content.findIndex((part) => (part as { type?: unknown })?.type === "text");
  const part = content[first] as { type: "text"; text?: unknown } | undefined;
  if (!part || typeof part.text !== "string" || !part.text.startsWith(MARK)) return message;
  const parts = [...content];
  parts[first] = { ...part, text: part.text.slice(MARK.length) };
  return { ...user, content: parts } as AgentMessage;
}
