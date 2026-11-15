// Fork answers (llm-runner `fork_answer`): a side question asked against a head's newest
// model request, answered in an empty child session of the head, so the head's history,
// events and usage never change.
//
// The fork's request must start with the head's request byte for byte. Only then does the
// provider read the head's request from its prompt cache instead of paying for it again.
// The plugin keeps every session's last request as it went out (stitch.ts), so a fork's
// base is those kept messages themselves, with nothing rebuilt and nothing to compare
// (`forkBase` in index.ts). A head whose kept request is gone, or that ran on after the
// fork was prepared, has no base: the fork is refused (`fork_base_unavailable`) rather
// than answered from another request.
import type { Message } from "./render.ts";

// The module's refusal when a fork has no base.
export const FORK_BASE_UNAVAILABLE = "fork_base_unavailable";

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
