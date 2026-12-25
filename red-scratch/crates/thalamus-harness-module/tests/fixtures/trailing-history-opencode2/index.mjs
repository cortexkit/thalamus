// A stand-in for the Anthropic auth plugin's refusal of a request it can't send, loaded
// into the real OpenCode 2 server by the module's tests. The auth plugin refuses a model
// request whose history it can't send as it stands by throwing from its request hook;
// OpenCode then fails the whole turn, writes no reply for the refused step, and records
// the error only on the session's `idle` row.
//
// This stand-in refuses the same way, with the auth plugin's own message, a request whose
// newest prompt carries `REFUSE_AFTER_TOOL` once a tool result follows that prompt: the
// turn's first model step runs, and the step after its tool call fails. A later turn's
// requests carry that prompt too, but behind a newer one, so they go through.
//
// The probe provider speaks the OpenAI chat format, so a tool result is a `tool` message.
const MESSAGE =
  "Cannot send this request: the history ends on an assistant turn. " +
  "Send a new message to continue; assistant content will not be discarded " +
  "to replay the previous question.";

export default {
  id: "trailing-history-stand-in",
  async setup(ctx) {
    await ctx.session.hook("http.request", async (draft) => {
      if (draft.kind !== "primary") return;
      const body = await draft.request.clone().json();
      const messages = Array.isArray(body.messages) ? body.messages : [];
      const prompt = messages.findLastIndex((message) => message.role === "user");
      const asked = prompt >= 0 && JSON.stringify(messages[prompt].content).includes("REFUSE_AFTER_TOOL");
      if (asked && messages.slice(prompt + 1).some((message) => message.role === "tool")) {
        const error = new Error(MESSAGE);
        error.name = "TrailingAssistantHistoryError";
        throw error;
      }
    }, { providerID: "probe" });
  },
};
