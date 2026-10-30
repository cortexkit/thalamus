// Test-only extension: Pi, not the recorder, persists every entry and boundary draft.
const IMAGE = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC";

export default function headFixtures(pi) {
  let compact = false;
  pi.registerTool({
    name: "head_fixture_image",
    label: "Fixture image",
    description: "Return a deterministic image and non-content details for fixture recording.",
    parameters: { type: "object", properties: {}, additionalProperties: false },
    async execute() {
      return {
        content: [{ type: "text", text: "Fixture tool result." }, { type: "image", data: IMAGE, mimeType: "image/png" }],
        details: { source: "fixture", content: [{ type: "text", text: "Details are not content parts." }], nested: { value: 17 } },
      };
    },
  });
  pi.on("message_end", (event) => {
    // Normal prompt input is normalized to an array; the supported save hook also
    // permits a string user message, which exercises the contract's one-part case.
    if (event.message.role === "user" && event.message.content?.[0]?.text === "STRING_USER") {
      return { message: { ...event.message, content: "STRING_USER" } };
    }
  });
  pi.registerCommand("fixture-cut", {
    description: "Arm one turn-end compaction draft",
    handler: async () => { compact = true; },
  });
  pi.registerCommand("fixture-branch", {
    description: "Navigate to the first assistant to leave an abandoned branch",
    handler: async (_args, ctx) => {
      const target = ctx.sessionManager.getEntries().find((entry) => entry.type === "message" && entry.message.role === "assistant");
      await ctx.navigateTree(target.id, { summarize: false });
    },
  });
  pi.registerCommand("fixture-custom", {
    description: "Append a custom message without starting a model turn",
    handler: async () => {
      pi.sendMessage({ customType: "head-fixture", content: "Fixture custom message.", display: true, details: { fixture: true } });
    },
  });
  pi.registerCommand("fixture-label", {
    description: "Append a label entry to demonstrate a non-message leaf",
    handler: async (_args, ctx) => {
      pi.setLabel(ctx.sessionManager.getLeafId(), "Fixture label");
    },
  });
  pi.on("turn_end", (event) => {
    if (!compact) return;
    compact = false;
    return { entries: [
      { type: "context_edit", targetId: event.messageEntryId,
        replacement: { content: [{ type: "text", text: "Fixture edited assistant text." }] } },
      { type: "compaction", summary: "Fixture compaction summary.", firstKeptEntryId: event.messageEntryId,
        details: { cortexkit: { cut_id: "fixture-cut", lineage: "fixture-lineage", tag_checkpoint: "fixture-checkpoint", session: "fixture-session" } } },
    ] };
  });
}
