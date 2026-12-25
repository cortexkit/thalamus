// Navigate a real Pi session tree before writing a continuation. Pi writes the journal.
export default function importProbeBranch(pi) {
  pi.registerCommand("import-probe-branch", {
    description: "Continue from the first assistant message",
    handler: async (_args, ctx) => {
      const target = ctx.sessionManager.getEntries().find(entry =>
        entry.type === "message" && entry.message.role === "assistant");
      if (ctx.navigateTree) {
        await ctx.navigateTree(target.id, { summarize: false });
      } else {
        await ctx.sessionManager.branch(target.id);
      }
    },
  });
}
