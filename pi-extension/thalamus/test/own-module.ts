// The module as the extension in a person's own Pi sees it (../own/wire.ts), for the tests of
// that extension.
import assert from "node:assert/strict";
import type { SessionEntry } from "../host.ts";
import type { OwnCall, OwnRenderedBody, OwnStep, OwnStepBody } from "../own/wire.ts";
import type { PlanItem } from "../wire.ts";
import { fake } from "./fakes.ts";

// The module: a view that cuts the chat after `cut`, with a summary in place of what it cut.
export class Module {
  asked: OwnStepBody[] = [];
  opened = 0;
  // A compaction entry that the module waits for.
  marker: string | undefined;
  reports: OwnRenderedBody[] = [];
  history: "app" | "view" = "view";
  head: Extract<OwnStep, { history: "app" }>["head"];
  cut: string | undefined;
  version = 1;
  away = false;
  private app: { entries(): SessionEntry[] };
  constructor(app: { entries(): SessionEntry[] }) { this.app = app; }
  open = async () => {
    if (this.away) throw new Error("the service is away");
    this.opened++;
    return { guidance: "Use the tools." };
  };

  private plan() {
    let tag = 0;
    let through: string | null = null;
    const items: PlanItem[] = [];
    // Pi stores its system text as a message, too, and the module leaves it out.
    const entries = this.app.entries().filter((entry) => entry.type === "message").filter(({ message }) => message.role !== "system");
    const cut = entries.findIndex((entry) => entry.id === this.cut);
    if (cut >= 0) items.push(fake<PlanItem>({ item: "insert", id: "summary", role: "user", texts: [`Summary ${this.version}`] }));
    entries.forEach((entry, index) => {
      through = entry.id;
      const message = entry.message as { role: string; content: { type: string; id?: string }[] };
      if (message.role === "toolResult") return;
      const parts = message.content.map((block, at) => ({ id: block.type === "toolCall" ? block.id! : String(at), tag: ++tag, prefix: true }));
      if (index > cut) items.push(fake<PlanItem>({ item: "entry", mid: entry.id, parts }));
    });
    return { items, through, last_tag: tag };
  }
  call: OwnCall = (async (path: string, body: unknown) => {
    if (this.away) throw new Error("the service is away");
    if (path === "/own/step/rendered") {
      this.reports.push(body as OwnRenderedBody);
      return this.marker === undefined ? {} : { marker: this.marker };
    }
    if (path === "/own/marker") return { id: this.marker ?? "m1", summary: `Summary ${this.version}`, checkpoint: { through: this.cut } };
    assert.equal(path, "/own/step");
    this.asked.push(body as OwnStepBody);
    if (this.history === "app") return { history: "app", guidance: "Use the tools.", ...(this.head ? { head: this.head } : {}) } satisfies OwnStep;
    const answer = { history: "view", guidance: "Numbers name parts.", generation: 1, asks: { act: true }, view_version: this.version, render_epoch: 1 };
    const { held } = body as OwnStepBody;
    const plan = this.plan();
    if (held?.view !== this.version) return { ...answer, plan };
    const entries = this.app.entries().map(({ id }) => id);
    const tail = plan.items.filter((item) => item.item === "entry" && entries.indexOf(item.mid) > entries.indexOf(held.through));
    return { ...answer, held: { same: true, tail } };
  }) as OwnCall;
}
