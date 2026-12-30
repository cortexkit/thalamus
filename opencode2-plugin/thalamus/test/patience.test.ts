// How long a person's request waits for the module (own/patience.ts), on a clock of the test.
import assert from "node:assert/strict";
import { test } from "node:test";
import { createPatience } from "../own/patience.ts";

const WAITS = { step: 10_000, first: 20_000, silent: 1_000, marker: 20_000 };

// Asks once. The module takes `takes` milliseconds and then answers or fails.
function clocked() {
  let at = 0;
  const patience = createPatience(WAITS, () => at);
  return async (takes: (allowed: number) => number, answers = false) => {
    let allowed = 0;
    await patience.ask("step", async (ms) => {
      allowed = ms;
      at += takes(ms);
      if (!answers) throw new Error("no answer");
      return true;
    }).catch(() => {});
    return allowed;
  };
}

test("after a request that ran out of time the next ones wait briefly, also when its timer fired early", async () => {
  const ask = clocked();
  assert.equal(await ask((ms) => ms - 0.4), WAITS.step);
  assert.equal(await ask((ms) => ms - 0.4), WAITS.silent);
  assert.equal(await ask((ms) => ms - 0.4), WAITS.silent);
  assert.equal(await ask(() => 5, true), WAITS.silent);
  assert.equal(await ask(() => 5, true), WAITS.step);
});

test("a service that refuses at once doesn't shorten the next wait", async () => {
  const ask = clocked();
  assert.equal(await ask(() => 1), WAITS.step);
  assert.equal(await ask(() => 1), WAITS.step);
});
