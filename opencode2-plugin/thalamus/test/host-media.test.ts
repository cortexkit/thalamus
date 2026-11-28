// Rebuilding a restored row's image needs OpenCode's own `Media.Asset`. After a server
// restart no request has carried an image yet, so it comes from OpenCode's message
// schema. OpenCode 2.3 gives each role its own message class, and only the user and
// assistant classes can hold media.
import assert from "node:assert/strict";
import { beforeEach, test } from "node:test";
import { hostMediaAsset, rememberHostMedia, resetHostMediaForTests, untilHostMediaLearned } from "../host-media.ts";
import type { RequestMessage } from "../host.ts";

class Asset {
  readonly encoded: { source: unknown };
  constructor(encoded: { source: unknown }) {
    this.encoded = encoded;
  }
  get source() {
    return this.encoded.source;
  }
}

const literal = (value: string) => ({ ast: { literal: value } });
const textMember = { fields: { type: literal("text") } };
const mediaMember = {
  fields: {
    type: literal("media"),
    media: {
      ast: {
        encoding: [{ transformation: { decode: { _tag: "Transform", transform: (encoded: { source: unknown }) => new Asset(encoded) } } }],
      },
    },
  },
};

// The shapes OpenCode 2.3.2 builds (`LLM.SystemMessage`, `LLM.ToolMessage`, `LLM.UserMessage`):
// a system message's content is text or effort, a tool message's is a single schema
// with no union, and a user message's union has the media member.
class SystemMessage {
  static fields = { content: { value: { members: [textMember, { fields: { type: literal("effort") } }] } } };
  content = [{ type: "effort", effort: "low" }];
}
class ToolMessage {
  static fields = { content: { value: {} } };
  content = [];
}
class UserMessage {
  static fields = { content: { value: { members: [textMember, mediaMember] } } };
  content = [{ type: "text", text: "hi" }];
}

beforeEach(() => resetHostMediaForTests());

test("an image is rebuilt through the user message's schema when other roles' messages came first", () => {
  rememberHostMedia([new SystemMessage(), new ToolMessage(), new UserMessage()] as unknown as RequestMessage[]);
  const asset = hostMediaAsset("aGk=", "image/png");
  assert.ok(asset instanceof Asset, `expected an asset, got ${String(asset)}`);
  assert.deepEqual((asset as unknown as Asset).source, { type: "base64", data: "aGk=", mediaType: "image/png" });
});

test("no message class with a media member names why", () => {
  rememberHostMedia([new SystemMessage(), new ToolMessage()] as unknown as RequestMessage[]);
  const reason = hostMediaAsset("aGk=", "image/png");
  assert.equal(typeof reason, "string");
  assert.match(reason as string, /no host message class seen has a media member/);
});

// OpenCode hands the hook `{ ...message, metadata }` for a stored message with metadata:
// a plain object, but its parts are still OpenCode's own.
test("an image in a copied, classless message still teaches the asset class", () => {
  const photo = new Asset({ source: { type: "base64", data: "aGk=", mediaType: "image/png" } });
  const copied = { ...new UserMessage(), content: [{ type: "media", media: photo }], metadata: { delivery: "d1" } };
  rememberHostMedia([copied] as unknown as RequestMessage[]);
  const asset = hostMediaAsset("Ynll", "image/jpeg");
  assert.ok(asset instanceof Asset, `expected an asset, got ${String(asset)}`);
});

test("what one plugin version learned is known to another version in the same process", async () => {
  rememberHostMedia([new UserMessage()] as unknown as RequestMessage[]);
  const other = (await import(`../host-media.ts?version=${Date.now()}`)) as typeof import("../host-media.ts");
  const asset = other.hostMediaAsset("aGk=", "image/png");
  assert.ok(asset instanceof Asset, `expected an asset, got ${String(asset)}`);
});

test("a wait ends as soon as another request teaches a class", async () => {
  const waited = untilHostMediaLearned(5_000);
  setTimeout(() => rememberHostMedia([new UserMessage()] as unknown as RequestMessage[]), 50);
  assert.equal(await waited, true);
  assert.ok(hostMediaAsset("aGk=", "image/png") instanceof Asset);
});

test("a wait with nothing new to learn ends at its limit", async () => {
  rememberHostMedia([new UserMessage()] as unknown as RequestMessage[]);
  const started = Date.now();
  // A request whose classes are already known teaches nothing new.
  setTimeout(() => rememberHostMedia([new UserMessage()] as unknown as RequestMessage[]), 50);
  assert.equal(await untilHostMediaLearned(400), false);
  assert.ok(Date.now() - started >= 350);
});
