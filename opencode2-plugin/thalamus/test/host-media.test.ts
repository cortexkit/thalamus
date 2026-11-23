// Rebuilding a restored row's image needs OpenCode's own `Media.Asset`. After a server
// restart no request has carried an image yet, so it comes from OpenCode's message
// schema. OpenCode 2.3 gives each role its own message class, and only the user and
// assistant classes can hold media.
import assert from "node:assert/strict";
import { beforeEach, test } from "node:test";
import { hostMediaAsset, rememberHostMedia, resetHostMediaForTests } from "../host-media.ts";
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
