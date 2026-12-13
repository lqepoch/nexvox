// Exercise the compiled SDK against the signed, loopback-only World reply fixture.
// 通过已签名且仅限回环的世界回复环境测试编译后的 SDK。
import assert from "node:assert/strict";
import {NexVoxRestClient} from "./client.mjs";

const chunks = [];
let size = 0;
for await (const chunk of process.stdin) {
  size += chunk.length;
  assert.ok(size <= 4096);
  chunks.push(chunk);
}
const input = JSON.parse(Buffer.concat(chunks).toString("utf8"));
const origin = new URL(input.origin);
assert.equal(origin.protocol, "https:");
assert.equal(origin.hostname, "127.0.0.1");
assert.ok(origin.port);
const sender = new NexVoxRestClient({origin: origin.origin, bearerToken: () => input.sender});
const peer = new NexVoxRestClient({origin: origin.origin, bearerToken: () => input.bearer});
const route = {tenantId: input.tenant, worldId: input.world, channelId: input.channel};
const signal = AbortSignal.timeout(2800);
const receipt = await sender.sendWorldReply(route, "an exact reply", input.original, "exact-reply", signal);
assert.equal(receipt.messageId, input.reply);
const original = await peer.getWorldReplyContext(input.reply, signal);
assert.equal(original.messageId, input.original);
assert.equal(original.body, "native command exact body");
process.stdout.write("The real TypeScript SDK replayed the exact reply and opened its authorized original\n");
