// Run the real offline inbox flow on an explicitly owned TLS test endpoint.
// 在显式自有 TLS 测试端点运行真实离线收件箱流程。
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
const url = new URL(input.origin);
assert.equal(url.protocol, "https:");
assert.equal(url.hostname, "127.0.0.1");
assert.ok(url.port);
const client = new NexVoxRestClient({
  origin: url.origin,
  bearerToken: () => assert.fail("private inbox consulted a world credential"),
  privateBearerToken: () => input.bearer,
});
const deadline = AbortSignal.timeout(3000);
const {conversations} = await client.listPrivateConversations(6, "", deadline);
assert.equal(conversations.length, 1);
assert.equal(conversations[0].conversationId, input.conversation);
assert.equal(conversations[0].unread, true);
const [message] = await client.readPrivateHistory(input.conversation, 1, deadline);
assert.equal(message.messageId, input.message);
assert.equal(message.body, "offline greeting");
await client.acknowledgePrivateMessage(input.conversation, message.messageId, message.ordinal, deadline);
process.stdout.write("The real TypeScript SDK opened an offline conversation and advanced its read marker\n");
