// Exercise the typed player client against the signed owned TLS runtime.
// 用签名自有 TLS 运行时验证类型化玩家客户端。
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
const client = new NexVoxRestClient({origin: url.origin, bearerToken: () => input.bearer});
const signal = AbortSignal.timeout(3000);
const snapshot = await client.listTimedEvents(signal);
assert.equal(snapshot.partial, false);
assert.deepEqual(snapshot.events.map((item) => item.eventId), [input.event]);
const event = await client.getTimedEvent(input.event, signal);
assert.equal(event.topic, input.topic);
assert.ok(await client.sendTimedEventMessage(event.eventId, "night market has opened", signal));
process.stdout.write("The real TypeScript SDK discovered and sent to the authorized timed event\n");
