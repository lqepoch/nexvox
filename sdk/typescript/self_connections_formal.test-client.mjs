// Drive the real formal runtime using the same typed SDK API as a client integration.
// 通过与客户端集成相同的类型化 SDK 接口驱动真实正式运行时。
import assert from "node:assert/strict";
import {isIP} from "node:net";
import {NexVoxRestClient} from "./client.mjs";

const chunks = [];
let size = 0;
for await (const chunk of process.stdin) {
  size += chunk.length;
  assert.ok(size <= 4096);
  chunks.push(chunk);
}
const cfg = JSON.parse(Buffer.concat(chunks).toString("utf8"));
const url = new URL(cfg.origin);
assert.equal(url.protocol, "https:");
assert.equal(isIP(url.hostname), 4);
assert.equal(url.hostname, "127.0.0.1");
assert.ok(url.port);
const client = new NexVoxRestClient({origin: url.origin, bearerToken: () => cfg.bearer});
const deadline = AbortSignal.timeout(2500);
const inventory = await client.listSelfConnections({signal: deadline});
assert.equal(inventory.partial, false);
assert.equal(inventory.connections.length, 2);
assert.ok(inventory.connections.some((x) => x.reference === cfg.target));
assert.ok(inventory.connections.some((x) => x.reference === cfg.survivor));
await client.disconnectSelfConnection(cfg.target, deadline);
process.stdout.write("The real TypeScript SDK listed the owned sockets and requested targeted closure\n");
