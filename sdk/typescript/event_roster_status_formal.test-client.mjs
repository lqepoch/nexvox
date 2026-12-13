// Use the typed client against an owned two-node verification fixture.
// 用类型化客户端访问自有双节点验证环境。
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
const view = await client.listTimedEventMemberStatuses(input.event, [input.viewer, input.target, "unassigned-sdk-guess"], signal);
assert.equal(view.length, 2);
assert.ok(view.some((item) => item.account === input.viewer && item.connection === "connected"));
assert.ok(view.some((item) => item.account === input.target && item.connection === "connected" && item.activity === "recent"));
assert.ok(!view.some((item) => item.account === "unassigned-sdk-guess"));
process.stdout.write("The real TypeScript SDK observed remote chat activity without exposing the unassigned account\n");
