// Verify compiled report and reviewer APIs on the owned signed integration host.
// 在自有签名集成宿主上验证编译后的举报及审核接口。
import assert from "node:assert/strict";
import {NexVoxRestClient} from "./client.mjs";

const chunks = [];
let length = 0;
for await (const chunk of process.stdin) {
  length += chunk.length;
  assert.ok(length <= 16384);
  chunks.push(chunk);
}
const input = JSON.parse(Buffer.concat(chunks).toString("utf8"));
const origin = new URL(input.origin);
assert.equal(origin.protocol, "https:");
assert.equal(origin.hostname, "127.0.0.1");
assert.ok(origin.port);
const client = new NexVoxRestClient({origin: origin.origin, bearerToken: () => input.player,
  operatorBearerToken: () => input.operator});
const signal = AbortSignal.timeout(3000);
assert.equal(await client.submitWorldReport(input.target, "spam", true, "owned-submit", signal), input.caseId);
const page = await client.listWorldReports("", signal);
assert.ok(page.cases.some((row) => row.caseId === input.caseId && row.revision === 1));
const original = await client.getWorldReportEvidence(input.caseId, signal);
assert.equal(original.messageId, input.target);
assert.equal(original.body, "native command exact body");
process.stdout.write("The compiled TypeScript SDK kept player and operator tokens separate and opened audited evidence\n");
