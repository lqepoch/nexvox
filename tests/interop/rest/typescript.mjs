import assert from "node:assert/strict";
import {readFile} from "node:fs/promises";
import {pathToFileURL} from "node:url";

const {ApiError, NexVoxRestClient} = await import(pathToFileURL(process.argv[2]).href);
const [origin, allowed, denied] = (await readFile(process.argv[3], "utf8")).trimEnd().split("\n");
const route = {tenantId: "tenant-a", worldId: "world-a", channelId: "chat"};
const body = "interop 原文 😀";
const key = "shared-replay-key";
const deadline = AbortSignal.timeout(5000);
const support = (token) => new NexVoxRestClient({origin, bearerToken: () => token});
const client = support(allowed);
const first = await client.sendMessage(route, body, key, deadline);
const replay = await client.sendMessage(route, body, key, deadline);
assert.deepEqual(first, replay);
assert.deepEqual(first.milestones, ["DELIVERY_MILESTONE_ACCEPTED"]);
const publicError = (code, reason) => (error) =>
  error instanceof ApiError && error.status === code && error.reason === reason && error.retry === "no_retry";
await assert.rejects(client.sendMessage(route, body + " mutated", key, deadline), publicError(409, "conflict"));
await assert.rejects(support(denied).sendMessage(route, body, key, deadline), publicError(403, "permission_denied"));
await assert.rejects(client.sendMessage({...route, tenantId: "absent-tenant"}, body, key, deadline), publicError(404, "not_found"));
console.log(first.messageId);
