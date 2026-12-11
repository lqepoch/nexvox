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
const publicError = (code, reason, retry = "no_retry") => (error) =>
  error instanceof ApiError && error.status === code && error.reason === reason && error.retry === retry &&
  !String(error.message).includes("synthetic private history authority diagnostic");
await assert.rejects(client.sendMessage(route, body + " mutated", key, deadline), publicError(409, "conflict"));
await assert.rejects(support(denied).sendMessage(route, body, key, deadline), publicError(403, "permission_denied"));
await assert.rejects(client.sendMessage({...route, tenantId: "absent-tenant"}, body, key, deadline), publicError(404, "not_found"));
const page = await client.listMessages(route, {pageSize: 1, signal: deadline});
assert.deepEqual(page.messages, [{messageId: "history-newer", body: "newer 😀", acceptedAt: "2026-12-11T12:00:01.000000007Z"}]);
assert.ok(page.nextPageToken);
const last = await client.listMessages(route, {pageSize: 1, pageToken: page.nextPageToken, signal: deadline});
assert.deepEqual(last, {messages: [{messageId: "history-older", body: "older 原文", acceptedAt: "2026-12-11T12:00:00.000000007Z"}], nextPageToken: ""});
await assert.rejects(support(denied).listMessages(route, {pageSize: 1, pageToken: page.nextPageToken, signal: deadline}), publicError(403, "permission_denied"));
await assert.rejects(client.listMessages({...route, channelId: "history-unavailable-ts"}, {pageSize: 1, signal: deadline}),
  publicError(503, "unavailable", "retry_with_backoff"));
console.log(first.messageId);
