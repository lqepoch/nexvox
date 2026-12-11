import {ApiError, NexVoxRestClient} from "/client.mjs";

const result = document.getElementById("result");
const route = {tenantId: "browser-tenant", worldId: "browser-world", channelId: "browser-chat"};
const body = "Chromium REST 原文 😀";
const key = "browser-replay";

function ensure(ok) {
  if (!ok) throw new Error("fixture assertion failed");
}

async function run() {
  const client = new NexVoxRestClient({origin: location.origin, bearerToken: () => "browser-fixture"});
  const deadline = AbortSignal.timeout(8000);
  const first = await client.sendMessage(route, body, key, deadline);
  const replay = await client.sendMessage(route, body, key, deadline);
  ensure(typeof first.messageId === "string" && first.messageId.length > 0 && replay.messageId === first.messageId);
  ensure([first, replay].every((v) => v.milestones.length === 1 && v.milestones[0] === "DELIVERY_MILESTONE_ACCEPTED"));
  let conflict = false;
  try {
    await client.sendMessage(route, body + " changed", key, deadline);
  } catch (e) {
    conflict = e instanceof ApiError && e.status === 409 && e.reason === "conflict" && e.retry === "no_retry";
  }
  ensure(conflict);
  const abort = new AbortController();
  abort.abort();
  let aborted = false;
  try {
    await client.sendMessage(route, body, key, abort.signal);
  } catch (e) {
    aborted = e === abort.signal.reason;
  }
  ensure(aborted);
  const count = await fetch("/fixture-count", {cache: "no-store", redirect: "error", signal: deadline});
  ensure(count.ok && (await count.json()).observed === 3);
}

run().then(() => { result.textContent = "passed"; }, () => { result.textContent = "failed"; });
