// Drive the real local Chromium console with synthetic test-only credentials over private CDP pipes.
// 使用私有 CDP 管道及合成测试凭据操作真实本地 Chromium 控制台。
import assert from "node:assert/strict";
import {spawn} from "node:child_process";
import {mkdtemp, rm} from "node:fs/promises";
import {tmpdir} from "node:os";
import {isAbsolute, join} from "node:path";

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
assert.ok(origin.port && isAbsolute(input.chromium));
assert.match(input.pin, /^[A-Za-z0-9+/]{43}=$/);
const profile = await mkdtemp(join(tmpdir(), "nx-owned-review-"));
const child = spawn(input.chromium, [
  "--headless", "--disable-gpu", "--disable-background-networking", "--disable-component-update", "--disable-sync",
  "--no-first-run", "--no-default-browser-check", "--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE 127.0.0.1",
  "--user-data-dir=" + profile, "--remote-debugging-pipe", "--ignore-certificate-errors-spki-list=" + input.pin, "about:blank",
], {stdio: ["ignore", "ignore", "ignore", "pipe", "pipe"]});
let counter = 0, pending = "";
const outstanding = new Map();
const closed = new Promise((resolve) => {
  const close = () => {
    for (const item of outstanding.values()) {
      clearTimeout(item.timer);
      item.reject(new Error("Owned Chromium stopped before the console finished."));
    }
    outstanding.clear();
    resolve();
  };
  child.once("exit", close);
  child.once("error", close);
});
child.stdio[3]?.on("error", () => { child.kill(); });
child.stdio[4]?.on("error", () => { child.kill(); });
child.stdio[4]?.on("data", (data) => {
  pending += data.toString("utf8");
  if (pending.length > 1024 * 1024) {
    child.kill();
    return;
  }
  const messages = pending.split("\0");
  pending = messages.pop() || "";
  for (const raw of messages) {
    const reply = JSON.parse(raw);
    const request = outstanding.get(reply.id);
    if (!request) continue;
    outstanding.delete(reply.id);
    clearTimeout(request.timer);
    if (reply.error) request.reject(new Error("Owned Chromium rejected a bounded test command."));
    else request.resolve(reply.result);
  }
});
function send(method, params = {}, sessionId) {
  return new Promise((resolve, reject) => {
    const id = ++counter;
    const timer = setTimeout(() => {
      outstanding.delete(id);
      reject(new Error("Owned Chromium command exceeded its budget."));
    }, 3000);
    outstanding.set(id, {resolve, reject, timer});
    child.stdio[3].write(JSON.stringify({id, method, params, sessionId}) + "\0");
  });
}

try {
  const {targetId} = await send("Target.createTarget", {url: "about:blank"});
  const {sessionId} = await send("Target.attachToTarget", {targetId, flatten: true});
  const page = origin.origin + "/v1/control/world/reports/console";
  const nav = await send("Page.navigate", {url: page}, sessionId);
  assert.ok(!nav.errorText);
  async function evaluate(expression) {
    const response = await send("Runtime.evaluate", {expression, returnByValue: true}, sessionId);
    if (response.exceptionDetails) throw new Error("Owned console script did not reach the expected DOM state.");
    return response.result?.value;
  }
  async function wait(expression) {
    for (let attempt = 0; attempt < 35; attempt++) {
      try { if (await evaluate(expression)) return; } catch {}
      await new Promise((resolve) => setTimeout(resolve, 70));
    }
    throw new Error("Expected owned operator console state was not observed.");
  }
  await wait(`location.href === ${JSON.stringify(page)} && document.readyState === "complete" && !!document.getElementById("connect")`);
  await evaluate(`document.getElementById("credential").value = ${JSON.stringify(input.operator)};
    document.getElementById("connect").requestSubmit();`);
  const escaped = JSON.stringify(input.caseId);
  await wait(`Array.from(document.querySelectorAll("#cases button")).some(x => x.textContent.endsWith(${escaped}))`);
  await evaluate(`Array.from(document.querySelectorAll("#cases button")).find(x => x.textContent.endsWith(${escaped})).click();
    document.getElementById("evidence").click();`);
  await wait(`!document.getElementById("source").hidden && document.getElementById("source").textContent === ${JSON.stringify(input.body)}`);
  assert.equal(await evaluate('document.getElementById("source").childElementCount === 0 && document.getElementById("credential").value === ""'), true);
  await evaluate('document.getElementById("decision").requestSubmit()');
  await wait('document.getElementById("resolve").disabled && document.getElementById("state").textContent.includes("insufficient_evidence")');
  await evaluate('document.getElementById("disconnect").click()');
  assert.equal(await evaluate('document.getElementById("work").hidden && document.getElementById("source").textContent === ""'), true);
  process.stdout.write("Chromium reviewed exact evidence as text, recorded a disposition and cleared the reviewer session\n");
} finally {
  child.kill();
  await closed;
  await rm(profile, {recursive: true, force: true, maxRetries: 4, retryDelay: 100});
}
