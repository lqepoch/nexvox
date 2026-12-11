// Exercise the checked-in assertions against the actual local host under Node only.
// 仅用 Node 对真实本地服务运行已提交断言，不声称验证了浏览器。
import assert from "node:assert/strict";

const origin = process.argv[2];
assert.match(origin, /^http:\/\/127\.0\.0\.1:[1-9][0-9]{0,4}$/);
assert.equal(new URL(origin).origin, origin);
const actualFetch = globalThis.fetch.bind(globalThis);
globalThis.fetch = (input, init = {}) => {
  const url = new URL(input, origin);
  assert.equal(url.origin, origin);
  const headers = new Headers(init.headers);
  if (init.method === "POST") headers.set("Origin", origin);
  return actualFetch(url, {...init, headers, redirect: "error"});
};
const code = async (path, mime) => {
  const res = await fetch(path, {signal: AbortSignal.timeout(3000)});
  assert.equal(res.status, 200);
  assert.equal(res.headers.get("cache-control"), "private, no-store");
  assert.ok(res.headers.get("content-type").startsWith(mime));
  return res.text();
};
const html = await code("/", "text/html");
assert.ok(html.includes('id="result"') && html.includes('src="/page.js"'));
const sdk = await code("/client.mjs", "text/javascript");
const script = await code("/page.js", "text/javascript");
const dataModule = (text) => "data:text/javascript;base64," + Buffer.from(text).toString("base64");
const result = {};
globalThis.document = {getElementById(id) { assert.equal(id, "result"); return result; }};
globalThis.location = {origin};
await import(dataModule(script.replace('from "/client.mjs"', 'from "' + dataModule(sdk) + '"')));
for (let n = 0; n < 100 && result.textContent === undefined; n++) {
  await new Promise((done) => setTimeout(done, 100));
}
assert.equal(result.textContent, "passed");
console.log("Owned loopback host, compiled SDK and page assertions passed under Node; Chromium not run.");
