// This console only renders data from its own authenticated case API.
// 此控制台只渲染自身已认证案件接口的数据。
"use strict";
const el = (id) => document.getElementById(id);
const path = "/v1/control/world/reports";
let bearer = "", next = "", selected, epoch = 0, busy = false;
let decisionKey, decisionValue, controller, expiry, evidenceTimer;

function status(text) {
  el("status").textContent = text;
}
function clearEvidence() {
  clearTimeout(evidenceTimer);
  el("source").textContent = "";
  el("source").hidden = true;
}
function clearSession(message) {
  bearer = "";
  epoch++;
  busy = false;
  controller?.abort();
  clearTimeout(expiry);
  next = "";
  selected = undefined;
  decisionKey = decisionValue = undefined;
  el("credential").value = "";
  el("work").hidden = true;
  el("case").hidden = true;
  el("cases").replaceChildren();
  clearEvidence();
  status(message);
}
async function operation(action, args, key) {
  if (!bearer || busy) return;
  busy = true;
  const current = epoch;
  controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 3500);
  const headers = {"Authorization": "Bearer " + bearer, "Content-Type": "application/json", "Accept": "application/json"};
  if (key) headers["Idempotency-Key"] = key;
  try {
    const res = await fetch(path + "/" + action, {method: "POST", headers, body: JSON.stringify(args),
      cache: "no-store", credentials: "omit", redirect: "error", signal: controller.signal});
    if (current !== epoch) return;
    if (res.status === 401) {
      clearSession("Operator access expired or was not authorized.");
      return;
    }
    if (!res.ok) {
      const info = {400: "The request was invalid or the page expired.", 404: "The case, evidence, or permission is no longer available.",
        409: "The case changed or this decision key was used for another request.", 429: "The review service is busy. Wait and try again.",
        503: "The operation was not confirmed. For a decision retry, keep the same choice."};
      status(info[res.status] || "The operation could not be completed.");
      return;
    }
    const data = await res.json();
    if (current === epoch) return data;
  } catch {
    if (current === epoch) status("The operation was not confirmed.");
  } finally {
    clearTimeout(timer);
    if (current === epoch) busy = false;
  }
}
function isCase(item) {
  return item && /^[A-Za-z0-9_-]{1,128}$/.test(item.caseId) &&
    ["spam", "harassment", "threat", "other"].includes(item.reason) && Number.isFinite(Date.parse(item.expiresAt)) &&
    (item.revision === 1 || item.revision === 2 && ["insufficient_evidence", "policy_violation"].includes(item.disposition));
}
function selectCase(item) {
  selected = item;
  decisionKey = decisionValue = undefined;
  clearEvidence();
  el("case").hidden = false;
  el("selected").textContent = "Case " + item.caseId;
  el("state").textContent = item.reason + " · " + (item.disposition || "open");
  el("resolve").disabled = item.revision !== 1 || new Date(item.expiresAt).getTime() <= Date.now();
}
async function list(after = "") {
  clearEvidence();
  const result = await operation("list", {after});
  if (!result) return;
  if (!Array.isArray(result.cases) || result.cases.length > 8 || result.cases.some((item) => !isCase(item)) ||
      (result.next !== undefined && (typeof result.next !== "string" || result.next.length > 300))) {
    status("The server returned an invalid case page.");
    return;
  }
  next = result.next || "";
  el("next").disabled = next === "";
  el("cases").replaceChildren();
  for (const item of result.cases) {
    const row = document.createElement("li"), link = document.createElement("button");
    link.type = "button";
    link.textContent = item.reason + " · " + (item.disposition || "open") + " · " + item.caseId;
    link.addEventListener("click", () => selectCase(item));
    row.append(link);
    el("cases").append(row);
  }
  status(result.cases.length ? "Case page loaded." : "No cases on this page.");
}
el("connect").addEventListener("submit", (event) => {
  event.preventDefault();
  const token = el("credential").value.trim();
  clearSession("Opening reviewer session…");
  if (!/^[A-Za-z0-9._~+/-]+=*$/.test(token)) {
    status("Provide a valid operator access token.");
    return;
  }
  bearer = token;
  expiry = setTimeout(() => clearSession("Local reviewer session cleared after five minutes."), 300000);
  el("work").hidden = false;
  void list();
});
el("disconnect").addEventListener("click", () => clearSession("Reviewer session cleared."));
el("refresh").addEventListener("click", () => { void list(); });
el("next").addEventListener("click", () => { if (next) void list(next); });
el("evidence").addEventListener("click", async () => {
  if (!selected) return;
  clearEvidence();
  const id = selected.caseId;
  const row = await operation("evidence", {caseId: id});
  if (row && selected?.caseId === id && typeof row.body === "string" && row.body.length <= 16384) {
    const window = Date.parse(selected.expiresAt) - Date.now();
    if (window <= 0) return;
    el("source").textContent = row.body;
    el("source").hidden = false;
    evidenceTimer = setTimeout(clearEvidence, Math.min(window, 30000));
    status("Evidence access was recorded.");
  }
});
el("decision").addEventListener("submit", async (event) => {
  event.preventDefault();
  if (!selected || selected.revision !== 1) return;
  const choice = el("choice").value, id = selected.caseId;
  const viewer = epoch;
  if (!decisionKey || decisionValue !== choice) {
    decisionKey = crypto.randomUUID();
    decisionValue = choice;
  }
  const result = await operation("resolve", {caseId: id, expectedRevision: selected.revision, disposition: choice}, decisionKey);
  if (isCase(result) && selected?.caseId === id) {
    await list();
    if (viewer !== epoch) return;
    selectCase(result);
    status("Disposition recorded. No gameplay restriction applied.");
  }
});
document.addEventListener("visibilitychange", () => { if (document.hidden) clearEvidence(); });
window.addEventListener("pagehide", () => clearSession("Reviewer session cleared."));
