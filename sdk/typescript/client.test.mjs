import assert from "node:assert/strict";
import {once} from "node:events";
import {createServer} from "node:http";
import {resolve} from "node:path";
import {test} from "node:test";
import {pathToFileURL} from "node:url";

const {ApiError, NexVoxRestClient, ProtocolError, decodeWorldPublication, selfReferenceFromConnectData} = await import(
  pathToFileURL(resolve(process.env.NEXVOX_SDK_BUILD, "client.mjs")).href
);

const route = {tenantId: "tenant-a", worldId: "world-a", channelId: "general"};
const path = "/v1/tenants/tenant-a/worlds/world-a/channels/general/messages";
const credential = "synthetic.access.token";
const accepted = {messageId: "message-1", milestones: ["DELIVERY_MILESTONE_ACCEPTED"]};
const json = (data, status) => new Response(JSON.stringify(data), {status, headers: {"content-type": "application/json"}});

test("World report actions keep player and operator credentials separate", async () => {
  const openedAt = "2026-12-13T13:00:00Z", expiresAt = "2026-12-13T14:00:00Z";
  const original = {messageId: "case-source", body: "record", acceptedAt: openedAt};
  const row = {caseId: "case-one", reason: "spam", revision: 1, openedAt, expiresAt};
  const calls = [];
  const fetch = async (url, req) => {
    const action = new URL(url).pathname, token = req.headers.get("Authorization");
    calls.push({action, token, key: req.headers.get("Idempotency-Key"), body: JSON.parse(req.body)});
    if (action === "/v1/chat/world/reports") return json({reportId: "case-one"}, 202);
    if (action.endsWith("/list")) return json({cases: [row]}, 200);
    if (action.endsWith("/evidence")) return json(original, 200);
    return json({...row, disposition: "insufficient_evidence", resolvedAt: openedAt, revision: 2}, 200);
  };
  const rest = new NexVoxRestClient({origin: "https://127.0.0.1", bearerToken: () => "player-token",
    operatorBearerToken: () => "reviewer-token", fetch});
  assert.equal(await rest.submitWorldReport("case-source", "spam", true, "submit-1"), row.caseId);
  assert.deepEqual(await rest.listWorldReports(), {cases: [row]});
  assert.deepEqual(await rest.getWorldReportEvidence(row.caseId), original);
  assert.equal((await rest.resolveWorldReport(row.caseId, 1, "insufficient_evidence", "decision-1")).revision, 2);
  assert.deepEqual(calls.map((x) => [x.token, x.key]), [
    ["Bearer player-token", "submit-1"], ["Bearer reviewer-token", null], ["Bearer reviewer-token", null],
    ["Bearer reviewer-token", "decision-1"],
  ]);
  assert.deepEqual(calls[0].body, {messageId: "case-source", consent: true, reason: "spam"});
  const playerOnly = new NexVoxRestClient({origin: "https://127.0.0.1", bearerToken: () => "player-token", fetch});
  await assert.rejects(() => playerOnly.getWorldReportEvidence(row.caseId), TypeError);
  await assert.rejects(() => rest.submitWorldReport("case-source", "spam", false, "submit-2"), TypeError);
  assert.equal(calls.length, 4);
  const leaked = new NexVoxRestClient({origin: "https://127.0.0.1", bearerToken: () => "player-token",
    operatorBearerToken: () => "reviewer-token", fetch: async () => json({cases: [{...row, body: "unexpected evidence"}]}, 200)});
  await assert.rejects(() => leaked.listWorldReports(), ProtocolError);
});

test("World replies submit the original exactly, but native data carries only a reply hint", async () => {
  const requests = [];
  const at = "2026-12-13T15:00:00.123456789Z";
  const rest = new NexVoxRestClient({origin: "https://127.0.0.1:443", bearerToken: () => credential,
    fetch: async (url, req) => {
      requests.push([new URL(url).pathname, req.headers.get("Idempotency-Key"), JSON.parse(req.body)]);
      return url.endsWith("/context") ? json({messageId: "original-a", acceptedAt: at, body: "original"}, 200) : json(accepted, 202);
    },
  });
  assert.equal((await rest.sendWorldReply(route, "answer", "original-a", "same-key")).messageId, "message-1");
  assert.deepEqual(await rest.getWorldReplyContext("message-1"), {messageId: "original-a", body: "original", acceptedAt: at});
  assert.deepEqual(requests, [[path, "same-key", {body: "answer", replyTo: "original-a"}],
    ["/v1/chat/world/replies/context", null, {replyId: "message-1"}]]);
  const data = {message_id: "message-1", body: "answer", accepted_at: at};
  assert.equal(decodeWorldPublication(data).reply, false);
  assert.equal(decodeWorldPublication({...data, reply: true}).reply, true);
  assert.throws(() => decodeWorldPublication({...data, reply: true, reply_to: "original-a"}), ProtocolError);
  assert.throws(() => decodeWorldPublication({...data, reply: false}), ProtocolError);
  await assert.rejects(() => rest.sendWorldReply(route, "answer", "original/a", "key"), TypeError);
  await assert.rejects(() => rest.getWorldReplyContext("reply/a"), TypeError);
  assert.equal(requests.length, 2);
});

test("sends once and follows history only when explicitly asked against real loopback HTTP", async () => {
  const requests = [];
  const tokenSignals = [];
  const server = createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    requests.push({method: req.method, path: req.url, headers: req.headers, body: Buffer.concat(chunks).toString()});
    res.setHeader("Content-Type", "application/json");
    if (req.method === "POST") {
      res.statusCode = 202;
      res.end(JSON.stringify(accepted));
    } else if (req.url.includes("pageToken")) {
      res.end(JSON.stringify({messages: []}));
    } else {
      res.end(JSON.stringify({
        messages: [{messageId: "message-1", body: "原始正文", acceptedAt: "2026-12-11T12:00:00.000000007Z"}],
        nextPageToken: "opaque.page_2",
      }));
    }
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  try {
    const c = new NexVoxRestClient({
      origin: `http://127.0.0.1:${server.address().port}`,
      bearerToken: (signal) => {
        tokenSignals.push(signal);
        return credential;
      },
    });
    const {signal} = new AbortController();
    assert.deepEqual(await c.sendMessage(route, "原始正文", "send-01", signal), accepted);
    const page = await c.listMessages(route, {pageSize: 3, signal});
    assert.equal(page.messages[0].acceptedAt, "2026-12-11T12:00:00.000000007Z");
    assert.equal(page.nextPageToken, "opaque.page_2");
    assert.equal(requests.length, 2);
    assert.deepEqual(await c.listMessages(route, {pageSize: 3, pageToken: page.nextPageToken, signal}), {
      messages: [], nextPageToken: "",
    });
    assert.deepEqual(tokenSignals, [signal, signal, signal]);
    assert.deepEqual(requests.map(({method, path: target}) => ({method, target})), [
      {method: "POST", target: path},
      {method: "GET", target: `${path}?pageSize=3`},
      {method: "GET", target: `${path}?pageSize=3&pageToken=opaque.page_2`},
    ]);
    assert.equal(requests[0].headers["idempotency-key"], "send-01");
    assert.deepEqual(JSON.parse(requests[0].body), {body: "原始正文"});
    assert.equal(requests[1].headers["idempotency-key"], undefined);
    assert.ok(requests.every((r) => r.headers.authorization === `Bearer ${credential}`));
  } finally {
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  }
});

test("validates routes, keys, escaped body limits, and paging before obtaining credentials", async () => {
  let credentialRequests = 0;
  const c = new NexVoxRestClient({
    origin: "https://api.example.invalid",
    bearerToken: () => {credentialRequests++; return credential;},
    fetch: async () => assert.fail("invalid request reached the transport"),
  });
  for (const bad of ["", "a/b", "a%2Fb", "illegal\n", "x".repeat(129), "a.b"]) {
    await assert.rejects(c.sendMessage({...route, tenantId: bad}, "body", "send-01"), TypeError);
    await assert.rejects(c.sendMessage(route, "body", bad), TypeError);
  }
  for (const bad of [-1, 0x100000000, NaN, 1.5]) {
    await assert.rejects(c.listMessages(route, {pageSize: bad}), TypeError);
  }
  await assert.rejects(c.listMessages(route, {pageToken: "a/b"}), TypeError);
  await assert.rejects(c.listMessages(route, {pageToken: "x".repeat(2049)}), TypeError);
  await assert.rejects(c.sendMessage(route, "<".repeat(3000), "send-01"), TypeError);
  await assert.rejects(c.sendMessage(route, "\uD800", "send-01"), TypeError);
  assert.equal(credentialRequests, 0);
  assert.throws(() => new NexVoxRestClient({origin: "http://api.example.invalid", bearerToken: () => credential}), TypeError);
  assert.throws(() => new NexVoxRestClient({origin: "https://user:pass@example.invalid", bearerToken: () => credential}), TypeError);
});

test("canonical failure categories never trigger automatic request replay or disclose hidden reasons", async () => {
  const variants = [
    [400, "invalid_request", "no_retry"], [401, "unauthenticated", "no_retry"],
    [403, "permission_denied", "no_retry"], [404, "not_found", "no_retry"],
    [409, "conflict", "no_retry"], [429, "resource_exhausted", "retry_with_hint"],
    [500, "internal", "no_retry"], [503, "unavailable", "retry_with_backoff"],
  ];
  for (const [status, reason, retry] of variants) {
    let attempts = 0;
    const c = new NexVoxRestClient({
      origin: "https://api.example.invalid",
      bearerToken: () => credential,
      fetch: async (_url, options) => {
        attempts++;
        assert.equal(options.redirect, "error");
        assert.equal(options.credentials, "omit");
        assert.equal(options.cache, "no-store");
        return json({reason, retry}, status);
      },
    });
    await assert.rejects(c.sendMessage(route, "body", "same-id"), (error) => {
      assert.ok(error instanceof ApiError);
      assert.equal(error.status, status);
      assert.equal(error.reason, reason);
      assert.equal(error.retry, retry);
      return true;
    });
    assert.equal(attempts, 1);
  }
  const c = new NexVoxRestClient({
    origin: "https://api.example.invalid",
    bearerToken: () => credential,
    fetch: async () => json({reason: "not_found", retry: "no_retry", tenant: "never expose"}, 404),
  });
  await assert.rejects(c.listMessages(route), (error) => error instanceof ProtocolError && !error.message.includes("never expose"));
});

test("rejects invalid lifecycle evidence, malformed responses, and excessive response bytes", async () => {
  for (const [response, send] of [
    [json({...accepted, milestones: ["DELIVERY_MILESTONE_READ"]}, 202), true],
    [json({...accepted, milestones: ["DELIVERY_MILESTONE_ACCEPTED", "DELIVERY_MILESTONE_ACCEPTED"]}, 202), true],
    [json({...accepted, milestones: ["DELIVERY_MILESTONE_ACCEPTED", "UNSPECIFIED"]}, 202), true],
    [json({...accepted, messageId: "a/b"}, 202), true],
    [json({messages: null}, 200), false],
    [json({messages: [], nextPageToken: "/"}, 200), false],
    [json({messages: [], nextPageToken: "prior"}, 200), false],
    [new Response("not json", {status: 202}), true],
    [new Response(" ".repeat(65537), {status: 202, headers: {"Content-Type": "application/json"}}), true],
  ]) {
    const c = new NexVoxRestClient({origin: "https://api.example.invalid", bearerToken: () => credential, fetch: async () => response});
    await assert.rejects(send ? c.sendMessage(route, "body", "send-01") : c.listMessages(route, {pageToken: "prior"}), ProtocolError);
  }
});

test("AbortSignal reaches Fetch and prevents sending after interrupted credential lookup", async () => {
  const interrupted = new AbortController();
  const before = new NexVoxRestClient({
    origin: "https://api.example.invalid",
    bearerToken: async (signal) => {
      assert.equal(signal, interrupted.signal);
      interrupted.abort();
      return credential;
    },
    fetch: async () => assert.fail("canceled credential lookup reached Fetch"),
  });
  await assert.rejects(before.sendMessage(route, "body", "k", interrupted.signal), {name: "AbortError"});
  const inFlight = new AbortController();
  const during = new NexVoxRestClient({
    origin: "https://api.example.invalid",
    bearerToken: () => credential,
    fetch: async (_url, {signal}) => {
      assert.equal(signal, inFlight.signal);
      inFlight.abort();
      return json({messages: []}, 200);
    },
  });
  await assert.rejects(during.listMessages(route, {signal: inFlight.signal}), {name: "AbortError"});
});

test("rejects ambiguous response members without retrying or leaking the response", async () => {
  const stamp = "2026-12-11T12:00:00Z";
  const cases = [
    [202, `{"messageId":"hidden-first","messageId":"message-1","milestones":["DELIVERY_MILESTONE_ACCEPTED"]}`, true],
    [202, String.raw`{"messageId":"hidden-first","message\u0049d":"message-1","milestones":["DELIVERY_MILESTONE_ACCEPTED"]}`, true],
    [409, `{"reason":"hidden-first","reason":"conflict","retry":"no_retry"}`, true],
    [503, String.raw`{"reason":"unavailable","retry":"hidden-first","re\u0074ry":"retry_with_backoff"}`, true],
    [200, `{"messages":[{"messageId":"message-1","body":"hidden-first","body":"visible","acceptedAt":"${stamp}"}]}`, false],
    [202, `{"messageId":"message-1","milestones":["DELIVERY_MILESTONE_ACCEPTED"],}`, true],
    [202, `{"messageId":"message-1","milestones":["DELIVERY_MILESTONE_ACCEPTED"]} null`, true],
  ];
  for (const [status, raw, send] of cases) {
    let calls = 0;
    const client = new NexVoxRestClient({origin: "https://api.example.invalid", bearerToken: () => credential,
      fetch: async () => {
        calls++;
        return new Response(raw, {status, headers: {"Content-Type": "application/json"}});
      },
    });
    await assert.rejects(send ? client.sendMessage(route, "body", "send-01") : client.listMessages(route),
      (error) => error instanceof ProtocolError && !error.message.includes("hidden-first"));
    assert.equal(calls, 1);
  }
});

test("accepts distinct row objects and treats escaped quotes and structural punctuation as string data", async () => {
  const messages = [
    {messageId: "message-1", body: 'quoted " and backslash \\ { } [ ] : 原文', acceptedAt: "2026-12-11T12:00:00Z"},
    {messageId: "message-2", body: 'ends with a backslash \\', acceptedAt: "2026-12-11T11:00:00Z"},
  ];
  const client = new NexVoxRestClient({origin: "https://api.example.invalid", bearerToken: () => credential,
    fetch: async () => json({messages}, 200),
  });
  assert.deepEqual(await client.listMessages(route), {messages, nextPageToken: ""});
});

test("caps structural nesting before invoking the full native JSON parser", async () => {
  for (const depth of [32, 33]) {
    const raw = "[".repeat(depth) + "null" + "]".repeat(depth);
    const response = new Response(raw, {status: 200, headers: {"Content-Type": "application/json"}});
    const client = new NexVoxRestClient({origin: "https://api.example.invalid", bearerToken: () => credential,
      fetch: async () => response,
    });
    // Both values are invalid history schemas. Observe full parse admission
    // without exporting the internal scanner or widening the SDK interface.
    const parse = JSON.parse;
    let fullParses = 0;
    JSON.parse = (...args) => {
      if (args[0] === raw) fullParses++;
      return parse(...args);
    };
    try {
      await assert.rejects(client.listMessages(route), ProtocolError);
    } finally {
      JSON.parse = parse;
    }
    assert.equal(fullParses, depth === 32 ? 1 : 0);
  }
});

test("manages own chat connections via strict, bounded loopback requests", async () => {
  const own = "A".repeat(43);
  const other = "B".repeat(42) + "A";
  const connectedAt = "2026-12-13T14:00:00.000000007Z";
  assert.equal(selfReferenceFromConnectData({selfConnectionRef: own}), own);
  assert.equal(selfReferenceFromConnectData({}), undefined);
  assert.throws(() => selfReferenceFromConnectData({selfConnectionRef: "invalid"}), ProtocolError);
  const requests = [];
  const server = createServer((req, res) => {
    requests.push([req.method, req.url, req.headers.authorization]);
    res.setHeader("Content-Type", "application/json");
    if (req.method === "POST") {
      res.writeHead(202);
      res.end(JSON.stringify({accepted: true}));
    } else if (req.url.includes("after=")) {
      res.end(JSON.stringify({scope: "observed-chat-nodes", connections: [{reference: other, connectedAt}], next: "", partial: false}));
    } else {
      res.end(JSON.stringify({scope: "observed-chat-nodes", connections: [{reference: own, connectedAt}], next: own, partial: false}));
    }
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  try {
    const api = new NexVoxRestClient({origin: `http://127.0.0.1:${server.address().port}`, bearerToken: () => credential});
    const page = await api.listSelfConnections({pageSize: 1});
    assert.deepEqual(page, {scope: "observed-chat-nodes", connections: [{reference: own, connectedAt}], next: own, partial: false});
    assert.deepEqual(await api.listSelfConnections({pageSize: 1, after: page.next}), {
      scope: "observed-chat-nodes", connections: [{reference: other, connectedAt}], next: "", partial: false,
    });
    assert.equal(await api.disconnectSelfConnection(other), undefined);
    await assert.rejects(api.disconnectSelfConnection("B".repeat(43)), TypeError);
    await assert.rejects(api.listSelfConnections({pageSize: 100}), TypeError);
    assert.deepEqual(requests, [
      ["GET", "/v1/chat/me/connections?pageSize=1", `Bearer ${credential}`],
      ["GET", `/v1/chat/me/connections?pageSize=1&after=${own}`, `Bearer ${credential}`],
      ["POST", `/v1/chat/me/connections/${other}/disconnect`, `Bearer ${credential}`],
    ]);
  } finally {
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  }
});

test("does not reinterpret partial inventory or a false disconnect acceptance", async () => {
  const own = "A".repeat(43);
  const make = (data, status = 200) => new NexVoxRestClient({
    origin: "https://api.example.invalid",
    bearerToken: () => credential,
    fetch: async () => json(data, status),
  });
  assert.deepEqual(await make({scope: "observed-chat-nodes", connections: [], next: "", partial: true}).listSelfConnections(), {
    scope: "observed-chat-nodes", connections: [], next: "", partial: true,
  });
  await assert.rejects(make({scope: "observed-chat-nodes", connections: [], next: own, partial: true}).listSelfConnections(), ProtocolError);
  await assert.rejects(make({accepted: false}, 202).disconnectSelfConnection(own), ProtocolError);
});

test("private inbox operations use only their explicit credential and preserve full-width read ordinals", async () => {
  const iso = "2026-12-13T10:00:00.000000007Z";
  const calls = [];
  const worldToken = () => assert.fail("private request consulted the World credential");
  const client = new NexVoxRestClient({
    origin: "https://api.example.invalid",
    bearerToken: worldToken,
    privateBearerToken: () => "private.synthetic.token",
    fetch: async (url, options) => {
      const path = new URL(url).pathname;
      calls.push({path, auth: options.headers.get("Authorization"), body: JSON.parse(options.body)});
      switch (path.split("/").at(-1)) {
        case "exchange": return json({sessionToken: "private.synthetic.token", expiresAt: iso}, 201);
        case "send": return json({messageId: "message-1"}, 200);
        case "conversations":
          return json({conversations: [{conversationId: "cc1", activity: iso, preview: "私信", unread: true}], indexedSince: iso}, 200);
        case "history":
          return json({messages: [{messageId: "message-1", body: "私信", ordinal: "18446744073709551615"}]}, 200);
        case "read": return json({marked: true}, 200);
        default: return assert.fail("unexpected private route");
      }
    },
  });
  assert.equal((await client.exchangePrivateSession("character", () => "cognito.synthetic.token")).sessionToken, "private.synthetic.token");
  assert.equal(await client.sendPrivateMessage("peer-ref", "retry-1", "私信"), "message-1");
  const inbox = await client.listPrivateConversations();
  assert.equal(inbox.conversations[0].unread, true);
  const [row] = await client.readPrivateHistory(inbox.conversations[0].conversationId);
  await client.acknowledgePrivateMessage("cc1", row.messageId, row.ordinal);
  assert.equal(calls[0].auth, "Bearer cognito.synthetic.token");
  assert.ok(calls.slice(1).every((call) => call.auth === "Bearer private.synthetic.token"));
  assert.deepEqual(calls.at(-1).body, {conversationId: "cc1", messageId: "message-1", ordinal: "18446744073709551615"});

  const noPrivate = new NexVoxRestClient({origin: "https://api.example.invalid", bearerToken: worldToken});
  await assert.rejects(noPrivate.listPrivateConversations(), TypeError);
  await assert.rejects(client.acknowledgePrivateMessage("cc1", "message-1", "18446744073709551616"), TypeError);
  await assert.rejects(client.acknowledgePrivateMessage("cc1", "message-1", "01"), TypeError);
  assert.equal(calls.length, 5);
});

test("timed events use an exact native topic and do not retry an unconfirmed send", async () => {
  const row = {
    eventId: "event-a", label: "Night market", topic: "timed-event:v1:tenant:world:event-a",
    opensAt: "2026-12-13T10:00:00.000000001Z", expiresAt: "2026-12-13T10:00:00.000000002Z",
  };
  const paths = [];
  const client = new NexVoxRestClient({
    origin: "https://api.example.invalid",
    bearerToken: () => credential,
    fetch: async (url, options) => {
      const path = new URL(url).pathname;
      paths.push(path);
      assert.equal(options.headers.get("Authorization"), "Bearer " + credential);
      if (path === "/v1/chat/events") return json({events: [row], partial: true}, 200);
      if (path === "/v1/chat/events/event-a") return json(row, 200);
      if (path === "/v1/chat/events/event-a/messages") {
        assert.deepEqual(JSON.parse(options.body), {body: "hello event"});
        assert.equal(options.headers.has("Idempotency-Key"), false);
        return json({reason: "publication_unconfirmed", retry: "no_retry"}, 503);
      }
      assert.fail("unexpected timed event path");
    },
  });
  assert.deepEqual(await client.listTimedEvents(), {events: [row], partial: true});
  assert.deepEqual(await client.getTimedEvent("event-a"), row);
  await assert.rejects(client.sendTimedEventMessage("event-a", "hello event"), (why) =>
    why instanceof ApiError && why.status === 503 && why.reason === "publication_unconfirmed" && why.retry === "no_retry");
  assert.equal(paths.length, 3);

  const malformed = new NexVoxRestClient({
    origin: "https://api.example.invalid", bearerToken: () => credential,
    fetch: async () => json({...row, topic: "timed-event:v1:tenant:world:other"}, 200),
  });
  await assert.rejects(malformed.getTimedEvent("event-a"), ProtocolError);
});

test("roster status preserves unknown coverage and cannot disclose unrequested accounts", async () => {
  let calls = 0;
  let discloseForeign = false;
  const client = new NexVoxRestClient({
    origin: "https://api.example.invalid",
    bearerToken: () => credential,
    fetch: async (url, options) => {
      calls++;
      assert.equal(new URL(url).pathname, "/v1/chat/events/event-a/member-statuses");
      assert.deepEqual(JSON.parse(options.body), {accounts: ["member-a", "unassigned"]});
      return json({members: [{
        account: discloseForeign ? "another-actor" : "member-a", connection: "unknown", activity: "recent",
      }]}, 200);
    },
  });
  assert.deepEqual(await client.listTimedEventMemberStatuses("event-a", ["member-a", "unassigned"]),
    [{account: "member-a", connection: "unknown", activity: "recent"}]);
  await assert.rejects(client.listTimedEventMemberStatuses("event-a", ["member-a", "member-a"]), TypeError);
  discloseForeign = true;
  await assert.rejects(client.listTimedEventMemberStatuses("event-a", ["member-a", "unassigned"]), ProtocolError);
  assert.equal(calls, 2);
});
