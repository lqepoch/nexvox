import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import https from 'node:https';
import { connect as connectTLS, setDefaultCACertificates, getCACertificates } from 'node:tls';
import { pathToFileURL } from 'node:url';

// Configure only the test process, before any TCP/TLS connection.
// 在建立任何 TCP/TLS 连接前，仅配置测试进程的证书信任。
async function probe() {
  let input = '';
  for await (const chunk of process.stdin) {
    input += chunk;
    assert.ok(input.length <= 4096);
  }
  const params = JSON.parse(input);
  const { origin, bundle, mode, caPath, player, manager } = params;
  assert.match(origin, /^https:\/\/127\.0\.0\.1:[1-9][0-9]{0,4}$/);
  assert.match(mode, /^(default|wrong|trusted)$/);
  if (mode === 'default') {
    assert.equal(caPath, undefined);
  } else {
    const root = await readFile(caPath, 'utf8');
    setDefaultCACertificates([root]);
    assert.equal(getCACertificates('default').length, 1);
  }
  await import(pathToFileURL(bundle).href);
  const { Centrifuge, WebSocket } = globalThis;
  assert.equal(typeof Centrifuge, 'function');
  assert.equal(typeof WebSocket, 'function');
  const socket = origin.replace(/^https:/, 'wss:') + '/connection/websocket';
  const config = { timeout: 2500, minReconnectDelay: 20000, maxReconnectDelay: 20000 };

  if (mode !== 'trusted') {
    assert.equal(player, undefined);
    assert.equal(manager, undefined);
    // Node's WebSocket exposes an error event, but not the underlying X.509 code.
    // Node 的 WebSocket 会发出错误事件，但不公开底层 X.509 错误码。
    const port = Number(new URL(origin).port);
    const tlsCode = await new Promise(resolve => {
      const tls = connectTLS({ host: '127.0.0.1', port });
      tls.setTimeout(2500, () => { tls.destroy(); resolve(null); });
      tls.once('error', error => resolve(error.code));
      tls.once('secureConnect', () => { tls.destroy(); resolve(null); });
    });
    assert.match(tlsCode ?? '', /^(UNABLE_TO_VERIFY_LEAF_SIGNATURE|UNABLE_TO_GET_ISSUER_CERT_LOCALLY|SELF_SIGNED_CERT_IN_CHAIN|CERT_SIGNATURE_FAILURE)$/);
    let attempts = 0;
    let connected = false;
    let witness;
    // Observe the stock WebSocket's TLS error before the upstream SDK sanitizes it.
    // 在上游 SDK 脱敏前观察原生 WebSocket 的 TLS 错误。
    class ObservedWebSocket extends WebSocket {
      constructor(url, protocols) {
        assert.equal(url, socket);
        super(url, protocols);
        attempts++;
        this.addEventListener('error', () => witness(true), { once: true });
      }
    }
    const error = new Promise(resolve => { witness = resolve; });
    const peer = new Centrifuge(socket, { ...config, websocket: ObservedWebSocket });
    peer.on('connected', () => { connected = true; });
    try {
      peer.connect();
      const observed = await Promise.race([error,
        new Promise(resolve => {
          const signal = AbortSignal.timeout(2500);
          signal.addEventListener('abort', () => resolve(false), { once: true });
        })]);
      assert.equal(observed, true);
      assert.equal(connected, false);
      assert.equal(attempts, 1);
    } finally {
      peer.disconnect();
    }
    return 'Official JavaScript SDK rejected the untrusted WSS certificate before admission.';
  }

  const path = '/v1/tenants/test-tenant/worlds/test-world/trade-channels/test-chat';
  const topic = 'v1:tr:test-tenant:test-world:test-chat';
  const post = (route, token, value) => new Promise((resolve, reject) => {
    const body = JSON.stringify(value);
    const request = https.request(new URL(route, origin), {
      method: 'POST', signal: AbortSignal.timeout(2500),
      headers: { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(body) },
    }, response => {
      if (response.socket?.authorized !== true) {
        request.destroy(new Error('missing verified HTTPS trust'));
        return;
      }
      const chunks = [];
      let n = 0;
      response.on('data', chunk => {
        n += chunk.length;
        if (n > 4096) {
          request.destroy(new Error('response too large'));
          return;
        }
        chunks.push(chunk);
      });
      response.on('error', reject);
      response.on('end', () => {
        try {
          resolve([response.statusCode, JSON.parse(Buffer.concat(chunks))]);
        } catch (error) { reject(error); }
      });
    });
    request.on('error', reject);
    request.end(body);
  });
  assert.equal((await post(path + '/create', player, { expectedRevision: 0 }))[0], 401);
  const [status, activation] = await post(path + '/create', manager, { expectedRevision: 0 });
  assert.equal(status, 201);
  assert.equal(activation.state, 'active');
  assert.equal(activation.revision, 1);
  assert.equal((await post(path + '/broadcasts', manager, { body: 'not a player' }))[0], 401);
  assert.equal((await post(path.replace('test-tenant', 'other-tenant') + '/broadcasts', player, { body: 'wrong scope' }))[0], 404);

  const peer = new Centrifuge(socket, { ...config, token: player });
  let connects = 0;
  peer.on('connecting', () => { connects++; });
  const sub = peer.newSubscription(topic);
  const publication = new Promise(resolve => sub.once('publication', resolve));
  try {
    peer.connect();
    await peer.ready(2500);
    sub.subscribe();
    await sub.ready(2500);
    await assert.rejects(peer.publish(topic, {}), error => error?.code === 103);
    const body = 'owned official JavaScript SDK WSS publication';
    const [status, receipt] = await post(path + '/broadcasts', player, { body });
    assert.equal(status, 200);
    assert.equal(receipt.status, 'published');
    assert.match(receipt.message_id, /^[A-Za-z0-9_-]+$/);
    const event = await Promise.race([publication, new Promise(resolve => {
      AbortSignal.timeout(2500).addEventListener('abort', () => resolve(null), { once: true });
    })]);
    assert.equal(event?.data?.message_id, receipt.message_id);
    assert.equal(event?.data?.body, body);
    assert.equal(connects, 1);
  } finally {
    peer.disconnect();
  }
  return 'Official JavaScript native JSON WSS received the exact owned HTTPS Trade publication.';
}

try {
  console.log(await probe());
} catch {
  // Do not render upstream errors containing request or fixture data.
  // 不输出可能包含请求或测试数据的上游错误。
  console.error('Owned JavaScript WSS verification failed.');
  process.exitCode = 1;
}
