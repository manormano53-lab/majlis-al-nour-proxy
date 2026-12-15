'use strict';
const { test, before, after } = require('node:test');
const assert = require('node:assert');
const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');
const { createServer } = require('../server');

let upstreamServer, upstreamWss, proxy, proxyPort, lastUpstreamUrl, upstreamSockets;

function listen(server) {
  return new Promise(r => server.listen(0, '127.0.0.1', () => r(server.address().port)));
}
const sleep = ms => new Promise(r => setTimeout(r, ms));

before(async () => {
  upstreamSockets = [];
  upstreamServer = http.createServer();
  upstreamWss = new WebSocketServer({ server: upstreamServer });
  upstreamWss.on('connection', (ws, req) => {
    lastUpstreamUrl = req.url;
    upstreamSockets.push(ws);
    ws.on('message', (d, isBinary) => ws.send(d, { binary: isBinary })); // echo
  });
  const upPort = await listen(upstreamServer);
  proxy = createServer({
    port: 0, apiKey: 'TESTKEY-SECRET', upstream: `ws://127.0.0.1:${upPort}/v2`,
    dailyLimitSeconds: 900, appToken: '', dataFile: '',
    maxConnectionsPerMinutePerIp: 100, maxFrameBytes: 256 * 1024,
    idleTimeoutMs: 60_000,
  });
  proxyPort = await listen(proxy.server);
});
after(() => { proxy.server.close(); upstreamServer.close(); });

function connect(path) {
  return new WebSocket(`ws://127.0.0.1:${proxyPort}${path}`);
}
function opened(ws) {
  return new Promise((res, rej) => { ws.on('open', res); ws.on('error', rej); });
}

test('healthz ok and never leaks the key', async () => {
  const body = await new Promise((res, rej) => {
    http.get(`http://127.0.0.1:${proxyPort}/healthz`, r => {
      let b = ''; r.on('data', c => b += c); r.on('end', () => res(b));
    }).on('error', rej);
  });
  assert.match(body, /"ok":true/);
  assert.doesNotMatch(body, /TESTKEY/);
});

test('proxies binary frames and injects api_key upstream only', async () => {
  const ws = connect('/v2?user=u1&api_key=CLIENT-SUPPLIED');
  await opened(ws);
  const echoed = new Promise(r => ws.on('message', d => r(d)));
  ws.send(Buffer.from([1, 2, 3, 250]));
  const data = await echoed;
  assert.deepStrictEqual([...data], [1, 2, 3, 250]);
  assert.match(lastUpstreamUrl, /api_key=TESTKEY-SECRET/);
  assert.doesNotMatch(lastUpstreamUrl, /CLIENT-SUPPLIED/);
  assert.match(lastUpstreamUrl, /lang=ar/);
  ws.close(); await sleep(50);
});

test('one concurrent session per user', async () => {
  const a = connect('/v2?user=dup'); await opened(a);
  const b = connect('/v2?user=dup');
  const err = await new Promise(r => b.on('error', e => r(e.message)));
  assert.match(err, /409/);
  a.close(); await sleep(50);
});

test('unknown path rejected', async () => {
  const ws = connect('/nope?user=x');
  const err = await new Promise(r => ws.on('error', e => r(e.message)));
  assert.match(err, /404/);
});

test('daily limit enforced', async () => {
  const limited = createServer({
    port: 0, apiKey: 'K', upstream: `ws://127.0.0.1:${upstreamServer.address().port}/v2`,
    dailyLimitSeconds: 1, appToken: '', dataFile: '',
    maxConnectionsPerMinutePerIp: 100, maxFrameBytes: 1024, idleTimeoutMs: 60_000,
  });
  const port = await listen(limited.server);
  const ws = new WebSocket(`ws://127.0.0.1:${port}/v2?user=heavy`);
  await opened(ws);
  const code = await new Promise(r => ws.on('close', c => r(c)));
  assert.strictEqual(code, 1008);
  // Next connection same day: rejected at upgrade.
  const ws2 = new WebSocket(`ws://127.0.0.1:${port}/v2?user=heavy`);
  const err = await new Promise(r => ws2.on('error', e => r(e.message)));
  assert.match(err, /429/);
  limited.server.close();
});

test('usage recorded per user', async () => {
  assert.ok(proxy.usage.used('u1') >= 1);
  assert.strictEqual(proxy.usage.used('never-seen'), 0);
});
