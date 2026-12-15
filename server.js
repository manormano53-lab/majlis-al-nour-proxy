'use strict';
/**
 * مجلس النور — correction proxy.
 *
 * The app connects here (wss://<host>/v2?user=<device-id>); this server
 * connects to Nabr (wss://api.qurani.ai/v2) injecting the API key from the
 * NABR_API_KEY environment variable. The key never ships in the app, is
 * never sent to clients, and is never logged.
 *
 * Per-user daily limit (default 15 minutes of connected correction time),
 * connection rate limiting, one concurrent session per user, frame-size and
 * idle caps. Usage is kept in memory and, when DATA_FILE is set, persisted
 * to that JSON file so restarts do not reset the day.
 */
const http = require('http');
const fs = require('fs');
const { WebSocketServer, WebSocket } = require('ws');

const CONFIG = {
  port: Number(process.env.PORT || 8080),
  apiKey: process.env.NABR_API_KEY || '',
  upstream: process.env.NABR_UPSTREAM || 'wss://api.qurani.ai/v2',
  dailyLimitSeconds: Number(process.env.DAILY_LIMIT_MINUTES || 15) * 60,
  // Optional shared secret the app may send as ?token= / x-app-token.
  // Not a real secret once shipped in an app — it only stops casual abuse.
  appToken: process.env.APP_TOKEN || '',
  dataFile: process.env.DATA_FILE || '',
  maxConnectionsPerMinutePerIp: Number(process.env.MAX_CONN_PER_MIN_IP || 10),
  maxFrameBytes: Number(process.env.MAX_FRAME_BYTES || 256 * 1024),
  idleTimeoutMs: Number(process.env.IDLE_TIMEOUT_MS || 60 * 1000),
};

function todayKey(now = new Date()) {
  // Cairo day boundary for the daily limit.
  return new Intl.DateTimeFormat('en-CA', { timeZone: 'Africa/Cairo' }).format(now);
}

class UsageStore {
  constructor(file) {
    this.file = file;
    this.day = todayKey();
    this.seconds = new Map(); // user -> seconds used today
    if (file) {
      try {
        const raw = JSON.parse(fs.readFileSync(file, 'utf8'));
        if (raw.day === this.day && raw.seconds) {
          this.seconds = new Map(Object.entries(raw.seconds));
        }
      } catch (_) { /* first run */ }
    }
  }
  rollover() {
    const d = todayKey();
    if (d !== this.day) { this.day = d; this.seconds.clear(); this.save(); }
  }
  used(user) { this.rollover(); return this.seconds.get(user) || 0; }
  add(user, secs) {
    this.rollover();
    this.seconds.set(user, (this.seconds.get(user) || 0) + secs);
    this.save();
  }
  save() {
    if (!this.file) return;
    try {
      fs.writeFileSync(this.file, JSON.stringify({
        day: this.day, seconds: Object.fromEntries(this.seconds),
      }));
    } catch (e) { console.error('usage save failed:', e.message); }
  }
}

function createServer(config = CONFIG) {
  const usage = new UsageStore(config.dataFile);
  const activeByUser = new Map(); // user -> ws
  const connTimesByIp = new Map(); // ip -> [timestamps]

  function rateLimited(ip) {
    const now = Date.now();
    const list = (connTimesByIp.get(ip) || []).filter(t => now - t < 60_000);
    list.push(now);
    connTimesByIp.set(ip, list);
    return list.length > config.maxConnectionsPerMinutePerIp;
  }

  const server = http.createServer((req, res) => {
    const url = new URL(req.url, 'http://localhost');
    if (url.pathname === '/healthz') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ ok: true, keyConfigured: Boolean(config.apiKey) }));
    } else if (url.pathname === '/') {
      res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
      res.end('مجلس النور — correction proxy. Connect the app to /v2\n');
    } else {
      res.writeHead(404); res.end('not found');
    }
  });

  const wss = new WebSocketServer({ noServer: true, maxPayload: config.maxFrameBytes });

  server.on('upgrade', (req, socket, head) => {
    const url = new URL(req.url, 'http://localhost');
    const ip = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '')
      .toString().split(',')[0].trim();
    const reject = (code, msg) => {
      socket.write(`HTTP/1.1 ${code} ${msg}\r\nConnection: close\r\n\r\n`);
      socket.destroy();
    };
    if (url.pathname !== '/v2') return reject(404, 'Not Found');
    if (!config.apiKey) return reject(503, 'Service Unavailable');
    if (config.appToken) {
      const token = url.searchParams.get('token') || req.headers['x-app-token'];
      if (token !== config.appToken) return reject(401, 'Unauthorized');
    }
    if (rateLimited(ip)) return reject(429, 'Too Many Requests');

    const user = (url.searchParams.get('user') || req.headers['x-user-id'] || ip)
      .toString().slice(0, 128);
    if (activeByUser.has(user)) return reject(409, 'Conflict');
    const remaining = config.dailyLimitSeconds - usage.used(user);
    if (remaining <= 0) return reject(429, 'Daily Limit Reached');

    wss.handleUpgrade(req, socket, head, (client) => {
      activeByUser.set(user, client);
      const startedAt = Date.now();
      let lastActivity = Date.now();
      let closed = false;

      const upstreamUrl = new URL(config.upstream);
      upstreamUrl.searchParams.set('api_key', config.apiKey);
      upstreamUrl.searchParams.set('lang', 'ar');
      upstreamUrl.searchParams.set('audio_format', 'wav');
      const upstream = new WebSocket(upstreamUrl, {
        headers: { 'User-Agent': 'Mozilla/5.0 (Linux; Android 13) MajlisAlNour/1.0' },
        maxPayload: config.maxFrameBytes,
      });
      const pending = [];

      const finish = (code, reason) => {
        if (closed) return;
        closed = true;
        clearInterval(ticker);
        activeByUser.delete(user);
        usage.add(user, Math.ceil((Date.now() - startedAt) / 1000));
        try { upstream.close(); } catch (_) {}
        try { client.close(code, reason); } catch (_) {}
      };

      const ticker = setInterval(() => {
        const elapsed = (Date.now() - startedAt) / 1000;
        if (elapsed >= remaining) finish(1008, 'daily limit reached');
        else if (Date.now() - lastActivity > config.idleTimeoutMs) {
          finish(1001, 'idle timeout');
        }
      }, 1000);
      ticker.unref?.();

      upstream.on('open', () => {
        for (const [data, isBinary] of pending) upstream.send(data, { binary: isBinary });
        pending.length = 0;
      });
      upstream.on('message', (data, isBinary) => {
        lastActivity = Date.now();
        if (client.readyState === WebSocket.OPEN) client.send(data, { binary: isBinary });
      });
      upstream.on('close', (code) => finish(code >= 1000 && code < 5000 ? code : 1011, 'upstream closed'));
      upstream.on('error', () => finish(1011, 'upstream error'));

      client.on('message', (data, isBinary) => {
        lastActivity = Date.now();
        if (upstream.readyState === WebSocket.OPEN) upstream.send(data, { binary: isBinary });
        else if (upstream.readyState === WebSocket.CONNECTING) {
          if (pending.length >= 100) finish(1011, 'upstream too slow');
          else pending.push([data, isBinary]);
        }
      });
      client.on('close', () => finish(1000, 'client closed'));
      client.on('error', () => finish(1011, 'client error'));
      client.on('pong', () => { lastActivity = Date.now(); });
    });
  });

  return { server, usage, activeByUser };
}

if (require.main === module) {
  if (!CONFIG.apiKey) {
    console.error('NABR_API_KEY is not set — refusing to start. ' +
      'Set it in the host environment (never in code or chat).');
    process.exit(1);
  }
  const { server } = createServer();
  server.listen(CONFIG.port, () => {
    console.log(`majlis-al-nour-proxy listening on :${CONFIG.port} ` +
      `(daily limit ${CONFIG.dailyLimitSeconds / 60} min/user)`);
  });
}

module.exports = { createServer, UsageStore, CONFIG };
