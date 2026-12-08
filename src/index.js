// INPUT CONNECTOR #1 — TCP telemetry
// Receives newline-delimited JSON telemetry over TCP, validates each record, stamps lineage metadata and produces to Kafka.
// Two modes (TCP_MODE):
//   listen (default for push sources) : this connector exposes a TCP port; the telematics source connects in and pushes.
//   client                            : this connector dials out to a gateway that streams to whoever connects.
import net from 'node:net';
import { env, envNum, envBool, log, enforceRetention, logProduced, LOG_EVENTS, kafka, ensureTopics, startHealth, onShutdown } from './common.js';
import pkg from '../package.json' with { type: 'json' };

const HOST = env('TCP_HOST', 'localhost');
const PORT = envNum('TCP_PORT', 9100);
const TOPIC = env('TOPIC_TELEMETRY', 'cw.telemetry.raw');
const FLUSH_MS = envNum('FLUSH_MS', 250);
const AUTH_TOKEN = env('TCP_AUTH_TOKEN', ''); // client mode: sent as first line `AUTH <token>`. listen mode: required from every pushing source.
const MODE = env('TCP_MODE', 'client'); // client | listen
// Condense's TCP toggle injects the locked variable tcpPortNumber; LISTEN_PORT overrides it for local runs.
const LISTEN_PORT = envNum('LISTEN_PORT', env('tcpPortNumber', 9100));

const k = kafka('cw-telemetry-input');
const producer = k.producer();
let buffer = [];
let received = 0, rejected = 0, produced = 0, connected = false;

function valid(r) {
  return r && typeof r.vehicleId === 'string' && Number.isFinite(r.lat) && Number.isFinite(r.lon) && Number.isFinite(r.speedKmh) && r.ts;
}

function handleLine(line) {
  if (!line.trim()) return;
  received++;
  let r;
  try { r = JSON.parse(line); } catch { rejected++; return; }
  if (!valid(r)) { rejected++; return; }
  if (LOG_EVENTS && received % 25 === 1) log('info', 'RECEIVED from TCP (sample every 25th)', { vehicleId: r.vehicleId, ts: r.ts, speedKmh: r.speedKmh, cargoTempC: r.cargoTempC, lat: r.lat, lon: r.lon });
  r._meta = { producer: pkg.name, version: pkg.version, ingestedAt: new Date().toISOString() };
  buffer.push({ key: r.vehicleId, value: JSON.stringify(r) });
}

async function flush() {
  if (!buffer.length) return;
  const batch = buffer; buffer = [];
  try {
    const acks = await producer.send({ topic: TOPIC, messages: batch });
    produced += batch.length;
    logProduced(TOPIC, acks, batch.length, { vehicles: [...new Set(batch.map((m) => m.key))].join(',') });
  } catch (e) {
    log('error', 'produce failed, re-queueing', { err: String(e), n: batch.length });
    buffer = batch.concat(buffer).slice(-5000);
  }
}

function serve() {
  const server = net.createServer((sock) => {
    const peer = `${sock.remoteAddress}:${sock.remotePort}`;
    let pending = '';
    let authed = !AUTH_TOKEN;
    const timer = AUTH_TOKEN ? setTimeout(() => { log('warn', 'auth timeout, dropping source', { peer }); sock.destroy(); }, 5000) : null;
    sock.setEncoding('utf8');
    if (authed) { connected++; log('info', 'source connected', { peer, sources: connected }); }
    sock.on('data', (chunk) => {
      pending += chunk;
      let i;
      while ((i = pending.indexOf('\n')) >= 0) {
        const line = pending.slice(0, i); pending = pending.slice(i + 1);
        if (!authed) {
          if (line.trim() === `AUTH ${AUTH_TOKEN}`) { authed = true; clearTimeout(timer); connected++; log('info', 'source connected and authenticated', { peer, sources: connected }); }
          else { log('warn', 'bad auth token, dropping source', { peer }); sock.destroy(); return; }
        } else handleLine(line);
      }
    });
    sock.on('error', (e) => log('warn', 'source socket error', { peer, err: e.code || String(e) }));
    sock.on('close', () => { clearTimeout(timer); if (authed) { connected = Math.max(0, connected - 1); log('info', 'source disconnected', { peer, sources: connected }); } });
  });
  server.listen(LISTEN_PORT, () => log('info', 'TCP listener open, waiting for telemetry sources to push', { port: LISTEN_PORT, auth: !!AUTH_TOKEN }));
}

function connect() {
  const sock = net.connect({ host: HOST, port: PORT });
  let pending = '';
  sock.setEncoding('utf8');
  sock.on('connect', () => {
    connected = true;
    if (AUTH_TOKEN) sock.write(`AUTH ${AUTH_TOKEN}\n`);
    log('info', 'tcp connected to external telemetry source', { HOST, PORT, auth: !!AUTH_TOKEN });
  });
  sock.on('data', (chunk) => {
    pending += chunk;
    let i;
    while ((i = pending.indexOf('\n')) >= 0) { handleLine(pending.slice(0, i)); pending = pending.slice(i + 1); }
  });
  const retry = () => { if (connected) log('warn', 'tcp disconnected, retrying'); connected = false; setTimeout(connect, 2000); };
  sock.on('error', (e) => log('warn', 'tcp error', { err: e.code || String(e) }));
  sock.on('close', retry);
}

await ensureTopics(k, [TOPIC]);
enforceRetention(k, [TOPIC]);
await producer.connect();
// HTTP ingest on the health/HTTP port: POST NDJSON or a JSON array. Use when only an HTTPS ingress path is available.
const httpIngest = (text) => {
  const t = text.trim();
  const lines = t.startsWith('[') ? JSON.parse(t).map((r) => JSON.stringify(r)) : t.split('\n');
  const before = received;
  for (const l of lines) handleLine(l);
  if (LOG_EVENTS) log('info', 'RECEIVED via HTTP ingest', { records: received - before, vehicles: [...new Set(lines.map((l) => { try { return JSON.parse(l).vehicleId; } catch { return null; } }).filter(Boolean))].join(',') });
  return received - before;
};
startHealth(() => ({ version: pkg.version, mode: MODE, connected, received, rejected, produced }), envBool('HTTP_INGEST', true) ? httpIngest : null);
setInterval(flush, FLUSH_MS);
setInterval(() => log('info', 'stats', { received, rejected, produced }), 30000);
if (MODE === 'listen') serve(); else connect();
log('info', 'telemetry input started', { version: pkg.version, topic: TOPIC, mode: MODE });
onShutdown(async () => { await flush(); await producer.disconnect(); });
