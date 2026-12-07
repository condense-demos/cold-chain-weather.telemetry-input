// INPUT CONNECTOR #1 — TCP telemetry
// Connects to a telematics gateway that pushes newline-delimited JSON over TCP,
// validates each record, stamps lineage metadata and produces to Kafka.
import net from 'node:net';
import { env, envNum, log, enforceRetention, logProduced, LOG_EVENTS, kafka, ensureTopics, startHealth, onShutdown } from './common.js';
import pkg from '../package.json' with { type: 'json' };

const HOST = env('TCP_HOST', 'localhost');
const PORT = envNum('TCP_PORT', 9100);
const TOPIC = env('TOPIC_TELEMETRY', 'cw.telemetry.raw');
const FLUSH_MS = envNum('FLUSH_MS', 250);
const AUTH_TOKEN = env('TCP_AUTH_TOKEN', ''); // sent as the first line `AUTH <token>` if the gateway requires it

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
startHealth(() => ({ version: pkg.version, connected, received, rejected, produced }));
setInterval(flush, FLUSH_MS);
setInterval(() => log('info', 'stats', { received, rejected, produced }), 30000);
connect();
log('info', 'telemetry input started', { version: pkg.version, topic: TOPIC });
onShutdown(async () => { await flush(); await producer.disconnect(); });
