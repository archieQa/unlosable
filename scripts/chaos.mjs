#!/usr/bin/env node
// Chaos test: N events in, workers killed mid-run, the relay killed, the broker restarted.
// Pass = every accepted event delivered exactly once (or parked in the DLQ), none lost.
//
//   EVENTS=100000 node scripts/chaos.mjs
//   BROKER_RESTART="brew services restart rabbitmq" (local) | "docker restart rabbit" (CI)
import { spawn, execSync } from 'node:child_process';
import { writeFileSync, mkdirSync } from 'node:fs';
import pg from 'pg';

const N = Number(process.env.EVENTS ?? 20000);
const KILLS = Number(process.env.KILLS ?? 5);
const WORKERS = Number(process.env.WORKERS ?? 3);
const DUP_RATE = 0.02; // share of POSTs deliberately sent twice (client retries)
const PORT = Number(process.env.PORT ?? 3077);
const DB = process.env.DATABASE_URL ?? 'postgres://localhost:5432/unlosable';
const RESTART = process.env.BROKER_RESTART ?? '';
const env = { ...process.env, PORT: String(PORT), DATABASE_URL: DB, FAIL_RATE: process.env.FAIL_RATE ?? '0.05', RETRY_DELAYS: '200,1000,3000' };

const procs = {};
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);
function start(name, role) {
  const p = spawn('node', ['dist/main.js'], { env: { ...env, ROLE: role }, stdio: ['ignore', 'ignore', 'pipe'] });
  p.stderr.on('data', () => {});
  p.on('exit', () => { if (procs[name] === p && !stopping) setTimeout(() => start(name, role), 300); }); // supervisor
  procs[name] = p;
}
let stopping = false;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const db = new pg.Client({ connectionString: DB });
await db.connect();
await db.query('DROP TABLE IF EXISTS receipts, dead_letters, deliveries, outbox, events CASCADE');

start('api', 'api');
for (let t = 0; t < 100; t++) { try { await fetch(`http://localhost:${PORT}/health`); break; } catch { await sleep(200); } }
start('relay', 'relay');
for (let i = 0; i < WORKERS; i++) start(`worker${i}`, 'worker');

// ---- load
const t0 = Date.now();
let sent = 0, dups = 0, errors = 0;
async function post(i) {
  const key = `evt-${i}`;
  const body = JSON.stringify({ type: 'order.paid', payload: { order: i, amount: (i % 97) + 1 } });
  for (let tries = 0; tries < 5; tries++) {
    try {
      const r = await fetch(`http://localhost:${PORT}/events`, { method: 'POST', body, headers: { 'content-type': 'application/json', 'idempotency-key': key } });
      if (r.status === 202 || r.status === 200) { sent++; return; }
    } catch {}
    await sleep(100);
  }
  errors++;
}
const chaos = (async () => {
  const gap = Math.max(1500, (N / 1000) * 400);
  for (let k = 0; k < KILLS; k++) {
    await sleep(gap);
    const w = `worker${k % WORKERS}`;
    log(`☠ SIGKILL ${w}`); procs[w].kill('SIGKILL');
    if (k === 1) { log('☠ SIGKILL relay'); procs.relay.kill('SIGKILL'); }
    if (k === 2 && RESTART) { log(`☠ broker restart: ${RESTART}`); try { execSync(RESTART, { stdio: 'ignore' }); } catch {} }
  }
})();
const C = 64; let next = 0;
await Promise.all(Array.from({ length: C }, async () => {
  while (next < N) {
    const i = next++;
    await post(i);
    if (Math.random() < DUP_RATE) { dups++; await post(i); sent--; } // client retry of the same key
  }
}));
const ingestS = (Date.now() - t0) / 1000;
log(`ingested ${sent} unique events (+${dups} duplicate POSTs) in ${ingestS.toFixed(1)}s, ${errors} failed POSTs`);
await chaos;

// ---- drain
let s;
for (let t = 0; t < 600; t++) {
  s = (await db.query(`SELECT (SELECT count(*) FROM events)::int a, (SELECT count(*) FROM deliveries)::int d,
        (SELECT count(*) FROM dead_letters)::int x, (SELECT count(*) FROM receipts)::int r,
        (SELECT count(*) FROM outbox WHERE published_at IS NULL)::int u`)).rows[0];
  if (s.d + s.x >= s.a && s.u === 0) break;
  if (t % 10 === 0) log(`draining: delivered ${s.d}/${s.a}, dead ${s.x}, unpublished ${s.u}`);
  await sleep(1000);
}
const lat = (await db.query(`SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY ms) p50, percentile_cont(0.95) WITHIN GROUP (ORDER BY ms) p95,
   percentile_cont(0.99) WITHIN GROUP (ORDER BY ms) p99 FROM (SELECT extract(epoch FROM d.delivered_at - e.created_at)*1000 ms FROM deliveries d JOIN events e ON e.id=d.event_id) x`)).rows[0];
const retried = (await db.query('SELECT count(*)::int n FROM deliveries WHERE attempts > 1')).rows[0].n;
// Measured, not assumed: an event whose effect exists twice would show up here.
const dupEffects = (await db.query('SELECT count(*)::int n FROM (SELECT event_id FROM deliveries GROUP BY event_id HAVING count(*) > 1) x')).rows[0].n;
const unknown = (await db.query('SELECT count(*)::int n FROM deliveries d LEFT JOIN events e ON e.id = d.event_id WHERE e.id IS NULL')).rows[0].n;
stopping = true; Object.values(procs).forEach((p) => p.kill('SIGTERM'));
await db.end();

const result = {
  events_posted: N, duplicate_posts: dups, accepted: s.a, delivered: s.d, dead_lettered: s.x,
  lost: s.a - s.d - s.x, duplicate_effects: dupEffects, phantom_deliveries: unknown,
  redeliveries_absorbed: s.r - s.d, delivered_after_retry: retried,
  workers_killed: KILLS, relay_killed: KILLS > 1, broker_restarted: Boolean(RESTART),
  failure_rate: Number(env.FAIL_RATE), ingest_rate_per_s: Math.round(N / ingestS),
  p50_ms: Math.round(lat.p50), p95_ms: Math.round(lat.p95), p99_ms: Math.round(lat.p99),
  ran_at: new Date().toISOString(),
};
mkdirSync('results', { recursive: true });
writeFileSync(`results/chaos-${N}.json`, JSON.stringify(result, null, 2));
console.log(result);
const ok = result.lost === 0 && result.accepted === N && dupEffects === 0 && unknown === 0;
console.log(ok ? `PASS: 0 lost of ${N}` : 'FAIL');
process.exit(ok ? 0 : 1);
