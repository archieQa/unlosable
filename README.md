<div align="center">

# Unlosable

**An event relay that doesn't lose messages, even when you kill it.**<br>
NestJS · RabbitMQ (quorum queues) · PostgreSQL · transactional outbox · idempotent consumers · chaos-tested in CI

[![ci](https://github.com/archieQa/unlosable/actions/workflows/ci.yml/badge.svg)](../../actions)

</div>

> **The number:** 20,000 events posted while **5 workers were SIGKILLed, the relay was SIGKILLed and RabbitMQ was restarted mid-run**, and **5% of every delivery attempt failed on purpose**.
> **0 lost · 0 duplicate side effects · 992 delivered after a retry · p95 212 ms end-to-end.**
> Measured by [`scripts/chaos.mjs`](scripts/chaos.mjs), not claimed. CI re-runs it (20k events, broker restarted) on every push.

---

## The problem

Webhooks, payments, order events: "we sent it" and "they got it" are different claims. The usual bugs:

| Failure | What usually happens | What Unlosable does |
|---|---|---|
| API commits to the DB, crashes before publishing | event exists, nobody hears about it | **transactional outbox**: event + outbox row in one transaction |
| Publisher sends, broker crashes before writing | message vanishes | **publisher confirms** + **quorum queues**; outbox row only marked sent after the broker confirms |
| Relay crashes between publish and "mark sent" | — | republished on restart → a **duplicate, never a loss** |
| Worker crashes mid-delivery | message lost if acked early | **ack only after the DB commit** → RabbitMQ redelivers |
| Redelivery or duplicate publish | side effect happens twice | **`PRIMARY KEY (event_id)`** on the effect → second time is a no-op |
| Client retries a POST | two events | **`Idempotency-Key`** header, `UNIQUE` in Postgres (tested with 50 concurrent identical POSTs) |
| Downstream is down | hot retry loop, or dropped | **TTL retry queues** (1s → 5s → 25s) via dead-lettering, then a **DLQ** + replay endpoint |

## Architecture

```mermaid
flowchart LR
    C[Client] -- "POST /events<br/>Idempotency-Key" --> API
    subgraph PG [PostgreSQL]
      E[(events)]
      O[(outbox)]
      D[(deliveries<br/>PK event_id)]
      X[(dead_letters)]
    end
    API -- "one transaction" --> E & O
    R[Outbox relay<br/>FOR UPDATE SKIP LOCKED] -- reads --> O
    R -- "publish + confirm" --> Q[[deliveries<br/>quorum queue]]
    Q --> W[Workers ×N<br/>prefetch 50]
    W -- "effect, then ack" --> D
    W -- fail --> RQ[[retry.0 · 1s<br/>retry.1 · 5s<br/>retry.2 · 25s]]
    RQ -- "TTL expires →<br/>dead-letter back" --> Q
    W -- out of retries --> DLQ[[deliveries.dlq]] & X
    X -- "POST /dlq/replay" --> O
```

One codebase, three roles (`ROLE=api | relay | worker`), each a NestJS module. Retry delays live in the **broker** (per-queue TTL + dead-lettering), so no timer sits inside a process that might die.

## The chaos test

[`scripts/chaos.mjs`](scripts/chaos.mjs) is a tiny supervisor + load generator:

1. Starts the API, the relay and N workers as real processes.
2. Fires events at 64 concurrent connections; **2% of POSTs are sent twice** with the same key (client retries).
3. While that runs: `SIGKILL`s a worker every few seconds, `SIGKILL`s the relay once, restarts RabbitMQ once.
4. Workers fail **5% of delivery attempts** on purpose, so the retry queues are exercised.
5. Waits for the system to drain, then checks Postgres directly:
   - `lost` = accepted − delivered − dead-lettered → must be **0**
   - `duplicate_effects` = events with more than one effect → must be **0**
   - `phantom_deliveries` = effects for events that were never accepted → must be **0**

Latest local run (2026-11-29, MacBook M2 Pro):

```json
{
  "events_posted": 20000,
  "duplicate_posts": 401,
  "accepted": 20000,
  "delivered": 20000,
  "dead_lettered": 0,
  "lost": 0,
  "duplicate_effects": 0,
  "phantom_deliveries": 0,
  "redeliveries_absorbed": 0,
  "delivered_after_retry": 992,
  "workers_killed": 5,
  "relay_killed": true,
  "broker_restarted": true,
  "failure_rate": 0.05,
  "ingest_rate_per_s": 3696,
  "p50_ms": 9,
  "p95_ms": 212,
  "p99_ms": 228,
  "ran_at": "2026-11-29T15:34:57.573Z"
}
```

## API

| Method | Path | |
|---|---|---|
| `POST` | `/events` | `Idempotency-Key` header required. `202` new, `200` duplicate (returns the original id) |
| `GET` | `/events/:id` | status: `pending` · `delivered` · `dead`, attempts, timestamps |
| `GET` | `/stats` | accepted, delivered, dead, in-flight, redeliveries absorbed, p50/p95 latency |
| `POST` | `/dlq/replay` | moves every dead event back through the outbox |
| `GET` | `/health` | |

## Run it

```bash
docker compose up -d                      # Postgres + RabbitMQ
npm ci --legacy-peer-deps && npm run build
ROLE=api    node dist/main.js &            # :3000
ROLE=relay  node dist/main.js &
ROLE=worker node dist/main.js &
curl -X POST localhost:3000/events -H 'Idempotency-Key: order-42' \
     -H 'content-type: application/json' -d '{"type":"order.paid","payload":{"order":42}}'

npx jest src                               # unit: retry policy
npx jest --config test/jest-e2e.json       # e2e on real Postgres: idempotency, races, DLQ replay
EVENTS=20000 BROKER_RESTART="docker restart rabbit" node scripts/chaos.mjs   # the number above
```

## What I'd add next
- A real HTTP webhook target with signed payloads (HMAC) and per-endpoint circuit breakers.
- Outbox cleanup / partitioning once published rows age out.
- OpenTelemetry traces across API → relay → worker.

---
Built by **Luars Qamo**, AI-first with Claude Code, then reviewed, broken on purpose and measured.
