# Security

## Threat model (what can go wrong, and what stops it)
| Threat | Where | Mitigation |
|---|---|---|
| Replayed / duplicated requests create duplicate side effects | `POST /events` | `Idempotency-Key` required, `UNIQUE` in Postgres; effect table keyed by `event_id` |
| SQL injection | every query | parameterised queries only (`$1…`), no string-built SQL |
| Oversized or malformed input | API | key length capped (≤200), `type` validated, JSON body via Nest's parser |
| Poison message loops forever | worker | bounded retries (TTL queues) → DLQ; replay is an explicit, authenticated-by-deployment admin action |
| Broker or DB credentials leak | config | read from env (`DATABASE_URL`, `AMQP_URL`); nothing in source; secret scan in CI |
| Message loss under crash | relay/worker | outbox + publisher confirms + ack-after-commit; proven by the chaos test |

**Not in scope yet (said plainly):** no authentication on the API (it's meant to sit behind a gateway), no rate limiting, no TLS termination. Those belong to the deployment.

## Checks
- `npm audit --omit=dev`: **0 vulnerabilities** (2026-11-29). Runs in CI, fails on high/critical.
- `gitleaks`: full git history scanned, **no leaks**. Runs in CI on every push.

Report a vulnerability: open a private security advisory on this repo.
