-- Every accepted event. idempotency_key makes a retried POST a no-op.
CREATE TABLE IF NOT EXISTS events (
  id              BIGSERIAL PRIMARY KEY,
  idempotency_key TEXT NOT NULL UNIQUE,
  type            TEXT NOT NULL,
  payload         JSONB NOT NULL,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- Transactional outbox: written in the SAME transaction as the event,
-- so an event can never exist without a pending publish (and vice versa).
CREATE TABLE IF NOT EXISTS outbox (
  id           BIGSERIAL PRIMARY KEY,
  event_id     BIGINT NOT NULL REFERENCES events(id),
  published_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox (id) WHERE published_at IS NULL;

-- The side effect. UNIQUE(event_id) is what turns at-least-once delivery
-- into exactly-once effect: a redelivered message hits the constraint and is a no-op.
CREATE TABLE IF NOT EXISTS deliveries (
  event_id     BIGINT PRIMARY KEY REFERENCES events(id),
  attempts     INT NOT NULL,
  delivered_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- Every time a worker received a message, including redeliveries.
CREATE TABLE IF NOT EXISTS receipts (
  id          BIGSERIAL PRIMARY KEY,
  event_id    BIGINT NOT NULL,
  received_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- Messages that exhausted every retry.
CREATE TABLE IF NOT EXISTS dead_letters (
  event_id  BIGINT PRIMARY KEY REFERENCES events(id),
  reason    TEXT NOT NULL,
  dead_at   TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
