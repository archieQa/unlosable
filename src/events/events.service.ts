import { Injectable } from '@nestjs/common';
import { DbService } from '../db/db.service';

export interface Accepted {
  id: number;
  duplicate: boolean;
}

@Injectable()
export class EventsService {
  constructor(private readonly db: DbService) {}

  /**
   * Event + outbox row in ONE transaction. Either both exist or neither does,
   * so "accepted but never published" is impossible by construction.
   * A repeated Idempotency-Key returns the original event instead of a new one.
   */
  async accept(key: string, type: string, payload: unknown): Promise<Accepted> {
    return this.db.tx(async (c) => {
      const ins = await c.query<{ id: string }>(
        `INSERT INTO events (idempotency_key, type, payload) VALUES ($1, $2, $3)
         ON CONFLICT (idempotency_key) DO NOTHING RETURNING id`,
        [key, type, JSON.stringify(payload)],
      );
      if (ins.rowCount === 0) {
        const old = await c.query<{ id: string }>('SELECT id FROM events WHERE idempotency_key = $1', [key]);
        return { id: Number(old.rows[0].id), duplicate: true };
      }
      const id = Number(ins.rows[0].id);
      await c.query('INSERT INTO outbox (event_id) VALUES ($1)', [id]);
      return { id, duplicate: false };
    });
  }

  async get(id: number) {
    const r = await this.db.pool.query(
      `SELECT e.id, e.type, e.payload, e.created_at,
              d.delivered_at, d.attempts, dl.reason AS dead_reason
         FROM events e
         LEFT JOIN deliveries d ON d.event_id = e.id
         LEFT JOIN dead_letters dl ON dl.event_id = e.id
        WHERE e.id = $1`,
      [id],
    );
    const row = r.rows[0];
    if (!row) return null;
    return { ...row, status: row.delivered_at ? 'delivered' : row.dead_reason ? 'dead' : 'pending' };
  }

  async stats() {
    const r = await this.db.pool.query(`
      SELECT (SELECT count(*) FROM events)                              AS accepted,
             (SELECT count(*) FROM outbox WHERE published_at IS NULL)   AS unpublished,
             (SELECT count(*) FROM deliveries)                          AS delivered,
             (SELECT count(*) FROM dead_letters)                        AS dead,
             (SELECT count(*) FROM receipts)                            AS receipts,
             (SELECT percentile_cont(0.5)  WITHIN GROUP (ORDER BY extract(epoch FROM d.delivered_at - e.created_at) * 1000)
                FROM deliveries d JOIN events e ON e.id = d.event_id)   AS p50_ms,
             (SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM d.delivered_at - e.created_at) * 1000)
                FROM deliveries d JOIN events e ON e.id = d.event_id)   AS p95_ms`);
    const s = r.rows[0];
    const n = (v: unknown) => (v === null ? 0 : Math.round(Number(v)));
    const ms = (v: unknown) => (v === null ? null : Math.round(Number(v)));
    return {
      accepted: n(s.accepted), unpublished: n(s.unpublished), delivered: n(s.delivered), dead: n(s.dead),
      receipts: n(s.receipts), redeliveries_absorbed: n(s.receipts) - n(s.delivered),
      in_flight: n(s.accepted) - n(s.delivered) - n(s.dead), p50_ms: ms(s.p50_ms), p95_ms: ms(s.p95_ms),
    };
  }
}
