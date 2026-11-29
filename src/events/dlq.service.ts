import { Injectable } from '@nestjs/common';
import { DbService } from '../db/db.service';

@Injectable()
export class DlqService {
  constructor(private readonly db: DbService) {}

  /** Re-queue every dead event through the outbox: the relay republishes it on its next tick. */
  async replayAll(): Promise<{ replayed: number }> {
    return this.db.tx(async (c) => {
      const dead = await c.query<{ event_id: string }>('DELETE FROM dead_letters RETURNING event_id');
      for (const r of dead.rows) await c.query('INSERT INTO outbox (event_id) VALUES ($1)', [r.event_id]);
      return { replayed: dead.rowCount ?? 0 };
    });
  }
}
