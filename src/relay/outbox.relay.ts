import { Injectable, Logger, OnApplicationBootstrap, OnModuleDestroy } from '@nestjs/common';
import * as amqp from 'amqplib';
import { config } from '../config';
import { DbService } from '../db/db.service';
import { assertTopology, EXCHANGE, QUEUE } from '../rabbit/topology';

/**
 * Moves outbox rows to RabbitMQ.
 *
 * Order matters: publish with publisher-confirms FIRST, mark published SECOND.
 * Crash between the two → the row is published again on restart. That is a
 * duplicate, never a loss, and duplicates are absorbed by the worker's
 * UNIQUE(event_id). FOR UPDATE SKIP LOCKED lets several relays run safely.
 */
@Injectable()
export class OutboxRelay implements OnApplicationBootstrap, OnModuleDestroy {
  private readonly log = new Logger('relay');
  private conn?: amqp.ChannelModel;
  private ch?: amqp.ConfirmChannel;
  private running = true;

  constructor(private readonly db: DbService) {}

  async onApplicationBootstrap() {
    this.conn = await amqp.connect(config.amqpUrl);
    this.conn.on('close', () => this.die('broker connection closed'));
    this.conn.on('error', () => undefined);
    this.ch = await this.conn.createConfirmChannel();
    await assertTopology(this.ch);
    void this.loop();
  }

  private die(why: string): never {
    // Let the supervisor (systemd / k8s / the chaos harness) restart us cleanly.
    this.log.error(`${why}; exiting for restart`);
    process.exit(1);
  }

  private async loop() {
    while (this.running) {
      const n = await this.tick().catch((e) => this.die(String(e)));
      if (n === 0) await new Promise((r) => setTimeout(r, 50));
    }
  }

  /** Publish one batch. Returns how many rows it moved. */
  async tick(): Promise<number> {
    return this.db.tx(async (c) => {
      const rows = await c.query<{ id: string; event_id: string }>(
        `SELECT id, event_id FROM outbox WHERE published_at IS NULL
          ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`,
        [config.relayBatch],
      );
      if (rows.rowCount === 0) return 0;
      for (const r of rows.rows) {
        this.ch!.publish(EXCHANGE, QUEUE, Buffer.from(JSON.stringify({ eventId: Number(r.event_id) })), {
          persistent: true,
          messageId: r.event_id,
          headers: { 'x-attempt': 0 },
        });
      }
      await this.ch!.waitForConfirms(); // broker has them on disk
      await c.query('UPDATE outbox SET published_at = clock_timestamp() WHERE id = ANY($1::bigint[])', [
        rows.rows.map((r) => r.id),
      ]);
      return rows.rowCount ?? 0;
    });
  }

  async onModuleDestroy() {
    this.running = false;
    await this.conn?.close().catch(() => undefined);
  }
}
