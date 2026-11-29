import { Injectable, Logger, OnApplicationBootstrap } from '@nestjs/common';
import * as amqp from 'amqplib';
import { config } from '../config';
import { DbService } from '../db/db.service';
import { assertTopology, nextHop, QUEUE } from '../rabbit/topology';

/**
 * Consumes deliveries. Contract: at-least-once in, exactly-once effect out.
 *
 *  1. record the receipt (so redeliveries are visible, not hidden)
 *  2. do the side effect: INSERT ... ON CONFLICT DO NOTHING on deliveries(event_id)
 *  3. ack ONLY after the transaction commits
 *
 * Crash before the ack → RabbitMQ redelivers → step 2 is a no-op. Nothing is lost,
 * nothing is done twice. A failure goes to a TTL retry queue, then the DLQ.
 */
@Injectable()
export class DeliveryWorker implements OnApplicationBootstrap {
  private readonly log = new Logger('worker');
  private ch?: amqp.ConfirmChannel;

  constructor(private readonly db: DbService) {}

  async onApplicationBootstrap() {
    const conn = await amqp.connect(config.amqpUrl);
    conn.on('close', () => {
      this.log.error('broker connection closed; exiting for restart');
      process.exit(1);
    });
    conn.on('error', () => undefined);
    this.ch = await conn.createConfirmChannel();
    await assertTopology(this.ch);
    await this.ch.prefetch(config.prefetch);
    await this.ch.consume(QUEUE, (m) => m && void this.handle(m));
    this.log.log(`consuming ${QUEUE} (prefetch ${config.prefetch}, failRate ${config.failRate})`);
  }

  async handle(m: amqp.ConsumeMessage) {
    const ch = this.ch!;
    const { eventId } = JSON.parse(m.content.toString()) as { eventId: number };
    const attempt = Number(m.properties.headers?.['x-attempt'] ?? 0);
    try {
      await this.deliver(eventId, attempt);
      ch.ack(m);
    } catch (err) {
      const hop = nextHop(attempt);
      try {
        if (hop.dead) {
          await this.db.pool.query(
            'INSERT INTO dead_letters (event_id, reason) VALUES ($1, $2) ON CONFLICT DO NOTHING',
            [eventId, String(err).slice(0, 500)],
          );
        }
        ch.sendToQueue(hop.queue, m.content, { persistent: true, headers: { 'x-attempt': attempt + 1 } });
        await ch.waitForConfirms(); // the retry copy is safe before we drop the original
        ch.ack(m);
      } catch {
        ch.nack(m, false, true); // couldn't park it: put it back
      }
    }
  }

  /** The side effect. Swap the body for a real webhook call; keep the UNIQUE guard. */
  async deliver(eventId: number, attempt: number): Promise<void> {
    await this.db.tx(async (c) => {
      await c.query('INSERT INTO receipts (event_id) VALUES ($1)', [eventId]);
      if (Math.random() < config.failRate) throw new Error(`simulated downstream 503 (attempt ${attempt})`);
      await c.query(
        'INSERT INTO deliveries (event_id, attempts) VALUES ($1, $2) ON CONFLICT (event_id) DO NOTHING',
        [eventId, attempt + 1],
      );
    });
  }
}
