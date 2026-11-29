import type { Channel } from 'amqplib';
import { config } from '../config';

export const EXCHANGE = 'events';
export const QUEUE = 'deliveries';
export const DLQ = 'deliveries.dlq';
export const retryQueue = (i: number) => `deliveries.retry.${i}`;

/**
 * deliveries ──fail──▶ deliveries.retry.0 (TTL 1s) ──expires──▶ events exchange ──▶ deliveries
 *                      deliveries.retry.1 (TTL 5s)  …
 *            ──out of retries──▶ deliveries.dlq
 * Retry delay comes from per-queue TTL + dead-lettering, so no timers live in a worker
 * that might crash: the broker holds the wait.
 */
export async function assertTopology(ch: Channel): Promise<void> {
  await ch.assertExchange(EXCHANGE, 'direct', { durable: true });
  await ch.assertQueue(QUEUE, { durable: true, arguments: { 'x-queue-type': 'quorum' } });
  await ch.bindQueue(QUEUE, EXCHANGE, QUEUE);
  for (const [i, ttl] of config.retryDelays.entries()) {
    await ch.assertQueue(retryQueue(i), {
      durable: true,
      arguments: {
        'x-message-ttl': ttl,
        'x-dead-letter-exchange': EXCHANGE,
        'x-dead-letter-routing-key': QUEUE,
      },
    });
  }
  await ch.assertQueue(DLQ, { durable: true });
}

/** Pure decision: where does a message go after its Nth failed attempt? */
export function nextHop(attempt: number, delays = config.retryDelays): { queue: string; dead: boolean } {
  return attempt < delays.length
    ? { queue: retryQueue(attempt), dead: false }
    : { queue: DLQ, dead: true };
}
