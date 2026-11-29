export const config = {
  port: Number(process.env.PORT ?? 3000),
  databaseUrl: process.env.DATABASE_URL ?? 'postgres://localhost:5432/unlosable',
  amqpUrl: process.env.AMQP_URL ?? 'amqp://localhost',
  /** worker: chance a delivery attempt fails (chaos / demo) */
  failRate: Number(process.env.FAIL_RATE ?? 0),
  /** retry delays in ms; after the last one a message goes to the DLQ */
  retryDelays: (process.env.RETRY_DELAYS ?? '1000,5000,25000').split(',').map(Number),
  prefetch: Number(process.env.PREFETCH ?? 50),
  relayBatch: Number(process.env.RELAY_BATCH ?? 500),
};
