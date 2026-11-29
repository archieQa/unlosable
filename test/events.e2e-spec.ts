import { INestApplication } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import request from 'supertest';
import { ApiModule } from '../src/app.module';
import { DbService } from '../src/db/db.service';

describe('POST /events (e2e, real Postgres)', () => {
  let app: INestApplication;
  let db: DbService;

  beforeAll(async () => {
    const mod = await Test.createTestingModule({ imports: [ApiModule] }).compile();
    app = mod.createNestApplication();
    db = app.get(DbService);
    await db.pool.query('DROP TABLE IF EXISTS receipts, dead_letters, deliveries, outbox, events CASCADE');
    await db.migrate();
    await app.init();
  });
  afterAll(() => app.close());

  it('accepts an event and writes exactly one outbox row with it', async () => {
    const r = await request(app.getHttpServer()).post('/events').set('Idempotency-Key', 'k-1')
      .send({ type: 'order.paid', payload: { order: 1 } }).expect(202);
    expect(r.body).toEqual({ id: expect.any(Number), duplicate: false });
    const o = await db.pool.query('SELECT count(*)::int n FROM outbox WHERE event_id = $1', [r.body.id]);
    expect(o.rows[0].n).toBe(1);
  });

  it('a retried POST with the same key returns the original event, no new outbox row', async () => {
    const a = await request(app.getHttpServer()).post('/events').set('Idempotency-Key', 'k-2').send({ type: 't' }).expect(202);
    const b = await request(app.getHttpServer()).post('/events').set('Idempotency-Key', 'k-2').send({ type: 't' }).expect(200);
    expect(b.body).toEqual({ id: a.body.id, duplicate: true });
    const o = await db.pool.query('SELECT count(*)::int n FROM outbox WHERE event_id = $1', [a.body.id]);
    expect(o.rows[0].n).toBe(1);
  });

  it('50 concurrent POSTs with one key create one event', async () => {
    const server = app.getHttpServer();
    const rs = await Promise.all(Array.from({ length: 50 }, () =>
      request(server).post('/events').set('Idempotency-Key', 'k-race').send({ type: 't' })));
    expect(new Set(rs.map((r) => r.body.id)).size).toBe(1);
    expect(rs.filter((r) => r.status === 202)).toHaveLength(1);
  });

  it('rejects a missing Idempotency-Key and a missing type', async () => {
    await request(app.getHttpServer()).post('/events').send({ type: 't' }).expect(400);
    await request(app.getHttpServer()).post('/events').set('Idempotency-Key', 'k-3').send({}).expect(400);
  });

  it('DLQ replay moves dead events back into the outbox', async () => {
    const a = await request(app.getHttpServer()).post('/events').set('Idempotency-Key', 'k-dead').send({ type: 't' });
    await db.pool.query("INSERT INTO dead_letters (event_id, reason) VALUES ($1, 'test')", [a.body.id]);
    const r = await request(app.getHttpServer()).post('/dlq/replay').expect(200);
    expect(r.body.replayed).toBe(1);
    const o = await db.pool.query('SELECT count(*)::int n FROM outbox WHERE event_id = $1', [a.body.id]);
    expect(o.rows[0].n).toBe(2);
  });
});
