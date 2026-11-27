import { migrate, pool, transaction } from '../src/database';
import { WebhooksService } from '../src/webhooks.service';
import { BadRequestException } from '@nestjs/common';

describe('webhook reliability (PostgreSQL integration)', () => {
  const service = new WebhooksService();
  const ids: string[] = [];

  beforeAll(async () => { await migrate(); });
  afterEach(async () => {
    if (ids.length) {
      await pool.query('DELETE FROM processing_attempts WHERE event_id = ANY($1)', [ids]);
      await pool.query('DELETE FROM processed_orders WHERE event_id = ANY($1)', [ids]);
      await pool.query('DELETE FROM webhook_events WHERE event_id = ANY($1)', [ids]);
      ids.length = 0;
    }
  });
  afterAll(async () => { await pool.end(); });

  it('accepts simultaneous duplicate deliveries but retains one first-writer event', async () => {
    const eventId = `concurrent-${Date.now()}`;
    ids.push(eventId);
    const first = { eventId, type: 'order.created', data: { orderId: 'FIRST' } };
    const duplicate = { eventId, type: 'order.created', data: { orderId: 'LATER' } };
    await service.ingest(first);
    await Promise.all(Array.from({ length: 32 }, () => service.ingest(duplicate)));
    const result = await pool.query('SELECT count(*)::int AS n, min(payload->\'data\'->>\'orderId\') AS order_id FROM webhook_events WHERE event_id=$1', [eventId]);
    expect(result.rows[0]).toEqual({ n: 1, order_id: 'FIRST' });
  });

  it.each([
    ['null body', null],
    ['array body', []],
    ['empty event ID', { eventId: ' ', type: 'order.created', data: { orderId: 'ORD' } }],
    ['missing type', { eventId: 'invalid-1', data: { orderId: 'ORD' } }],
    ['array data', { eventId: 'invalid-2', type: 'order.created', data: [] }],
    ['null data', { eventId: 'invalid-3', type: 'order.created', data: null }],
  ])('rejects malformed webhook input: %s', async (_name, body) => {
    await expect(service.ingest(body)).rejects.toBeInstanceOf(BadRequestException);
  });

  it('keeps the processed order unique under competing completion transactions', async () => {
    const eventId = `atomic-${Date.now()}`;
    ids.push(eventId);
    await service.ingest({ eventId, type: 'order.created', data: { orderId: 'ORD-ATOMIC' } });
    await pool.query("UPDATE webhook_events SET status='processing', lease_owner='test' WHERE event_id=$1", [eventId]);
    await Promise.all(Array.from({ length: 12 }, () => transaction(async (client) => {
      await client.query('INSERT INTO processed_orders(order_id,event_id) VALUES($1,$2) ON CONFLICT(event_id) DO NOTHING', ['ORD-ATOMIC', eventId]);
      await client.query("UPDATE webhook_events SET status='succeeded' WHERE event_id=$1", [eventId]);
    })));
    const result = await pool.query('SELECT count(*)::int AS n FROM processed_orders WHERE event_id=$1', [eventId]);
    expect(result.rows[0].n).toBe(1);
  });

  it('rolls back the business row if the completion transaction crashes before commit', async () => {
    const eventId = `rollback-${Date.now()}`;
    ids.push(eventId);
    await service.ingest({ eventId, type: 'order.created', data: { orderId: 'ORD-ROLLBACK' } });

    await expect(transaction(async (client) => {
      await client.query('INSERT INTO processed_orders(order_id,event_id) VALUES($1,$2)', ['ORD-ROLLBACK', eventId]);
      throw new Error('simulated worker crash before commit');
    })).rejects.toThrow('simulated worker crash before commit');

    const result = await pool.query(`SELECT e.status, count(p.event_id)::int AS orders
      FROM webhook_events e LEFT JOIN processed_orders p ON p.event_id=e.event_id
      WHERE e.event_id=$1 GROUP BY e.status`, [eventId]);
    expect(result.rows[0]).toEqual({ status: 'pending', orders: 0 });
  });

  it('resets only the retry budget while preserving lifetime attempt numbering', async () => {
    const eventId = `manual-retry-${Date.now()}`;
    ids.push(eventId);
    await service.ingest({ eventId, type: 'order.created', data: { orderId: 'ORD-MANUAL' } });
    await pool.query(`UPDATE webhook_events SET status='failed', attempt_count=5,
      cycle_attempt_count=5, last_error='cap reached' WHERE event_id=$1`, [eventId]);

    await service.retry(eventId);
    const result = await pool.query(`SELECT status, attempt_count, cycle_attempt_count, retry_generation
      FROM webhook_events WHERE event_id=$1`, [eventId]);
    expect(result.rows[0]).toEqual({ status: 'pending', attempt_count: 5, cycle_attempt_count: 0, retry_generation: 1 });
  });

  it('serializes workers on a session lock for the same event', async () => {
    const eventId = `lock-${Date.now()}`;
    const firstWorker = await pool.connect();
    const secondWorker = await pool.connect();
    try {
      await firstWorker.query('SELECT pg_advisory_lock(hashtextextended($1, 0))', [eventId]);
      const blocked = await secondWorker.query('SELECT pg_try_advisory_lock(hashtextextended($1, 0)) AS acquired', [eventId]);
      expect(blocked.rows[0].acquired).toBe(false);

      await firstWorker.query('SELECT pg_advisory_unlock(hashtextextended($1, 0))', [eventId]);
      const recovered = await secondWorker.query('SELECT pg_try_advisory_lock(hashtextextended($1, 0)) AS acquired', [eventId]);
      expect(recovered.rows[0].acquired).toBe(true);
    } finally {
      await secondWorker.query('SELECT pg_advisory_unlock(hashtextextended($1, 0))', [eventId]).catch(() => undefined);
      firstWorker.release();
      secondWorker.release();
    }
  });
});
