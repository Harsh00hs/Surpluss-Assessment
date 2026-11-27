import { Pool, PoolClient } from 'pg';

export const pool = new Pool({ connectionString: process.env.DATABASE_URL ?? 'postgres://webhooks:webhooks@localhost:5432/webhooks' });

export async function migrate(): Promise<void> {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS webhook_events (
      event_id text PRIMARY KEY,
      event_type text NOT NULL,
      payload jsonb NOT NULL,
      status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','processing','succeeded','failed')),
      received_at timestamptz NOT NULL DEFAULT now(),
      available_at timestamptz NOT NULL DEFAULT now(),
      lease_owner text,
      lease_until timestamptz,
      attempt_count integer NOT NULL DEFAULT 0,
      cycle_attempt_count integer NOT NULL DEFAULT 0,
      retry_generation integer NOT NULL DEFAULT 0,
      last_error text,
      updated_at timestamptz NOT NULL DEFAULT now()
    );
    CREATE INDEX IF NOT EXISTS webhook_events_ready_idx ON webhook_events (available_at, received_at)
      WHERE status IN ('pending','processing');
    CREATE TABLE IF NOT EXISTS processing_attempts (
      id bigserial PRIMARY KEY,
      event_id text NOT NULL REFERENCES webhook_events(event_id),
      attempt_number integer NOT NULL,
      worker_id text NOT NULL,
      started_at timestamptz NOT NULL DEFAULT now(),
      finished_at timestamptz,
      result text NOT NULL DEFAULT 'running' CHECK (result IN ('running','succeeded','retrying','failed','abandoned')),
      error text,
      UNIQUE(event_id, attempt_number)
    );
    CREATE INDEX IF NOT EXISTS processing_attempts_event_idx ON processing_attempts(event_id, attempt_number);
    CREATE TABLE IF NOT EXISTS processed_orders (
      order_id text NOT NULL,
      event_id text PRIMARY KEY REFERENCES webhook_events(event_id),
      processed_at timestamptz NOT NULL DEFAULT now()
    );
  `);
}

export async function transaction<T>(fn: (client: PoolClient) => Promise<T>): Promise<T> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally {
    client.release();
  }
}
