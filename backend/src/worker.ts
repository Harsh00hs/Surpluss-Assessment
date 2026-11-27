import 'reflect-metadata';
import { hostname } from 'node:os';
import { randomUUID } from 'node:crypto';
import { migrate, pool, transaction } from './database';
import type { PoolClient } from 'pg';
import type { WebhookEventInput } from './webhooks.service';

const workerId = `${hostname()}:${randomUUID().slice(0, 8)}`;
function readIntegerSetting(name: string, fallback: number, minimum: number): number {
  const raw = process.env[name];
  if (raw === undefined) return fallback;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < minimum) {
    throw new Error(`${name} must be a safe integer greater than or equal to ${minimum}`);
  }
  return value;
}

const maxAttempts = readIntegerSetting('MAX_ATTEMPTS', 5, 1);
const leaseMs = readIntegerSetting('LEASE_MS', 15000, 3000);
const pollMs = readIntegerSetting('POLL_MS', 500, 50);
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const maxTimerDelayMs = 2_147_000_000;

type Claimed = { event_id: string; payload: WebhookEventInput; attempt_number: number; cycle_attempt_count: number };

async function claim(): Promise<Claimed | null> {
  return transaction(async (client) => {
    const result = await client.query(`
      SELECT event_id,payload,attempt_count,cycle_attempt_count FROM webhook_events
      WHERE (status='pending' AND available_at <= now()) OR (status='processing' AND lease_until < now())
      ORDER BY available_at, received_at FOR UPDATE SKIP LOCKED LIMIT 1`);
    const row = result.rows[0];
    if (!row) return null;
    // The expired owner's attempt did not reach a terminal state. Keep it in the history.
    if (row.cycle_attempt_count > 0) {
      await client.query(`UPDATE processing_attempts SET result='abandoned', error='Worker lease expired before finishing', finished_at=now()
        WHERE event_id=$1 AND result='running'`, [row.event_id]);
    }
    if (row.cycle_attempt_count >= maxAttempts) {
      await client.query(`UPDATE webhook_events SET status='failed', lease_owner=NULL, lease_until=NULL,
        last_error=COALESCE(last_error,'Retry budget exhausted'), updated_at=now() WHERE event_id=$1`, [row.event_id]);
      return null;
    }
    const attemptNumber = Number(row.attempt_count) + 1;
    await client.query(`UPDATE webhook_events SET status='processing', lease_owner=$2,
      lease_until=now()+($3::text||' milliseconds')::interval, attempt_count=attempt_count+1,
      cycle_attempt_count=cycle_attempt_count+1, updated_at=now() WHERE event_id=$1`, [row.event_id, workerId, leaseMs]);
    await client.query(`INSERT INTO processing_attempts(event_id,attempt_number,worker_id) VALUES($1,$2,$3)`, [row.event_id, attemptNumber, workerId]);
    return { event_id: row.event_id, payload: row.payload, attempt_number: attemptNumber, cycle_attempt_count: Number(row.cycle_attempt_count)+1 };
  });
}

async function sleepWithAbort(ms: number, signal: AbortSignal): Promise<void> {
  let remaining = ms;
  while (remaining > 0) {
    if (signal.aborted) throw new Error('Worker lock connection was lost');
    const delay = Math.min(remaining, maxTimerDelayMs);
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => {
        signal.removeEventListener('abort', abort);
        resolve();
      }, delay);
      const abort = () => {
        clearTimeout(timer);
        reject(new Error('Worker lock connection was lost'));
      };
      signal.addEventListener('abort', abort, { once: true });
    });
    remaining -= delay;
  }
}

async function simulate(data: Record<string, unknown>, attempt: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) throw new Error('Worker lock connection was lost');
  const mode = data.simulate;
  if (mode === 'always_fail') throw new Error('Simulated permanent failure');
  const failMatch = typeof mode === 'string' && mode.match(/^fail_then_succeed:(\d+)$/);
  if (failMatch && attempt <= Number(failMatch[1])) throw new Error(`Simulated temporary failure on attempt ${attempt}`);
  const slowMatch = typeof mode === 'string' && mode.match(/^slow:(\d+(?:\.\d+)?)$/);
  if (slowMatch) {
    const duration = Number(slowMatch[1]);
    if (Number.isFinite(duration) && duration >= 0) await sleepWithAbort(duration * 1000, signal);
  }
}

async function processEvent(event: Claimed, signal: AbortSignal): Promise<void> {
  try {
    await simulate(event.payload.data, event.attempt_number, signal);
    if (signal.aborted) return;
    await transaction(async (client) => {
      const owned = await client.query(`SELECT 1 FROM webhook_events WHERE event_id=$1 AND status='processing' AND lease_owner=$2 FOR UPDATE`, [event.event_id, workerId]);
      if (!owned.rowCount) return;
      const orderId = event.payload.data.orderId;
      if (typeof orderId !== 'string' || !orderId) throw new Error('data.orderId is required');
      await client.query(`INSERT INTO processed_orders(order_id,event_id) VALUES($1,$2) ON CONFLICT(event_id) DO NOTHING`, [orderId, event.event_id]);
      await client.query(`UPDATE webhook_events SET status='succeeded', lease_owner=NULL, lease_until=NULL, last_error=NULL, updated_at=now() WHERE event_id=$1`, [event.event_id]);
      await client.query(`UPDATE processing_attempts SET result='succeeded', finished_at=now() WHERE event_id=$1 AND attempt_number=$2`, [event.event_id, event.attempt_number]);
    });
  } catch (error) {
    // The advisory-lock session is the serialization boundary. If it disconnects,
    // stop work and let the lease expire so a healthy worker can recover the event.
    if (signal.aborted) return;
    const message = error instanceof Error ? error.message : String(error);
    await transaction(async (client) => {
      const result = await client.query(`SELECT cycle_attempt_count FROM webhook_events WHERE event_id=$1 AND status='processing' AND lease_owner=$2 FOR UPDATE`, [event.event_id, workerId]);
      if (!result.rowCount) return;
      const exhausted = Number(result.rows[0].cycle_attempt_count) >= maxAttempts;
      const delaySeconds = Math.min(60, 2 ** Math.max(0, Number(result.rows[0].cycle_attempt_count) - 1));
      await client.query(`UPDATE webhook_events SET status=$3, available_at=CASE WHEN $3='pending' THEN now()+($4::text||' seconds')::interval ELSE available_at END,
        lease_owner=NULL, lease_until=NULL, last_error=$2, updated_at=now() WHERE event_id=$1`, [event.event_id, message, exhausted ? 'failed' : 'pending', delaySeconds]);
      await client.query(`UPDATE processing_attempts SET result=$3, error=$4, finished_at=now() WHERE event_id=$1 AND attempt_number=$2`, [event.event_id, event.attempt_number, exhausted ? 'failed' : 'retrying', message]);
    });
  }
}

async function processWithEventLock(event: Claimed, heartbeat: NodeJS.Timeout): Promise<void> {
  const lockLost = new AbortController();
  let lockClient: PoolClient | null = null;
  let onLockConnectionError: (() => void) | null = null;
  let lockAcquired = false;
  let connectionBroken = false;

  try {
    lockClient = await pool.connect();
    onLockConnectionError = () => {
      connectionBroken = true;
      lockLost.abort();
    };
    lockClient.on('error', onLockConnectionError);
    // Session-level locks survive lease expiry and worker pauses. A replacement worker
    // waits here until this session completes or dies, so simulations never overlap.
    await lockClient.query('SELECT pg_advisory_lock(hashtextextended($1, 0))', [event.event_id]);
    lockAcquired = true;
    const ownsEvent = await lockClient.query(
      `SELECT 1 FROM webhook_events WHERE event_id=$1 AND status='processing' AND lease_owner=$2`,
      [event.event_id, workerId],
    );
    if (!ownsEvent.rowCount) return;
    await processEvent(event, lockLost.signal);
  } catch (error) {
    // A database disconnect must not kill the worker loop. The event lease will expire
    // and another healthy worker will reclaim the unfinished attempt.
    if (!lockLost.signal.aborted) console.error(`Worker ${workerId} could not process ${event.event_id}:`, error);
  } finally {
    clearInterval(heartbeat);
    if (lockClient && lockAcquired && !connectionBroken) {
      try {
        await lockClient.query('SELECT pg_advisory_unlock(hashtextextended($1, 0))', [event.event_id]);
      } catch {
        connectionBroken = true;
      }
    }
    if (lockClient) {
      if (onLockConnectionError) lockClient.removeListener('error', onLockConnectionError);
      lockClient.release(connectionBroken);
    }
  }
}

async function run() {
  await migrate();
  console.log(`Worker ${workerId} started; max attempts=${maxAttempts}, lease=${leaseMs}ms`);
  // Lease renewal runs independently while simulation is in progress. The event can only be
  // reclaimed after a worker dies or loses the ability to renew its lease.
  while (true) {
    let event: Claimed | null;
    try {
      event = await claim();
    } catch (error) {
      console.error(`Worker ${workerId} could not claim an event:`, error);
      await sleep(pollMs);
      continue;
    }
    if (!event) { await sleep(pollMs); continue; }
    const heartbeat = setInterval(() => {
      void pool.query(`UPDATE webhook_events SET lease_until=now()+($3::text||' milliseconds')::interval, updated_at=now()
        WHERE event_id=$1 AND status='processing' AND lease_owner=$2`, [event.event_id, workerId, leaseMs]).catch(console.error);
    }, Math.floor(leaseMs / 3));
    await processWithEventLock(event, heartbeat);
  }
}

run().catch(async (error) => { console.error(error); await pool.end(); process.exit(1); });
