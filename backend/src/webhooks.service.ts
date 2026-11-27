import { Injectable, BadRequestException, NotFoundException, ConflictException } from '@nestjs/common';
import { pool, transaction } from './database';

export type WebhookEventInput = {
  eventId: string;
  type: string;
  data: Record<string, unknown>;
};

function isWebhookEvent(value: unknown): value is WebhookEventInput {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false;
  const event = value as Record<string, unknown>;
  return typeof event.eventId === 'string' && event.eventId.trim().length > 0
    && typeof event.type === 'string' && event.type.trim().length > 0
    && !!event.data && typeof event.data === 'object' && !Array.isArray(event.data);
}

@Injectable()
export class WebhooksService {
  async ingest(input: unknown) {
    if (!isWebhookEvent(input)) {
      throw new BadRequestException('Expected eventId, type, and object data');
    }
    await pool.query(
      `INSERT INTO webhook_events(event_id,event_type,payload) VALUES($1,$2,$3::jsonb) ON CONFLICT(event_id) DO NOTHING`,
      [input.eventId, input.type, JSON.stringify(input)],
    );
    return { accepted: true, eventId: input.eventId };
  }

  async list() {
    const result = await pool.query(`
      SELECT e.event_id AS "eventId", e.event_type AS type, e.payload, e.status,
        e.received_at AS "receivedAt", e.attempt_count AS "attemptCount",
        e.cycle_attempt_count AS "cycleAttemptCount", e.retry_generation AS "retryGeneration",
        e.last_error AS "lastError", e.updated_at AS "updatedAt",
        COALESCE(json_agg(json_build_object('attemptNumber',a.attempt_number,'workerId',a.worker_id,
          'startedAt',a.started_at,'finishedAt',a.finished_at,'result',a.result,'error',a.error)
          ORDER BY a.attempt_number) FILTER (WHERE a.id IS NOT NULL), '[]') AS attempts
      FROM webhook_events e LEFT JOIN processing_attempts a ON a.event_id=e.event_id
      GROUP BY e.event_id ORDER BY e.received_at DESC LIMIT 500`);
    return result.rows;
  }

  async retry(eventId: string) {
    return transaction(async (client) => {
      const result = await client.query(`UPDATE webhook_events SET status='pending', cycle_attempt_count=0,
        retry_generation=retry_generation+1, available_at=now(), lease_owner=NULL, lease_until=NULL,
        last_error=NULL, updated_at=now() WHERE event_id=$1 AND status='failed' RETURNING event_id`, [eventId]);
      if (!result.rowCount) {
        const exists = await client.query('SELECT status FROM webhook_events WHERE event_id=$1', [eventId]);
        if (!exists.rowCount) throw new NotFoundException('Event not found');
        throw new ConflictException('Only permanently failed events can be retried');
      }
      return { accepted: true, eventId };
    });
  }

  async health() {
    await pool.query('SELECT 1');
    return { ok: true };
  }
}
