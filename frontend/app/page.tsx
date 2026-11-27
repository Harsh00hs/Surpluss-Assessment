'use client';

import { useCallback, useEffect, useState } from 'react';

type Attempt = { attemptNumber: number; workerId: string; startedAt: string; finishedAt: string | null; result: string; error: string | null };
type EventPayload = { eventId: string; type: string; data: Record<string, unknown> };
type EventRow = { eventId: string; type: string; payload: EventPayload; status: string; receivedAt: string; attemptCount: number; cycleAttemptCount: number; retryGeneration: number; lastError: string | null; attempts: Attempt[] };
const api = process.env.NEXT_PUBLIC_API_URL ?? 'http://localhost:3001';

export default function Home() {
  const [events, setEvents] = useState<EventRow[]>([]);
  const [error, setError] = useState('');
  const refresh = useCallback(async () => {
    try { const response = await fetch(`${api}/events`, { cache: 'no-store' }); if (!response.ok) throw new Error('API request failed'); setEvents(await response.json()); setError(''); }
    catch { setError('Could not reach the API. Start the stack with docker compose up.'); }
  }, []);
  useEffect(() => { void refresh(); const timer = setInterval(() => void refresh(), 2000); return () => clearInterval(timer); }, [refresh]);
  async function retry(eventId: string) {
    const response = await fetch(`${api}/events/${encodeURIComponent(eventId)}/retry`, { method: 'POST' });
    if (!response.ok) { const body = await response.json().catch(() => ({})); window.alert(body.message ?? 'Retry request failed'); }
    await refresh();
  }
  const counts = events.reduce<Record<string, number>>((acc, event) => { acc[event.status] = (acc[event.status] ?? 0) + 1; return acc; }, {});
  return <main className="shell">
    <header><div><p className="eyebrow">SURPLUS • RELIABLE WEBHOOKS</p><h1>Operations</h1><p className="muted">Incoming events, worker attempts, and recovery state.</p></div><button onClick={() => void refresh()}>Refresh</button></header>
    <section className="stats">{['pending','processing','succeeded','failed'].map((status) => <div className="stat" key={status}><span className="muted">{status}</span><strong>{counts[status] ?? 0}</strong></div>)}</section>
    {error && <p className="error-banner">{error}</p>}
    <section className="panel"><div className="panel-head"><h2>Received events</h2><span className="muted">Newest first · latest 500</span></div>
      {events.length === 0 ? <p className="empty">No events yet. Submit one with the example commands in the README.</p> : <div className="event-list">{events.map((event) => <article className="event" key={event.eventId}>
        <div className="event-top"><div><h3>{event.type}</h3><code>{event.eventId}</code></div><span className={`badge ${event.status}`}>{event.status}</span></div>
        <div className="event-meta"><span>Attempts: {event.attemptCount} total / {event.cycleAttemptCount} this retry</span><span>Received {new Date(event.receivedAt).toLocaleString()}</span>{event.retryGeneration > 0 && <span>Manual retry #{event.retryGeneration}</span>}{event.status === 'failed' && <button className="retry" onClick={() => void retry(event.eventId)}>Retry event</button>}</div>
        {event.lastError && <p className="last-error">{event.lastError}</p>}
        <details><summary>Payload and attempt history ({event.attempts.length})</summary><pre>{JSON.stringify(event.payload, null, 2)}</pre><div className="attempts">{event.attempts.map((attempt) => <div className="attempt" key={attempt.attemptNumber}><div><b>Attempt {attempt.attemptNumber}</b><span className={`attempt-result ${attempt.result}`}>{attempt.result}</span></div><small>Worker {attempt.workerId} · started {new Date(attempt.startedAt).toLocaleString()}{attempt.finishedAt ? ` · finished ${new Date(attempt.finishedAt).toLocaleString()}` : ''}</small>{attempt.error && <small className="last-error">{attempt.error}</small>}</div>)}</div></details>
      </article>)}</div>}
    </section>
  </main>;
}
