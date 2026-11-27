# Reliable Webhook Processor

A TypeScript webhook receiver with a NestJS API, PostgreSQL-backed queue, two independent workers, and a Next.js operations page. Send webhook events to the API; workers process them asynchronously and the page shows their status and attempt history.

## Start the project

Prerequisite: Docker Desktop is installed and running. From the repository root, run:

```sh
docker compose up
```

Compose builds the application on first run and starts PostgreSQL, the API, the frontend, and **two worker containers**. Wait for the database health check and service startup messages, then open:

- Operations page: http://localhost:3000
- API health check: http://localhost:3001/health

Stop with `Ctrl+C` (or `docker compose down` from another terminal). PostgreSQL data persists in the `pgdata` volume between restarts. To intentionally erase all application data, run `docker compose down -v`.

### Optional: inspect PostgreSQL in pgAdmin

Register a **new server** in pgAdmin; the app database is separate from a local PostgreSQL server you may already have registered:

| pgAdmin field | Value |
| --- | --- |
| Name | Webhook Docker DB (any label is fine) |
| Host name/address | `127.0.0.1` |
| Port | `5433` |
| Maintenance database | `webhooks` |
| Username | `webhooks` |
| Password | `webhooks` |

Then expand **Webhook Docker DB → Databases → webhooks → Schemas → public → Tables** and refresh. The API and workers create `webhook_events`, `processing_attempts`, and `processed_orders` automatically. The database port is exposed only on localhost and uses 5433 to avoid a conflict with a local PostgreSQL server on 5432.

## Submit a webhook (how to test it)

The tester inserts data by sending an HTTP `POST` to the webhook API. Do **not** insert queue rows directly in pgAdmin: direct SQL bypasses validation and the worker lifecycle. With Compose running, run this in PowerShell:

```powershell
$body = @{
  eventId = "evt_123"
  type    = "order.created"
  data    = @{
    orderId    = "ORD-1001"
    customerId = "CUS-42"
  }
} | ConvertTo-Json -Compress

Invoke-RestMethod -Method Post `
  -Uri "http://localhost:3001/webhooks" `
  -ContentType "application/json" `
  -Body $body
```

The API returns `accepted: true` with the event ID and HTTP **202 Accepted** after the event is stored. A worker processes it shortly afterward. Refresh http://localhost:3000 to see its status and attempt history. In pgAdmin, refresh the tables and use **View/Edit Data → All Rows**, or open **Tools → Query Tool** and run:

```sql
SELECT event_id, event_type, status, attempt_count, last_error
FROM webhook_events ORDER BY received_at DESC;

SELECT event_id, attempt_number, worker_id, result, error
FROM processing_attempts ORDER BY id DESC;

SELECT order_id, event_id, processed_at
FROM processed_orders ORDER BY processed_at DESC;
```

The request shape is `{ "eventId": "...", "type": "...", "data": { ... } }`. `eventId` and `type` must be non-empty strings and `data` must be an object. `data.orderId` is required for successful business processing. Invalid request shapes return HTTP 400. Reusing an event ID returns 202 but keeps the first payload unchanged; use a new ID for each distinct event.

### Exercise the required behaviors

The following examples use PowerShell. Change IDs when repeating them; IDs identify events permanently while their database rows exist.

**Temporary failure then success** (fails attempts 1 and 2, then succeeds):

```powershell
$body = @{eventId="evt-retry-1";type="order.created";data=@{orderId="ORD-RETRY-1";simulate="fail_then_succeed:2"}} | ConvertTo-Json -Compress
Invoke-RestMethod -Method Post -Uri "http://localhost:3001/webhooks" -ContentType "application/json" -Body $body
```

**Permanent failure and manual retry:** send the same request shape with a unique ID and `simulate="always_fail"`. After five attempts it becomes `failed`. Click **Retry event** on the operations page to give it a fresh retry budget. Lifetime attempt numbers and history are retained.

**Slow work:** set `simulate="slow:20"`. The value is seconds; fractional seconds are supported. This is useful for observing worker leases and independent processing.

**Duplicate deliveries:** first send one event with `orderId="ORD-FIRST"`, then send the same ID concurrently with a different order ID. Each request gets 202; the original payload wins and `processed_orders` contains one row for that event.

**500-event burst:** use PowerShell 7+ (`pwsh`, not Windows PowerShell 5.1). The command submits 500 unique events concurrently with a fresh event ID prefix each run, and counts API acknowledgements:

```powershell
# Save the first payload, then send 20 conflicting duplicate deliveries.
$body = @{eventId="evt-duplicate";type="order.created";data=@{orderId="ORD-FIRST"}} | ConvertTo-Json -Compress
Invoke-RestMethod -Method Post -Uri "http://localhost:3001/webhooks" -ContentType "application/json" -Body $body

1..20 | ForEach-Object -Parallel {
  $body = @{eventId="evt-duplicate";type="order.created";data=@{orderId="ORD-LATER"}} | ConvertTo-Json -Compress
  Invoke-RestMethod -Method Post -Uri "http://localhost:3001/webhooks" -ContentType "application/json" -Body $body
}

# 500 distinct events submitted concurrently; each run gets a fresh prefix.
$runId = "burst-" + [guid]::NewGuid().ToString("N")
$results = 1..500 | ForEach-Object -Parallel {
  $n = $_
  $prefix = $using:runId
  $eventId = "$prefix-$n"
  $body = @{eventId=$eventId;type="order.created";data=@{orderId="ORD-$n"}} | ConvertTo-Json -Compress
  try {
    $response = Invoke-RestMethod -Method Post -Uri "http://localhost:3001/webhooks" -ContentType "application/json" -Body $body -TimeoutSec 60 -ErrorAction Stop
    [pscustomobject]@{eventId=$eventId;accepted=[bool]$response.accepted}
  } catch {
    [pscustomobject]@{eventId=$eventId;accepted=$false;error=$_.Exception.Message}
  }
} -ThrottleLimit 100

$accepted = @($results | Where-Object accepted).Count
"API accepted: $accepted / 500"
"Request errors: $(@($results | Where-Object { -not $_.accepted }).Count)"

# Run again after a few seconds if still_running is not zero.
docker compose exec -T db psql -U webhooks -d webhooks -c "SELECT count(*) AS total, count(*) FILTER (WHERE status IN ('succeeded','failed')) AS terminal, count(*) FILTER (WHERE status IN ('pending','processing')) AS still_running FROM webhook_events WHERE event_id LIKE '$runId-%';"
```

Pass condition: **API accepted 500 / 500**, then PostgreSQL reports `total=500`, `terminal=500`, and `still_running=0`. Both `succeeded` and `failed` are terminal states. The SQL query proves every accepted event reached one. To check API responsiveness during the burst, run `Invoke-RestMethod http://localhost:3001/health` repeatedly from a second PowerShell terminal; requests should continue to succeed while the workers drain the queue.

**Worker crash recovery:** submit a `slow:60` event. Find its `worker_id` in `processing_attempts`. Compare it with each worker container's hostname using `docker compose exec worker-1 hostname` and `docker compose exec worker-2 hostname`; the matching worker owns the event. In another terminal run `docker compose kill worker-1` (or `worker-2`, whichever matched). The other worker should reclaim the event after the lease expires. Check the attempt history for an `abandoned` attempt and a later completion. Restore the killed worker with `docker compose start worker-1` (or `worker-2`).

To watch service logs: `docker compose logs -f api worker-1 worker-2`. To check the service state: `docker compose ps`.

## Architecture and correctness

`POST /webhooks` validates and commits an event to PostgreSQL before acknowledging it. PostgreSQL is both the durable queue and coordination store, avoiding a separate broker for this assessment. Workers claim ready or lease-expired events in a short transaction using `FOR UPDATE SKIP LOCKED`, set an owner and expiring lease, and append an attempt record. A heartbeat renews the lease during work. A PostgreSQL session advisory lock serializes processing for the same event, including if a lease expires while the prior worker's session is still alive. A dead worker releases its session lock; another worker can reclaim the event after lease expiry and mark the unfinished attempt abandoned.

On success, one transaction verifies the current lease owner, inserts the business result in `processed_orders`, marks the event succeeded, and closes the attempt. The unique `processed_orders.event_id` key and transaction prevent duplicate business rows across concurrent deliveries and recovery. Failures use exponential retry backoff, capped at 60 seconds, up to configurable `MAX_ATTEMPTS` (default 5). `POST /events/:eventId/retry` is allowed only for permanently failed events and resets the retry budget while preserving lifetime attempt numbers.

The Next.js operations page polls `GET /events` every two seconds. It shows the newest 500 events, status, payload, attempt history, worker IDs, errors, and a manual retry action. The API also exposes `GET /health` and `GET /events`.

## Libraries and decisions

- **NestJS** for a structured TypeScript API; **Next.js/React** for the operations interface.
- **`pg`** rather than an ORM, keeping transaction and PostgreSQL lock behavior explicit and reviewable.
- **PostgreSQL** as queue, durable event store, attempt history, and business result store, so the business write and success state can commit atomically.
- Two worker services in Docker Compose to demonstrate independent consumers. Leases and heartbeats support long work; advisory locks serialize the same event. Attempt numbers remain monotonic across manual retry, while the retry cap is per generation.

## Tests

Run the PostgreSQL integration tests while Compose is up:

```sh
docker compose exec api npm --prefix backend test
```

The tests cover concurrent duplicate ingestion/first-payload preservation, malformed inputs, competing completion transactions, rollback before commit, manual retry counters, and advisory-lock serialization. This is more meaningful than CRUD-only testing. The test suite cleans up only its own uniquely named event rows.

## Known limitations

- The business action is simulated. A real external side effect cannot share this database transaction; a downstream service should use `eventId` as an idempotency key or the integration should use an outbox/inbox.
- If PostgreSQL connectivity fails, workers depend on lease expiry and recovery. A network partition may briefly delay detection that a worker lost its advisory-lock connection; the owner fence and unique business key prevent a stale worker from committing a second order row.
- The event list is limited to 500 and has no pagination, filters, authentication, webhook signature verification, or rate limiting; this is a local assessment app, not a public deployment.
- Schema setup is idempotent startup SQL, not versioned migrations. Current NestJS 10 and Next.js 14 dependency trees have production npm audit advisories; review and upgrade framework majors before public exposure.

## What I would do next

1. Add authentication/signature validation and request limits before exposing ingestion publicly.
2. Add versioned migrations, pagination, and queue/worker metrics for safer operations as data grows.
3. Replace the simulated action with a real downstream adapter using idempotency or an outbox, then extend crash tests around that integration.

For a longer code walkthrough and troubleshooting notes, see [PROJECT_GUIDE.txt](PROJECT_GUIDE.txt).
