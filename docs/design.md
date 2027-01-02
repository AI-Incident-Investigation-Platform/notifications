# Design

Both public routers use Traefik IP limits of 200 requests/s with a burst
of 400 (2027-01-02). The verified user shares Dragonfly budgets across
services. Inbox changes cost one write token; webhook tests cost five
telemetry tokens.

## Scaling (2027-01-02)

The API and delivery workers share a pod. KEDA keeps 1–2 replicas with
150m CPU and 160Mi requested, 650m and 256Mi maximum per pod.
At 80 reads/s the 350m trial returned 34 HTTP 503s. At 650m, all 2400
reads succeeded with p95 of 9.9 ms and mean CPU of 207m. At 145 reads/s
p95 reached 39 ms. The CPU target is 180m to start scaling before that
load. Three active HTTP requests per pod provide a
second signal based on the default pool size. A request can wait on
other services without holding a connection, so this is an estimate.

## Inbox pagination (2026-12-14)

The cursor lookup is scoped to the current user. Comparing `(created_at, id)`
as a pair lets PostgreSQL seek directly into `ix_inbox_user_time` while
preserving the order of cards with identical timestamps. A missing or foreign
cursor still returns the first page.

## Application structure

`src/main.py` defines the FastAPI application, `lifespan`, and the Uvicorn entry point. `src/core/di.py` wires shared clients and the session factory at application scope. Each HTTP request, RabbitMQ message, and delivery batch gets its own session and `UnitOfWork` from Dishka. The lifespan starts the RabbitMQ consumers, the outbox relay, and the delivery worker, then stops them before closing shared resources.

## Transaction boundaries

Use cases access repositories through `self.uow` and explicitly commit writes. Closing a Dishka scope discards uncommitted work. In `src/worker/events.py`, the `InboxGuard` deduplication record, notification writes, and `OutboxWriter` messages commit together. Inbox rows have a unique `(user_id, source_event_id)` constraint. `project_members` is a local projection of `member.added` and `member.removed`. The consumer declares durable quorum queues with bounded size, retry queues, and dead queues through `aiip-kit`.

2026-12-13: Before opening a transaction, the handler reads current recipients from `projects` for project notifications other than invitations. The projection is not an authorization source. Under the project lock, `membership_versions` retains the last add/remove version per user even after removal. A snapshot older than a processed change triggers a retry. Private exports still go only to the requester.

2026-12-31: Member removal clears project inbox items and leaves personal preferences dormant. A late removal cannot erase a preference set after rejoining. Project cleanup deletes all project preferences under the project lock before `cleanup.completed`. Invitation delivery uses global preferences because its recipient may have no membership. Removing a member cannot recall `send.bulk` already committed to the outbox.

Before GET or a PATCH naming projects, `notifications` reads the authenticated user's active projects directly from `GET /api/v1/projects` in pages of 200, passing only the verified access token as Bearer for authorization. Each page has its own database snapshot. Inconsistent counts or duplicate IDs fail closed. Membership can change between page reads or before local commit. An operation authorized at decision time may finish.

2027-01-01: PATCH replaces PUT so users can keep more than 500 settings and concurrent edits to distinct pairs survive. Shared project locks and tombstone checks protect writes against concurrent deletion. Under the per-user transaction lock, one DELETE matches only supplied pairs and supported channels; one INSERT writes both channel flags for each non-null entry. A reset leaves the pair absent. Readers see the whole commit. Coordinate SDK and API upgrades: old clients receive 405 and older replicas still accept destructive replacements.

2026-12-24: `export.failed` and `export.completed` target `requested_by` only, intersected with current members. Absent requester means no recipients. Failure cards use fixed text, standard Inbox read/retention rules and transactional `inbox.changed`; no renderer error text is copied.

The five-minute marker in `idempotency_keys` suppresses repeated email even when inbox is disabled. If a user deletes a grouped card, the next incident creates a new card without resetting the email window.

The project lock serializes changes to these markers. Preferences, markers,
inbox rows, unread counts and outbox writes are processed in groups of
`service.fanout_batch_size` (default 500) within the event transaction.
Each recipient still has an independent `inbox.changed` envelope. A database
pool timeout retries the event through the broker.

The outbox starts with one leased batch. Only a full batch enables parallel
claims on the next pass (`service.relay_parallelism`, default 3, capped by
the database pool size). Partial waves return to one claim. `aiip-kit`
handles confirms, leases, retries and cleanup. Delivery remains at least
once and may arrive out of order across workers and replicas.

Prometheus histograms: `notifications_event_duration_seconds` measures each
attempt through commit or error (`outcome=committed|transient|error`),
`notifications_recipient_lookup_seconds` measures the service call, and
`notifications_fanout_recipients` counts eligible users before preferences.

The delivery worker claims project webhooks only. The database retains the tables and columns for the retired Telegram channel to avoid deleting existing data during deployment. The API filters legacy Telegram preferences from responses.

Since 2026-12-14 a single statement locks up to 20 due rows with `FOR UPDATE
SKIP LOCKED` and updates their 30-second leases. PostgreSQL evaluates
`gen_random_uuid()` separately for each delivery. The worker reads the stored
tokens from `RETURNING`, sorted by `next_attempt_at` in the outer query.
This replaces up to 20 individual updates while keeping the same transaction
boundary. A rollback releases the whole batch.

Member and project cleanup enqueue `inbox.changed` in the same transaction as inbox deletion.
Project cleanup records the lifecycle version and acknowledges completion in that transaction.
Retries listing only other participants are acknowledged before opening a transaction.
Events without a participant list still trigger cleanup.
A per-project transaction lock prevents delayed events from recreating the membership projection or notifications after cleanup.

2026-12-20: one dedicated PostgreSQL connection listens on `outbox` and
`deliveries` to avoid idle polling. Both workers check pending rows after
each subscription. A trigger signals webhook inserts and retry scheduling
at commit. The earliest retry or lease deadline wakes the worker even if
no new rows arrive. Claims still use `SKIP LOCKED`. Cleanup runs separately
once per minute and removes deliveries older than 14 days.

Responses outside 2xx and transport errors receive exponential retry, capped at 300 seconds and 10 attempts. Webhook requests carry `X-AIIP-Signature: sha256=<HMAC>` and `X-AIIP-Timestamp`.

The claim transaction ends before DNS resolution and outbound HTTP. Webhook DNS resolution rejects any non-public address. The request connects to a selected validated IP with the configured hostname in Host and TLS SNI; redirects and environment proxies are disabled. The completion transaction uses the claim token so a timed-out worker cannot overwrite a newer attempt.

The migration creates all service tables and indexes. A destructive downgrade is deliberately unavailable.

## Observability and runtime

The service exposes liveness at `/health`, dependency readiness at `/ready`, and Prometheus metrics at `/metrics`. HTTP request metrics use route templates to bound label cardinality and omit health and metrics routes. Request logs are structured JSON with a trace ID. With tracing enabled, OpenTelemetry instruments FastAPI, SQLAlchemy, Redis and httpx and exports spans to the configured OTLP endpoint. With tracing disabled, request middleware creates a local 32-character request ID. Kubernetes startup/liveness/readiness probes and scrape annotations use the same routes.

## Decisions

- 2026-11-17: Use `aiip-kit` inbox/outbox and service PostgreSQL tables. The initial migration is additive and has no destructive downgrade.
- 2026-11-26: Match auth's configurable access-token audience, default `aiip`. A signed JWT test guards the cross-service contract.
- 2026-11-26: Reuse the project's Prometheus and OpenTelemetry instrumentation pattern. Tracing is opt-in and requires an OTLP collector endpoint.
