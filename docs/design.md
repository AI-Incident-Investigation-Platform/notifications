# Design

## Inbox pagination (2026-12-14)

The cursor lookup is scoped to the current user. Comparing `(created_at, id)`
as a pair lets PostgreSQL seek directly into `ix_inbox_user_time` while
preserving the order of cards with identical timestamps. A missing or foreign
cursor still returns the first page.

## Application structure

`src/main.py` defines the FastAPI application, `lifespan`, and the Uvicorn entry point. `src/core/di.py` wires shared clients and the session factory at application scope. Each HTTP request, RabbitMQ message, and delivery polling iteration gets its own session and `UnitOfWork` from Dishka. The lifespan starts the RabbitMQ consumers, the outbox relay, and the delivery worker, then stops them before closing shared resources.

## Transaction boundaries

Use cases access repositories through `self.uow` and explicitly commit writes. Closing a Dishka scope discards uncommitted work. In `src/worker/events.py`, the `InboxGuard` deduplication record, notification writes, and `OutboxWriter` messages commit together. Inbox rows have a unique `(user_id, source_event_id)` constraint. `project_members` is a local projection of `member.added` and `member.removed`; missing membership fails closed. The consumer declares durable quorum queues with bounded size, retry queues, and dead queues through `aiip-kit`.

2026-12-13: Before opening a transaction, the handler reads current recipients from `projects` for project notifications other than invitations. The projection is not an authorization source. Under the project lock, `membership_versions` retains the last add/remove version per user even after removal. A snapshot older than a processed change triggers a retry. Private exports still go only to the requester.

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
A per-project transaction lock prevents delayed events from recreating the membership projection or notifications after cleanup.

`src/worker/delivery.py` polls due deliveries under `SKIP LOCKED`. Responses outside 2xx and transport errors receive exponential retry, capped at 300 seconds and 10 attempts. Delivery rows are removed after 14 days. Webhook requests carry `X-AIIP-Signature: sha256=<HMAC>` and `X-AIIP-Timestamp`.

The claim transaction ends before DNS resolution and outbound HTTP. Webhook DNS resolution rejects any non-public address. The request connects to a selected validated IP with the configured hostname in Host and TLS SNI; redirects and environment proxies are disabled. The completion transaction uses the claim token so a timed-out worker cannot overwrite a newer attempt.

The migration creates all service tables and indexes. A destructive downgrade is deliberately unavailable.

## Observability and runtime

The service exposes liveness at `/health`, dependency readiness at `/ready`, and Prometheus metrics at `/metrics`. HTTP request metrics use route templates to bound label cardinality and omit health and metrics routes. Request logs are structured JSON with a trace ID. With tracing enabled, OpenTelemetry instruments FastAPI, SQLAlchemy, Redis and httpx and exports spans to the configured OTLP endpoint. With tracing disabled, request middleware creates a local 32-character request ID. Kubernetes startup/liveness/readiness probes and scrape annotations use the same routes.

## Decisions

- 2026-11-17: Use `aiip-kit` inbox/outbox and service PostgreSQL tables. The initial migration is additive and has no destructive downgrade.
- 2026-11-26: Match auth's configurable access-token audience, default `aiip`. A signed JWT test guards the cross-service contract.
- 2026-11-26: Reuse the project's Prometheus and OpenTelemetry instrumentation pattern. Tracing is opt-in and requires an OTLP collector endpoint.
