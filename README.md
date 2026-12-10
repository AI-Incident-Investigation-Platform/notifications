# AIIP notifications

Notifications owns the user's inbox, delivery preferences, Telegram channel links, project webhooks and delivery history. It consumes domain events through RabbitMQ and publishes `inbox.changed` to `notifications.live` using the `aiip-kit` transactional outbox. Email is queued to the `email` exchange with `send.bulk`.

## Local development

Python 3.14 and `uv` are required. Use `make help` for available targets. Run `make config` to
build `config.toml`, put real secrets into it, then run `make upgrade`, `make run`, `make check`,
and `make test-all`. The database migration is additive and has no destructive downgrade.

The service runs as one process per pod and uses three PostgreSQL connections per pod. Public routes are at `/api/v1`; Telegram updates are accepted at `/internal/v1/telegram/updates` with the Telegram secret header. Access tokens use auth's `aiip` audience by default, configurable with `auth.audience`.

`/health` checks liveness; `/ready` checks PostgreSQL and Dragonfly; `/metrics` exposes Prometheus data. Logs are JSON. Set `tracing.enabled = true` and `tracing.otlp_endpoint` to export traces. The Kubernetes manifest includes probes and Prometheus scrape annotations. See `docs/design.md` for delivery and observability decisions and `docs/endpoints.md` for the HTTP surface.

## Deploy to local k3d

Use Docker, k3d and kubectl with the AIIP infrastructure running (`make -C ../infra up`).
The defaults are cluster `aiip`, context `k3d-aiip` and namespace `apps`.
For first-time setup, run `make config` (builds `config.toml` from `config.toml.example`
and the infra output) and obtain the service client secret with
`make -C ../auth client name=notifications`, then put it into `auth.client_secret`.

The `notifications` Secret is created from `config.toml` with cluster-reachable addresses
(`postgres.infra:5432`, `rabbitmq.infra:5672` vhost `aiip`, `dragonfly.infra:6379`);
the Deployment and the migrate Job mount it as `/app/config.toml`. You can omit `auth.url`
and `projects.url` to use the built-in service addresses in `apps`. If exporting traces,
set `tracing.enabled = true` and `tracing.otlp_endpoint = "http://alloy.infra:4318"`.

```bash
make up
```

`make up` builds and imports a uniquely tagged image, updates the `notifications` Secret from
`config.toml`,
waits for the `notifications-migrate` Job, then rolls out the Deployment with the same image.
If migration fails the Deployment is not updated. If rollout fails, the command attempts to
restore the previous Deployment revision; the Secret and database schema are not rolled back.

To run the steps individually, use `make build IMAGE=...`, `make secret`,
`make migrate-job IMAGE=...` and `make deploy IMAGE=...` in that order. Use the same fresh tag
for all three `IMAGE` arguments. Run only one release of this service at a time: the migration
Job has a fixed name. Check it with `kubectl --context k3d-aiip -n apps logs job/notifications-migrate`
before the Job expires, and check pods with `kubectl --context k3d-aiip -n apps get pods -l app=notifications`.

## Current integration limits

- Existing project members are known only after `member.added` events arrive. A source snapshot or internal projects members API is needed to seed members for projects that predate the service. Without it, events for those projects are not fanned out.
- Email notifications are queued as `send.bulk` through the outbox. The upstream `email` service does not yet consume `email.bulk`; its EML-1 templates and EML-2 queue are external prerequisites for end-to-end email delivery.
- Webhook delivery resolves every address and rejects the URL if any is non-public. It connects to the validated IP with the original host as HTTP Host and TLS SNI, with redirects and environment proxies disabled. DNS resolution and outbound HTTP happen outside database transactions.
- PostgreSQL integration tests cover inbox and email coalescing, private export routing, invitations, Telegram linking and delivery, webhook signing, address pinning, retry recovery, terminal failure, and member removal. An isolated test applies Alembic to a fresh database, consumes RabbitMQ events, relays to `notifications.live`, and checks that inbox access stops when the Dragonfly session is revoked. The Docker image builds locally. k3d deployment and OTLP collection remain to be verified.
