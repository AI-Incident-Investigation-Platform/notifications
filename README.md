# AIIP notifications

Notifications owns the user's inbox, delivery preferences, project webhooks and delivery history. It consumes domain events through RabbitMQ and publishes `inbox.changed` to `notifications.live` using the `aiip-kit` transactional outbox. Email is queued to the `email` exchange with `send.bulk`.

## Local development

Check out `../aiip-kit` alongside this repository and run `uv sync --locked`.
`make build` passes it to Docker as a named BuildKit context. Apply the
delivery notification trigger with `make upgrade` before starting the worker.

Python 3.14 and `uv` are required. Use `make help` for available targets. Run `make config` to
build `config.toml`, put real secrets into it, then run `make upgrade`, `make run`, `make check`,
and `make test-all`. The database migration is additive and has no destructive downgrade.

The service runs as one process per pod with a three-connection PostgreSQL pool and one dedicated LISTEN connection for both workers. Public routes are at `/api/v1`. Access tokens use auth's `aiip` audience by default, configurable with `auth.audience`.

Configure project webhook delivery under `[webhooks]`. Existing configurations can still supply `allowed_hosts` and `webhook_timeout` under `[telegram]`; bot settings are ignored.

`/health` checks liveness; `/ready` checks PostgreSQL and Dragonfly; `/metrics` exposes Prometheus data. Logs are JSON. Set `tracing.enabled = true` and `tracing.otlp_endpoint` to export traces. The Kubernetes manifest includes probes and Prometheus scrape annotations. See `docs/design.md` for delivery and observability decisions and `docs/endpoints.md` for the HTTP surface.

## Deploy to local k3d

KEDA manages one or two replicas using metrics-server and Prometheus.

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

- Deploy `projects` with `GET /internal/v1/acl/recipients` first, then migrate and deploy `notifications`. The consumer uses the existing `projects.acl.read` grant and retries if the snapshot is unavailable. Drain old consumers before relying on version checks.
- Email notifications are queued as `send.bulk` through the outbox. The email worker resolves the user ID through `users`.
- Webhook delivery resolves every address and rejects the URL if any is non-public. It connects to the validated IP with the original host as HTTP Host and TLS SNI, with redirects and environment proxies disabled. DNS resolution and outbound HTTP happen outside database transactions.
- PostgreSQL integration tests cover inbox and email coalescing, private export routing, invitations, webhook signing, address pinning, retry recovery, terminal failure, and member removal. An isolated test applies Alembic to a fresh database, consumes RabbitMQ events, relays to `notifications.live`, and checks that inbox access stops when the Dragonfly session is revoked. The Docker image builds locally. k3d deployment and OTLP collection remain to be verified.

## Версия сервиса

Версия сервиса берётся из `[project].version` в `pyproject.toml` при запуске.
Тег релиза — `v` и эта версия. Версия маршрутов `/api/v1` от неё не зависит.
