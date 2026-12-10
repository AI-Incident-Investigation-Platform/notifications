# Requirements

Product source: `backend/services/notifications.md` and `backend/tasks.md` (NTF-1–NTF-4).

| Requirement | Status | Evidence and remaining dependency |
|---|---|---|
| NTF-1 — inbox, idempotent consumption, pagination, read/delete, `inbox.changed` | Implemented for consumed events | `EventHandler` writes inbox and outbox in one transaction; member and project deletion also publish count changes. Existing members of projects created before this service need a source snapshot or projects member API. |
| NTF-2 — preferences, bulk email, incident storm coalescing | Implemented | Preferences honor project overrides and disabled channels. One five-minute marker per user/project suppresses repeated inbox, email and Telegram delivery. The outbox publishes `send.bulk` with the recipient's user ID; `email` resolves the address through the internal `users` endpoint. |
| NTF-3 — Telegram link and retry delivery | Implemented | One-time ten-minute code, secret-header bot update, delivery lease/backoff and terminal failure; PostgreSQL integration test exercises link and delivery. |
| NTF-4 — project webhooks | Implemented | Permission checks, CRUD, test queue, history, exact-body HMAC signature, public DNS validation and pinned-IP TLS delivery; PostgreSQL integration test exercises retries and terminal failure. |
| Project cleanup | Implemented locally | `project.deleting` removes local project records and queues `cleanup.completed`; end-to-end deletion requires PRJ-11. |
| Observability and lifecycle | Implemented locally | `/health`, `/ready`, `/metrics`, JSON logs, request IDs, optional OTLP traces, Kubernetes probes and scrape annotations. End-to-end collection needs the configured collector and deployed cluster. |

`user.profile_changed` consumption and users batch lookup remain pending USR-2/USR-3. Inbox presentation currently uses event payloads and does not enrich names from users.
