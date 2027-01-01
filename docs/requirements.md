# Requirements

Product source: `backend/services/notifications.md` and `backend/tasks.md` (NTF-1–NTF-4).

| Requirement | Status | Evidence and remaining dependency |
|---|---|---|
| NTF-1 — inbox, idempotent consumption, pagination, read/delete, `inbox.changed` | Implemented for consumed events | `EventHandler` writes inbox and outbox in one transaction. `projects` supplies current recipients even before membership events arrive. Membership versions prevent stale events from undoing removals. |
| NTF-2 — preferences, bulk email, incident storm coalescing | Implemented | [PATCH](../../docs/12_INTERSERVICE_CONTRACTS.md) changes or resets up to 500 pairs atomically per request. [Membership rules](../../docs/contracts/AUTH_BOUNDARY.md): project overrides survive removal, are hidden and inactive until rejoin, and are deleted during project cleanup. One five-minute marker per user/project suppresses repeated inbox and email delivery. The outbox publishes `send.bulk` with the recipient's user ID; `email` resolves the address through the internal `users` endpoint. |
| NTF-4 — project webhooks | Implemented | Permission checks, CRUD, test queue, history, exact-body HMAC signature, public DNS validation and pinned-IP TLS delivery; PostgreSQL integration test exercises retries and terminal failure. |
| Project cleanup | Implemented locally | `project.deleting` removes local project records and queues `cleanup.completed`; end-to-end deletion requires PRJ-11. |
| Observability and lifecycle | Implemented locally | `/health`, `/ready`, `/metrics`, JSON logs, request IDs, optional OTLP traces, Kubernetes probes and scrape annotations. End-to-end collection needs the configured collector and deployed cluster. |

`user.profile_changed` consumption and users batch lookup remain pending USR-2/USR-3. Inbox presentation currently uses event payloads and does not enrich names from users.
