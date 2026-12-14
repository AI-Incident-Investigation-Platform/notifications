# Endpoints

All user endpoints require a bearer access token for audience `aiip` (or the configured `AUTH_AUDIENCE`), issued by auth, and a live session in Dragonfly. A closed session returns 401. If Dragonfly is unavailable, the request returns 503.
Webhook management and delivery history additionally require `project.manage`.

| Method | Path | Result |
|---|---|---|
| GET | `/api/v1/inbox` | `items`, `next_cursor`; filters `unread`, `project_id`, `cursor`, `limit` |
| GET | `/api/v1/inbox/unread-count` | `unread_count` |
| POST | `/api/v1/inbox/read` | Mark `ids` or items before `before` |
| DELETE | `/api/v1/inbox/{id}` | Delete one owned item |
| GET/PUT | `/api/v1/notification-preferences` | Preferences for `inbox` and `email` |
| GET/POST | `/api/v1/projects/{id}/webhooks` | Project webhooks; POST reveals secret once |
| PATCH/DELETE | `/api/v1/projects/{id}/webhooks/{id}` | Edit/remove webhook |
| POST | `/api/v1/webhooks/{id}/test` | Queue a test delivery |
| GET | `/api/v1/webhooks/{id}/deliveries` | Up to 100 newest attempts |

`/health` is a public liveness probe, `/ready` checks PostgreSQL and Dragonfly, and `/metrics` is for internal Prometheus scraping. These routes are outside `/api/v1` and omitted from request metrics and logs. `X-Request-ID` is returned on application requests.
