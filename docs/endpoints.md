# Endpoints

An exhausted user budget returns `429 rate_limited` with `Retry-After` in
seconds. A limiter outage returns `503 dependency_unavailable`.

All user endpoints require a bearer access token for audience `aiip` (or the configured `AUTH_AUDIENCE`), issued by auth, and a live session in Dragonfly. A closed session returns 401. If Dragonfly is unavailable, the request returns 503.
Webhook management and delivery history additionally require `project.manage`.

| Method | Path | Result |
|---|---|---|
| GET | `/api/v1/inbox` | `items`, `next_cursor`; filters `unread`, `project_id`, `cursor`, `limit` |
| GET | `/api/v1/inbox/unread-count` | `unread_count` |
| POST | `/api/v1/inbox/read` | Mark `ids` or items before `before` |
| DELETE | `/api/v1/inbox/{id}` | Delete one owned item |
| GET | `/api/v1/notification-preferences` | Lists global and current membership preferences for `inbox` and `email`. Membership lookup failure: 503. Hidden settings return on rejoin and expire at project cleanup. |
| PATCH | `/api/v1/notification-preferences` | 204. Atomically change up to 500 distinct `(project_id, kind)` pairs in `items` per request. Omitted or null `project_id` means global. Required `channels` replaces the complete set: `[]` disables both, `null` restores inheritance (project → global → system). Omitted pairs survive; empty `items` changes nothing. Duplicate pairs or channels and invalid input: 422. Inaccessible project: 404. Membership lookup failure: 503. PUT returns 405. |
| GET/POST | `/api/v1/projects/{id}/webhooks` | Project webhooks; POST reveals secret once |
| PATCH/DELETE | `/api/v1/projects/{id}/webhooks/{id}` | Edit/remove webhook |
| POST | `/api/v1/webhooks/{id}/test` | Queue a test delivery |
| GET | `/api/v1/webhooks/{id}/deliveries` | Up to 100 newest attempts |

`/health` is a public liveness probe, `/ready` checks PostgreSQL and Dragonfly, and `/metrics` is for internal Prometheus scraping. These routes are outside `/api/v1` and omitted from request metrics and logs. `X-Request-ID` is returned on application requests.
