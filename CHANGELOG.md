# Changelog

All notable changes to this project are documented here.
Format loosely follows [Keep a Changelog](https://keepachangelog.com/); versions follow semver.

## [0.1.0] — 2026-12-28

First public release of Mission Control — the OpenClaw dashboard + local relay.

### Highlights

- **Tabbed dashboard** — Dashboard, Projects, Revenue, Expenses, Intel, and
  Settings tabs, plus generic **business tabs** (Shop / Studio examples ship
  seeded) with user-defined widgets: link portals, recent sales, tracked items
  with checklists and statuses, notes, checklists, and counters.
- **Intel tab** — the daily AI brief alongside **live news streams, webcams,
  and headlines**, backed by the file-based intel feed and world-sources data
  layer (news sources, HLS streams, toggleable per source).
- **Command Center chat + Live Ops** — dispatch tasks to agents over the
  Gateway `chat.send` RPC, watch agent activity live, and see **queued-message
  bubbles** when the gateway is briefly unreachable.
- **Configurable tab order** — reorder the top-level tabs from Settings; the
  layout persists to the dashboard store via `/mc/data`.
- **Glass theme + font scaling** — dark glass visual theme with adjustable
  font size, persisted per browser.
- **Relay auth gate** — optional `RELAY_AUTH_TOKEN` shared secret gating every
  `/api/*`, `/mc/*`, `/openclaw/*` route and the `/ws` upgrade
  (constant-time compare; Bearer header, `X-Relay-Token`, cookie, or query
  token). Unset = dev mode with a loud boot warning.
- **Tests + CI** — relay integration test suite (`node --test`), a static
  dashboard/relay syntax gate (`scripts/check-dashboard.mjs`), and a GitHub
  Actions workflow running both on Node 20 and 22 for every push and PR.
- **Docker packaging** — production `Dockerfile` (node:22-alpine, non-root,
  healthcheck) and `compose.yaml` with a persistent `./state` volume.

### Known limitations

- **Single-user.** One gateway token, one dashboard; there is no per-user
  identity or permissions model.
- **No multi-tenant store.** The dashboard store and JSON feeds are global —
  not partitioned per user, workspace, or tenant.
- **JSON stores instead of SQLite.** All persistence is flat JSON files
  (now relocatable via `RELAY_STATE_DIR`). Fine for one host; no concurrent
  writers, no queries, no migrations.

[0.1.0]: https://github.com/brian-ebarb/openclaw-dashboard/releases/tag/v0.1.0
