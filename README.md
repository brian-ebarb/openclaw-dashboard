# Mission Control — OpenClaw Dashboard

[![CI](https://github.com/brian-ebarb/openclaw-dashboard/actions/workflows/ci.yml/badge.svg)](https://github.com/brian-ebarb/openclaw-dashboard/actions/workflows/ci.yml)

A self-hosted Mission Control dashboard for your [OpenClaw](https://github.com/openclaw) agents: one page for agent status, kanban, priorities, intel, revenue, social posting, and scheduled prompts — backed by a tiny local relay that speaks the OpenClaw Gateway protocol.

![Mission Control — Dashboard](docs/screenshots/dashboard.jpg)

## Features

- **Live agent status** — presence, sessions, and health streamed from the Gateway over WebSocket.
- **Command Center** — dispatch tasks to agents, log decisions, track active work.
- **Kanban board** — Backlog / In Progress / Done columns with store tags and priorities.
- **Top Priorities & Today's TODO** — lightweight daily task tracking on the dashboard tab.
- **Business tabs** — generic, user-defined tabs (Shop / Studio examples ship seeded) with widgets: link portals, recent sales, tracked items with checklists & statuses, notes, checklists, and counters.
- **Intel feed** — a file-backed news/trends/competitor/opportunity feed agents can write to (direct file or `POST /api/intel`).
- **Recent sales log** — log sales from the dashboard; the relay persists them to JSON.
- **Revenue & expenses** — monthly revenue tracking plus overhead/selling/material cost stores.
- **Social posting pipeline** — schedule posts to Facebook, Instagram, and WordPress via the relay (opt-in schedulers).
- **Scheduled prompts** — queue prompts that fire on a schedule (opt-in schedulers).
- **Server-side sync** — dashboard state is backed up to `relay/dashboard-store.json` via `/mc/data`, so a fresh browser restores your layout.
- **External dashboard iframe proxy** — optional `/embed` route proxies an external n8n/webhook dashboard that blocks framing (configure with `EMBED_URL`).

## Screenshots

| | |
|---|---|
| ![Dashboard](docs/screenshots/dashboard.jpg) **Dashboard** — greeting, daily schedule, top priorities, today's to-do | ![Projects](docs/screenshots/projects.jpg) **Projects** — the kanban board and project cards |
| ![Revenue](docs/screenshots/revenue.jpg) **Revenue** — MRR, goal progress, 6-month chart | ![Expenses](docs/screenshots/expenses.jpg) **Expenses** — overhead and selling-cost tracking |
| ![Intel](docs/screenshots/intel.jpg) **Intel** — the daily AI brief, live news streams, webcams and headlines | ![Settings](docs/screenshots/settings.jpg) **Settings** — glass theme, font size, and the source toggles |

## Quick start

Requires **Node.js 20+**.

```bash
cd relay
npm install
cp .env.example .env
# edit .env — at minimum set OC_TOKEN (the relay refuses to start without it)
node server.js
```

Then open **http://localhost:3001** (or whatever `RELAY_PORT` you set).

### Docker (alternative)

```bash
cp relay/.env.example relay/.env   # edit it — set OC_TOKEN at minimum
docker compose up -d
```

- The relay state (JSON stores + device keypair) lives in **`./state`** on the
  host, mounted at `/app/state` in the container (`RELAY_STATE_DIR`).
- All configuration comes from **`relay/.env`**; `OC_HOST` defaults to
  `host.docker.internal` so the container can reach a Gateway on the Docker
  host — override `OC_HOST` in `.env` if your gateway runs elsewhere.
- Port binding is `127.0.0.1:3001:3001` (localhost only). Switch to
  `3001:3001` in `compose.yaml` for LAN access — **and always set
  `RELAY_AUTH_TOKEN` in `relay/.env` when doing so**; the healthcheck and API
  gate honour that token via `X-Relay-Token`.

### Optional: example data

The relay starts with empty data stores. To see the dashboard populated with generic examples:

```bash
cp relay/examples/dashboard-store.example.json relay/dashboard-store.json
cp relay/examples/intel-feed.example.json     relay/intel-feed.json
cp relay/examples/recent-sales.example.json   relay/recent-sales.json
```

Restart the relay (or just reload the page) and the examples appear. Replace them with your own data whenever you're ready.

## Environment variables

All variables live in `relay/.env` (copy from `relay/.env.example`). Nothing is required except `OC_TOKEN`.

| Variable | Default | Description |
|---|---|---|
| `OC_HOST` | `localhost` | OpenClaw Gateway host the relay connects to. |
| `OC_PORT` | `18789` | OpenClaw Gateway port. |
| `OC_TOKEN` | — **(required)** | Gateway auth token. The relay exits if this is missing. |
| `RELAY_PORT` | `3001` | Port the relay HTTP/WS server listens on. |
| `RELAY_BIND` | `127.0.0.1` | Interface to bind. `127.0.0.1` = localhost only. Set to `0.0.0.0` for LAN access — and then always set `RELAY_AUTH_TOKEN`. |
| `RELAY_AUTH_TOKEN` | *(unset)* | Shared secret for the relay API. When set, every `/api/*`, `/mc/*`, `/openclaw/*` request and the `/ws` upgrade require it (Bearer header, `X-Relay-Token` header, `relay_token` cookie, or `?token=<token> on `/ws`). When unset, the relay is unauthenticated (dev mode) and prints a loud warning at boot. |
| `SCHEDULER_ENABLED` | *(off)* | Set to `1` to enable the post scheduler and prompt scheduler — only on the live host. Default (unset) is OFF, so a test/dev relay can never publish scheduled work. |
| `EMBED_URL` | *(empty)* | Webhook URL for the optional external-dashboard iframe proxy (`/embed`, `/embed-asset/*`). Leave empty to disable those routes. The variable name is kept for backwards compatibility. |
| `WORKSPACE_BASE_PATH` | parent of `relay/` | Base directory scanned for `workspace-*` agent folders (approval queues). |
| `RELAY_STATE_DIR` | `relay/` | Directory for the relay's mutable state (JSON stores + device keypair). Set it (e.g. to a mounted volume) to keep state out of the code directory; the `*_PATH` vars below still win over it. |
| `INTEL_FEED_PATH` | `relay/intel-feed.json` | Where `/api/intel` reads and writes intel items. |
| `SOCIAL_FEED_PATH` | `relay/social-feed.json` | Social-post suggestion feed store. |
| `RECENT_SALES_PATH` | `relay/recent-sales.json` | Logged sales store. |
| `CONFIRMED_POSTS_PATH` | `relay/confirmed-posts.json` | Scheduled/confirmed social posts store. |
| `SCHEDULED_PROMPTS_PATH` | `relay/scheduled-prompts.json` | Scheduled prompts store. |
| `FB_PAGE_ID`, `FB_PAGE_ACCESS_TOKEN`, `META_APP_ID`, `META_APP_SECRET` | — | Meta/Facebook posting credentials (only needed if you use the social pipeline). |
| `IG_BUSINESS_ACCOUNT_ID` | — | Instagram business account id (social pipeline). |
| `WP_SITE_URL`, `WP_USERNAME`, `WP_APP_PASSWORD` | — | WordPress posting credentials (social pipeline). |

## How it works

```
Browser dashboard  ──HTTP/WS──▶  Relay (localhost:3001)  ──WebSocket──▶  OpenClaw Gateway (:18789)
   dashboard/index.html            relay/server.js          operator client protocol
```

- The **browser** loads `dashboard/index.html` (served statically by the relay) and talks only to the relay.
- The **relay** connects to the OpenClaw Gateway as an operator client using the documented WebSocket protocol (connect challenge → connect → hello-ok), polls health/sessions/presence, subscribes to real-time events, and forwards everything to connected browsers.
- On first run the relay **auto-creates a device keypair** (`relay/.device-keypair.json`) for Gateway authentication. That file is gitignored — never commit it.
- **`.env` is never committed.** The `.gitignore` excludes `.env`, the device keypair, `node_modules/`, backups, and all runtime state JSON files. Only the `.example` files in `relay/examples/` are meant to be committed.

## Notes & security

- **Set a token if the relay is reachable beyond localhost.** `RELAY_AUTH_TOKEN` gates every `/api/*`, `/mc/*`, `/openclaw/*` route and the `/ws` upgrade (constant-time compare). The approval-queue endpoints (`/api/approval-queues/*`) **write host files** — with no token set, anyone who can reach the port can edit them. Static dashboard assets stay public so the token prompt can load.
- **Bind carefully.** The relay binds to `127.0.0.1` (localhost only) by default. Set `RELAY_BIND=0.0.0.0` only if sandbox agents on your LAN need to reach it — and then always set `RELAY_AUTH_TOKEN`.
- **The Gateway token is the master key.** Anyone with `OC_TOKEN` controls your agents. Keep `.env` private.
- **Schedulers are off by default.** They only start when `SCHEDULER_ENABLED=1` — leave that unset for any test/dev relay so no scheduled post is published and no scheduled prompt is sent.
- **Runtime state is data, not source.** `dashboard-store.json`, `intel-feed.json`, `recent-sales.json`, `confirmed-posts.json`, `scheduled-prompts.json`, etc. are written by the relay and gitignored. Back them up yourself if you care about them. In Docker (or anywhere you set `RELAY_STATE_DIR`) they all live in that one state directory instead of `relay/`.
- **Approval queues** are read/write file queues under `workspace-*/APPROVAL_QUEUE/` next to the relay. The relay exposes them over HTTP for the dashboard — treat that surface as sensitive.

## Credits

- **[hls.js](https://github.com/video-dev/hls.js)** — bundled in `dashboard/vendor/hls.min.js` for HLS playback. Licensed under [Apache-2.0](https://github.com/video-dev/hls.js/blob/master/LICENSE).
- **`relay/world-sources.json`** — the world-news source list was adapted from [koala73/worldmonitor](https://github.com/koala73/worldmonitor).

## Related

- **The operating model behind this dashboard** — roles, delegation rules, the GPU board,
  the decision gate: <https://github.com/brian-ebarb/openclaw-ai-team>

## License

Released under the **MIT License** — see [LICENSE](LICENSE). Release history: [CHANGELOG.md](CHANGELOG.md).

## Support

If this dashboard or local relay saved you a weekend of wiring up the Gateway protocol, tips are welcome but never expected:

- **BTC:** `bc1q305mym0v0dc0fhxlhlrsxd75m6ux9a9czv2we5`


