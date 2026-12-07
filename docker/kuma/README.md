# Observability stack (profile `kuma`)

`docker compose --profile kuma up -d` starts three lightweight services
that together give “chain + machine” visibility:

| Service | Image | Port | Purpose |
|---------|-------|------|---------|
| `uptime-kuma` | `louislam/uptime-kuma:2` | `3001` | Uptime + push heartbeats |
| `beszel-hub` | `henrygd/beszel` | `8090` | System metrics UI (CPU/mem/disk/net/containers) |
| `beszel-agent` | `henrygd/beszel-agent` | host net | Host collector, pushes to Hub |

## Uptime Kuma monitors (source of truth)

| # | Name | Type | URL / Push Token | Interval |
|---|------|------|------------------|----------|
| 1 | `rpcstream monitoring` | `http` | `http://localhost:8080/healthz` | 60s |
| 2 | `rpcstream-block-push` | `push` | `http://localhost:3001/api/push/<token>` | 90s |

- **http**: staleness-aware `healthz` (200 OK → `Up`, 503 stalled → `Down`).
- **push**: every successful `Databricks` flush does `GET` to the Push URL
  with `msg=blocks {first}-{last}` (fire-and-forget, never blocks ingestion).
  Hover in Kuma then shows the last block range.

## First-time setup on a fresh host

```bash
# 1) Kuma monitors (idempotent)
./scripts/kuma-setup.sh
# → prints Push URL, e.g. http://localhost:3001/api/push/abc.../
# add it to ~/chainlake-flow/.env:
#   KUMA_PUSH_URL=http://localhost:3001/api/push/<token>

# 2) Beszel Hub → open http://<host>:8090, create admin, Add System →
# copy TOKEN and KEY, then add to .env:
#   BESZEL_TOKEN=<token>  BESZEL_KEY=<key>
# (Hub and Agent share the same .env)

docker compose --profile kuma up -d  # (re)create all three + rpcstream
```

The script is idempotent — re-running it never duplicates monitors.
The SQLite DBs (`uptime-data`, `beszel-data` volumes) remain the runtime
source of truth; this directory is the human-readable backup.

## Status Page

Create a Status Page in Kuma UI and add the two rpcstream monitors plus
a `Beszel` HTTP monitor (`http://localhost:8090`) — one public page then
shows “chain + machine” together.
