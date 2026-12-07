# Uptime Kuma monitors (source of truth)

This directory is the **config-as-code** for the two Kuma monitors used by
`docker-compose.yml` (`--profile kuma`).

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
./scripts/kuma-setup.sh
# → prints Push URL, e.g. http://localhost:3001/api/push/abc.../ 
# add it to ~/chainlake-flow/.env:
#   KUMA_PUSH_URL=http://localhost:3001/api/push/<token>
docker compose --profile kuma up -d  # (re)create rpcstream to pick up the env
```

The script is idempotent — re-running it never duplicates monitors.
The SQLite DB (`uptime-data` volume) remains the runtime source of truth;
this directory is the human-readable backup.
