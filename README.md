# Chainlake Flow

Chainlake Flow is a blockchain ingestion runtime built around `rpcstream`.
It supports:

- realtime streaming from chainhead or from saved progress
- bounded historical backfill
- Kafka delivery with optional EOS
- **direct lakehouse delivery without Kafka**: Parquet files to S3-compatible
  storage (`parquet_s3`) or straight into a Databricks Unity Catalog volume
  (`databricks`)
- DLQ retry and replay
- EVM entity parsing and enrichment

The current primary target is low-latency blockchain ingestion over RPC, without requiring self-hosted archive nodes.

It uses an append-only, versioned data model with block_number + block_hash to represent chain state, similar to SCD Type 2 but extended for fork-aware history.

## Status

Current implementation is centered on:

- EVM chains (BSC and Ethereum verified end to end)
- three sinks selected by `pipeline.yaml` → `sink`, overridable with `SINK_TYPE` env:
  - `kafka` — Avro by default, with optional protobuf via Schema Registry
  - `parquet_s3` — Parquet objects on MinIO / SeaweedFS / any S3 API store
  - `databricks` — Parquet objects straight into a Unity Catalog volume via the Files API
- `commit_watermark` and `cursor_state` based recovery (Kafka topics for the
  kafka sink, a local JSON checkpoint file for the object-store sinks)

Planned or partial work exists for additional chains and sinks, but the README below reflects the current runnable system.

## Docker quickstart (no Kafka needed)

One command starts eRPC + S3 storage + rpcstream; realtime blocks land as
Parquet within a minute or two:

```bash
# S3-compatible storage (SeaweedFS stands in for MinIO here):
S3_ACCESS_KEY=minioadmin S3_SECRET_KEY=minioadmin \
  docker compose up -d --build

# ...or straight into Databricks (needs a volume + PAT, see below):
SINK_TYPE=databricks DATABRICKS_HOST=https://<ws>.cloud.databricks.com \
  DATABRICKS_TOKEN=dapi... ERPC_BASE_URL=http://clv001:30041 \
  docker compose up -d --build

docker compose logs -f rpcstream   # engine.processed rows, *_sink.flushed files
```

eRPC upstreams are rendered at container start from the public endpoint
catalog (https://evm-public-endpoints.erpc.cloud/), with a committed
snapshot fallback (`docker/erpc/upstreams.fallback.yaml`), so a dead catalog
can never break gateway startup. See `erpc.yaml` / `docker/erpc/`.

## CI images (push to main -> pull on VPS)

Pushing to `main` triggers GitHub Actions: it builds the rpcstream image and
pushes `:<sha>` plus `:latest` to Alibaba Cloud ACR (`.github/workflows/`).
Local `docker compose up --build` is only needed for dev validation.

On a VPS (e.g. clv001), run prebuilt images instead of building:

```bash
docker login <acr-registry>   # one time; see repo Settings -> Secrets for creds
RPCSTREAM_IMAGE=<acr-registry>/chainlake/chainlake-rpcstream:latest \
  docker compose pull rpcstream && docker compose up -d
```

`RPCSTREAM_IMAGE` overrides the default local image name; without it,
compose builds/uses the local image as before. The exact pull command for
each release is also printed in the Actions run summary.

## Install

From the repository root:

```bash
uv pip install -e .
```

Or with the project virtualenv:

```bash
source .venv/bin/activate
pip install -e .
```

After editable install, the main entrypoint is:

```bash
rpcstream
```

## Configuration

The single default runtime config lives at:

[pipeline.yaml](pipeline.yaml)

By default, `rpcstream` looks for `pipeline.yaml` in the current working directory.

Typical local usage is therefore:

```bash
cd chainlake-flow
rpcstream
```

If you run from another directory, pass the config explicitly:

```bash
rpcstream --config pipeline.yaml
```

Environment variables are loaded from the nearest `.env` discovered from the config path upward. For local environment switching, prefer one `pipeline.yaml` plus explicit env files loaded in the shell.

## CLI

The root command handles ingestion directly.

### Realtime from checkpoint

Resume from saved `commit_watermark` when present. If no checkpoint exists yet, start from the current chainhead.

```bash
rpcstream
```

Equivalent to:

```bash
rpcstream --from checkpoint
```

### Realtime from chainhead

Ignore saved progress and start from the current chainhead.

```bash
rpcstream --from chainhead
```

`--from latest` is still accepted as a compatibility alias, but `chainhead` is the canonical form.

### Realtime from a specific cursor

```bash
rpcstream --from 95000000 --entity block,transaction
```

### Bounded backfill

```bash
rpcstream --from 95000000 --to 95000100 --entity block,transaction
```

### Topic and schema initialization

```bash
rpcstream init
```

This is an optional environment-preparation step.
It creates the Kafka topics and pre-registers schema-registry definitions from
`pipeline.yaml`. The default format is `avro`, but `protobuf` is also
supported.
`rpcstream` can still start without it because schemas are auto-registered on
first use.

If you want protobuf instead of the default avro, set:

```yaml
kafka:
  schemaRegistry:
    type: protobuf
```

### Benchmark dashboard

`rpcstream benchmark` runs the benchmark path and renders a live dashboard.
 EOS is disabled by default unless you pass `--eos-enabled true`.
It shows:

- completion progress, ETA, and throughput
- cursor timestamps and chainhead observation details
- latency breakdown for fetch, process, enrich, decode, and end-to-end
- recent info-level logs from the run

![RPCStream progress dashboard](docs/rpcstream_progress_dashboard.png)

```bash
rpcstream benchmark --mode backfill --sink blackhole --eos-enabled false --output-file benchmark.json
rpcstream benchmark --mode realtime --sink kafka --eos-enabled true
rpcstream benchmark --mode backfill --sink kafka --eos-enabled true
```


### DLQ workflows

```bash
rpcstream dlq retry
rpcstream dlq replay --entity trace --status pending --stage processor --max-records 5
```

### Config inspection

```bash
rpcstream config validate
rpcstream config print
```

## Pipeline semantics

`pipeline.yaml` describes:

- sink selector (`sink: kafka | parquet_s3 | databricks`, or `SINK_TYPE` env)
- chain and network
- entities to ingest
- RPC endpoint and inflight settings (`ERPC_BASE_URL` env overrides `erpc.base_url`,
  e.g. a fast remote gateway over tailnet)
- object-store settings (`s3:` for `parquet_s3`, `databricks:` for `databricks`;
  credentials always come from env vars, never from the file)
- Kafka connection and topic pattern (only used by `sink: kafka`)
- schema registry settings (`enabled`, `type: avro|protobuf`, `url`)
- EOS settings
- telemetry

The runtime mode is inferred from `from` and `to`:

- `from: checkpoint` or `from: chainhead` or `from: <cursor>` with no `to`: realtime
- `from: <cursor>` with `to: <cursor>`: backfill

Example:

```yaml
sink: parquet_s3   # or kafka | databricks (SINK_TYPE env wins)

pipeline:
  from: "checkpoint"

chain:
  name: "ethereum"
  network: "mainnet"

entities:
  - "block"
  - "transaction"
  - "token_transfer"
  - "log"
```

## Sinks in detail

### parquet_s3 — Parquet on S3-compatible storage

Raw rows are buffered per entity and flushed as one Parquet object per
flush under hive-style keys:

```
{prefix}/chain=<chain>-<network>/entity=<entity>/event_date=<date>/part-<first>-<last>.parquet
```

Filenames carry the cursor range, so a reprocessed range overwrites the
same object (idempotent reruns; downstream bronze dedupes on
`(block_number, id)`). Flush cadence is bounded by rows, cursor span, or
time (`s3.flush_*`); delivery futures resolve on enqueue while durability
is enforced at checkpoint time (the checkpoint file only advances past
persisted objects).

Works against MinIO, SeaweedFS, RustFS, or real S3 — only the endpoint and
credentials change. The local stack (`docker-compose.yml`) runs SeaweedFS
on `:9000` with a filer file-browser on `:8888`.

### databricks — straight into a Unity Catalog volume

Same Parquet layout as `parquet_s3`, but uploaded with the Files API to
`/Volumes/<catalog>/<schema>/<volume>/...`, so Databricks SQL / dbt can
query the raw layer with no local Spark cluster. Verified flow: create the
volume once (`CREATE VOLUME raw.ethereum.landing`), mint a PAT (User
Settings -> Developer -> Access tokens), then run with the sink selected:

```bash
SINK_TYPE=databricks DATABRICKS_HOST=https://<ws>.cloud.databricks.com \
  DATABRICKS_TOKEN=dapi... docker compose up -d --build
```

Uploads cross the internet, so the defaults favor fewer, larger files than
the LAN-oriented S3 sink (`flush_interval_sec: 600`). The token is only
ever read from the environment and never logged or committed.

## Backfills with Prefect

Realtime ingestion runs 24/7 in docker compose. For **bounded historical
backfills** (a date or block range), use the Prefect flow instead of manual
commands — same code path (`run_ingest`), plus UI, retries, schedules, and
API triggers via Prefect Cloud (free Hobby tier is enough: 5 deployments).

One-time setup (needs a [Prefect Cloud](https://app.prefect.cloud) account):

```bash
export PREFECT_API_URL=https://api.prefect.cloud/api/accounts/<ACCT>/workspaces/<WS>
export PREFECT_API_KEY=pnu_...
prefect work-pool create clv001-process --type process
prefect deploy --all            # registers flows/backfill.py:backfill
```

Start the self-hosted worker (runs flow runs in-process, inherits the
compose env incl. sink + Databricks creds; backfills use a separate
checkpoint file so realtime progress is untouched):

```bash
docker compose --profile worker up -d prefect-worker
```

Then trigger from anywhere — Prefect UI, a schedule, or a Databricks
notebook:

```python
import os, requests
PREFECT_API_URL = "https://api.prefect.cloud/api/accounts/<ACCT>/workspaces/<WS>"
HEADERS = {"Authorization": f"Bearer {os.environ['PREFECT_API_KEY']}"}
DEPLOYMENT_ID = "<from `prefect deployment ls`>"

# by block range...
params = {"from_block": 26570000, "to_block": 26570100,
          "entities": ["block", "transaction", "log", "token_transfer"]}
# ...or by date range (auto-resolved to blocks via eRPC binary search)
# params = {"from_date": "2026-12-01", "to_date": "2026-12-07", "entities": [...]}

r = requests.post(f"{PREFECT_API_URL}/deployments/{DEPLOYMENT_ID}/create_flow_run",
                  json={"parameters": params}, headers=HEADERS, timeout=30)
print(r.json()["id"])   # flow run id; watch it in the Prefect UI
```

## Backfills with Prefect

Realtime ingestion runs 24/7 in docker compose. For **bounded historical
backfills** (a date or block range), use the Prefect flow instead of manual
commands — same code path (`run_ingest`), plus UI, retries, schedules, and
API triggers via Prefect Cloud (free Hobby tier is enough: 5 deployments).

One-time setup (needs a [Prefect Cloud](https://app.prefect.cloud) account):

```bash
export PREFECT_API_URL=https://api.prefect.cloud/api/accounts/<ACCT>/workspaces/<WS>
export PREFECT_API_KEY=pnu_...
prefect work-pool create clv001-process --type process
prefect deploy --all          # registers flows/backfill.py:backfill
```

Start the self-hosted worker (runs flow runs in-process, inherits the
compose env incl. sink + Databricks creds; backfills use a separate
checkpoint file so realtime progress is untouched):

```bash
docker compose --profile worker up -d prefect-worker
```

Then trigger from anywhere — Prefect UI, a schedule, or a Databricks
notebook:

```python
import os, requests
PREFECT_API_URL = "https://api.prefect.cloud/api/accounts/<ACCT>/workspaces/<WS>"
HEADERS = {"Authorization": f"Bearer {os.environ['PREFECT_API_KEY']}"}
DEPLOYMENT_ID = "<from `prefect deployment ls`>"

# by block range...
params = {"from_block": 26570000, "to_block": 26570100,
          "entities": ["block", "transaction", "log", "token_transfer"]}
# ...or by date range (auto-resolved to blocks via eRPC binary search)
# params = {"from_date": "2026-12-01", "to_date": "2026-12-07", "entities": [...]}

r = requests.post(f"{PREFECT_API_URL}/deployments/{DEPLOYMENT_ID}/create_flow_run",
                  json={"parameters": params}, headers=HEADERS, timeout=30)
print(r.json()["id"])   # flow run id; watch it in the Prefect UI
```

VPS auto-update: `docker compose --profile auto-update up -d` runs
Watchtower, which pulls the latest CI-built image on every push to `main`
(requires a one-time `docker login` to ACR on the host).

## Kafka topics

Applies to `sink: kafka` only (object-store sinks use Parquet paths instead,
see above).

For EVM, the runtime can produce topics such as:

- `bsc.raw_block`
- `bsc.enriched_transaction`
- `bsc.raw_logs`
- `bsc.raw_trace`
- `bsc.token_transfer`

Progress and recovery use:

- `bsc.commit_watermark`
- `bsc.cursor_state`
- `dlq.ingestion`

High-level meaning:

- `commit_watermark`: the last contiguous successfully committed cursor
- `cursor_state`: gap-only state used to explain and recover holes
- `dlq.ingestion`: failure records used for retry and replay

Detailed behavior is documented in:

[docs/watermark_recovery.md](docs/watermark_recovery.md)

## EOS and recovery

When Kafka EOS is enabled:

- business topic rows
- `cursor_state`
- `commit_watermark`

are committed transactionally.

When EOS is disabled, the same logical model is preserved, but commits are not atomic across topics.

The recovery rule is the same in both modes:

- the durable resume point is `commit_watermark`
- it only advances when all earlier cursors are contiguous and successful

## EVM entity model

Current EVM ingestion uses:

- internal entities under `rpcstream/adapters/evm/entities`
- parser + enrich stages
- final sink schema defined in `rpcstream/adapters/evm/schema.py`

Notable behaviors:

- `transaction` is emitted as `enriched_transaction`
- `receipt` is treated as an internal dependency and is not emitted as a final raw topic
- `log` and `trace` are enriched with block context

More detail:

[docs/pipeline.md](docs/pipeline.md)

## Repository layout

```text
chainlake-flow/
├── pipeline.yaml          # single pipeline file; `sink:` selects the target
├── docker-compose.yml     # erpc + seaweed + rpcstream (all sinks, one file)
├── erpc.yaml              # eRPC gateway config (upstreams rendered at start)
├── docker/
│   ├── erpc/              # upstream catalog renderer + template + snapshot
│   └── seaweed/           # S3-compatible storage image
├── docs/
├── tests/
├── scripts/
└── rpcstream/
    ├── adapters/
    ├── cli/
    ├── config/
    ├── ingestion/
    ├── planner/
    ├── runtime/
    ├── scheduler/
    ├── sinks/             # kafka/ | storage (parquet_s3, databricks)
    └── state/
```

## Useful docs

- [docs/README.md](docs/README.md)
- [docs/ingestion_flow.md](docs/ingestion_flow.md)
- [docs/watermark_recovery.md](docs/watermark_recovery.md)
- [docs/dlq.md](docs/dlq.md)
- [docs/async_rpc_scheduler.md](docs/async_rpc_scheduler.md)
- [docs/observability.md](docs/observability.md)

## Current focus

The project is currently optimized for:

- sub-second realtime ingestion latency
- low `ingestion_lag`
- deterministic recovery
- Kafka-native downstream integration
- direct lakehouse landing (Parquet on S3 / Databricks Volumes) for
  Spark + dbt medallion pipelines without operating Kafka

For BSC-style fast block intervals, the current architecture prioritizes stable realtime ingestion over maximum backfill throughput.
