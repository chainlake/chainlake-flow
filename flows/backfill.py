"""Prefect backfill flow: bounded historical ingestion into any sink.

Two equivalent ways to pick the range (exactly one required):
  block range:  from_block=... to_block=...
  date range:   from_date="2026-12-06" to_date="2026-12-06"  (UTC days)

Date ranges are resolved to block numbers with a binary search over
eth_getBlockByNumber against the worker's eRPC endpoint, so the engine
itself always sees plain block cursors. The sink (kafka | parquet_s3 |
databricks) comes from the worker environment, exactly like a manual run.
"""

from __future__ import annotations

import os

from prefect import flow, get_run_logger, task

from rpcstream.cli.common import default_config_path
from rpcstream.cli.ingest import run_ingest
from rpcstream.utils.block_range import resolve_range

DEFAULT_ENTITIES = ["block", "transaction", "log", "token_transfer"]


@task(retries=2, retry_delay_seconds=60, retry_jitter_factor=0.5)
def run_backfill_task(
    config_path: str,
    from_block: int,
    to_block: int,
    entities: list[str],
) -> dict:
    run_ingest(
        config_path=config_path,
        from_value=from_block,
        to_value=to_block,
        entity=entities,
        engine_concurrency=None,
    )
    return {
        "from_block": from_block,
        "to_block": to_block,
        "entities": entities,
        "block_count": to_block - from_block + 1,
    }


@flow(name="chainlake-backfill", log_prints=True)
def backfill(
    from_block: int | None = None,
    to_block: int | None = None,
    from_date: str | None = None,
    to_date: str | None = None,
    entities: list[str] | None = None,
) -> dict:
    """Bounded historical ingestion. Pick a range by blocks OR by dates.

    - from_block / to_block: integer block numbers, inclusive.
    - from_date / to_date: "YYYY-MM-DD" UTC days, inclusive; resolved to
      block numbers against the worker's eRPC endpoint.
    - entities: e.g. ["block", "transaction", "log", "token_transfer"].
    """
    logger = get_run_logger()
    erpc_base = os.getenv("ERPC_BASE_URL", "http://localhost:4000").rstrip("/")
    entity_list = list(entities) if entities else list(DEFAULT_ENTITIES)
    fb, tb = resolve_range(
        from_block=from_block,
        to_block=to_block,
        from_date=from_date,
        to_date=to_date,
        erpc_base_url=erpc_base,
    )
    logger.info(
        "backfill range resolved: blocks %d..%d (%d blocks), entities=%s",
        fb,
        tb,
        tb - fb + 1,
        ",".join(entity_list),
    )
    config_path = os.getenv("PIPELINE_CONFIG", default_config_path())
    return run_backfill_task(
        config_path=config_path,
        from_block=fb,
        to_block=tb,
        entities=entity_list,
    )
