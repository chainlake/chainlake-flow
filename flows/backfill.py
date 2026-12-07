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
from datetime import datetime, timezone

from prefect import flow, get_run_logger, task

from rpcstream.cli.common import default_config_path
from rpcstream.cli.ingest import run_ingest

DEFAULT_ENTITIES = ["block", "transaction", "log", "token_transfer"]

ETH_RPC_TIMEOUT_SEC = 30.0


def _parse_day(value: str) -> int:
    """'YYYY-MM-DD' -> unix timestamp (UTC)."""
    try:
        dt = datetime.strptime(value.strip(), "%Y-%m-%d").replace(tzinfo=timezone.utc)
    except (ValueError, AttributeError) as exc:
        raise ValueError(f"expected YYYY-MM-DD, got {value!r}") from exc
    return int(dt.timestamp())


def _rpc_block_timestamp(client, base_url: str, number: int) -> int | None:
    """Block timestamp (unix sec) or None if the block is unavailable."""
    import json as _json

    body = _json.dumps(
        {
            "jsonrpc": "2.0",
            "method": "eth_getBlockByNumber",
            "params": [hex(number), False],
            "id": 1,
        }
    ).encode()
    req = client.build_request(
        "POST",
        f"{base_url.rstrip('/')}/main/evm/1",
        content=body,
        headers={"Content-Type": "application/json"},
    )
    resp = client.send(req)
    resp.raise_for_status()
    payload = _json.loads(resp.content.decode())
    result = payload.get("result")
    if not result:
        return None
    return int(result["timestamp"], 16)


def resolve_date_to_block(
    date_str: str, erpc_base_url: str, *, side: str, chain: str = "ethereum"
) -> int:
    """Map a UTC day to a block number via binary search.

    side="from" -> first block with timestamp >= day start.
    side="to"   -> last block with timestamp < next-day start.
    """
    import httpx

    if chain != "ethereum":
        raise ValueError(f"date ranges currently support ethereum only, got {chain!r}")
    day_start = _parse_day(date_str)
    target = day_start if side == "from" else day_start + 86400
    if side not in ("from", "to"):
        raise ValueError("side must be 'from' or 'to'")

    with httpx.Client(timeout=ETH_RPC_TIMEOUT_SEC) as client:
        head = int(_rpc_block_number(client, erpc_base_url), 16)
        if target <= 0:
            return 0
        lo, hi = 0, head
        if side == "from":
            # first block with timestamp >= target
            while lo < hi:
                mid = (lo + hi) // 2
                ts = _rpc_block_timestamp(client, erpc_base_url, mid)
                if ts is None or ts < target:
                    lo = mid + 1
                else:
                    hi = mid
            return min(lo, head)
        else:
            # last block with timestamp < target
            while lo < hi:
                mid = (lo + hi + 1) // 2
                ts = _rpc_block_timestamp(client, erpc_base_url, mid)
                if ts is not None and ts < target:
                    lo = mid
                else:
                    hi = mid - 1
            return max(lo, 0)


def _rpc_block_number(client, base_url: str) -> str:
    import json as _json

    body = _json.dumps(
        {"jsonrpc": "2.0", "method": "eth_blockNumber", "params": [], "id": 1}
    ).encode()
    req = client.build_request(
        "POST",
        f"{base_url.rstrip('/')}/main/evm/1",
        content=body,
        headers={"Content-Type": "application/json"},
    )
    resp = client.send(req)
    resp.raise_for_status()
    return _json.loads(resp.content.decode())["result"]


def resolve_range(
    *,
    from_block: int | None,
    to_block: int | None,
    from_date: str | None,
    to_date: str | None,
    erpc_base_url: str,
) -> tuple[int, int]:
    """Validate inputs and return an inclusive (from_block, to_block) pair."""
    by_block = from_block is not None or to_block is not None
    by_date = bool((from_date or "").strip()) or bool((to_date or "").strip())
    if by_block == by_date:
        raise ValueError(
            "provide either a block range (from_block+to_block) or a date "
            "range (from_date+to_date, YYYY-MM-DD), not both and not neither"
        )
    if by_date:
        if not (from_date and to_date):
            raise ValueError("date ranges need both from_date and to_date")
        resolved_from = resolve_date_to_block(from_date, erpc_base_url, side="from")
        resolved_to = resolve_date_to_block(to_date, erpc_base_url, side="to")
    else:
        if from_block is None or to_block is None:
            raise ValueError("block ranges need both from_block and to_block")
        resolved_from, resolved_to = int(from_block), int(to_block)
    if resolved_from < 0 or resolved_to < 0:
        raise ValueError("block numbers must be >= 0")
    if resolved_from > resolved_to:
        raise ValueError(
            f"empty range: from {resolved_from} > to {resolved_to} "
            "(nothing to ingest)"
        )
    return resolved_from, resolved_to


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
