"""Block-range helpers shared by backfill entrypoints.

Two ways to pick a range, exactly one required:
  block range:  from_block=... to_block=...
  date range:   from_date="2026-12-06" to_date="2026-12-06"  (UTC days)

Date ranges are resolved to block numbers with a binary search over
eth_getBlockByNumber, so the ingestion engine always sees plain block
cursors. No orchestration dependency here -- usable from Prefect flows,
cron pollers, or plain scripts.
"""

from __future__ import annotations

from datetime import datetime, timezone

ETH_RPC_TIMEOUT_SEC = 30.0


def _parse_day(value: str) -> int:
    """'YYYY-MM-DD' -> unix timestamp (UTC)."""
    try:
        dt = datetime.strptime(value.strip(), "%Y-%m-%d").replace(tzinfo=timezone.utc)
    except (ValueError, AttributeError) as exc:
        raise ValueError(f"expected YYYY-MM-DD, got {value!r}") from exc
    return int(dt.timestamp())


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
    if side not in ("from", "to"):
        raise ValueError("side must be 'from' or 'to'")
    day_start = _parse_day(date_str)
    target = day_start if side == "from" else day_start + 86400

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
