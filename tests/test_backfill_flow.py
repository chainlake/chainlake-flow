"""Offline tests for the backfill flow helpers (no network, no Prefect Cloud)."""

import sys
import types

# prefect requires Python <=3.13 and the repo image pins 3.11; the sandbox
# runs 3.14, so stub the three decorators used by flows/backfill.py.
_prefect = types.ModuleType("prefect")


def _identity_decorator(*dargs, **dkwargs):
    def wrap(fn):
        fn._prefect_stub_kwargs = dkwargs
        return fn

    if dargs and callable(dargs[0]) and len(dargs) == 1 and not dkwargs:
        return wrap(dargs[0])
    return wrap


_prefect.flow = _identity_decorator
_prefect.task = _identity_decorator
_prefect.get_run_logger = lambda: types.SimpleNamespace(
    info=print, warning=print, error=print
)
sys.modules.setdefault("prefect", _prefect)

import httpx
import pytest

from flows.backfill import resolve_date_to_block, resolve_range


def _mock_rpc(timestamps: dict[int, int], head: int):
    """httpx.MockTransport serving eth_getBlockByNumber/blockNumber."""

    def handler(request: httpx.Request) -> httpx.Response:
        import json as _json

        payload = _json.loads(request.content.decode())
        if payload["method"] == "eth_blockNumber":
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": hex(head)})
        n = int(payload["params"][0], 16)
        ts = timestamps.get(n)
        result = None if ts is None else {"number": hex(n), "timestamp": hex(ts)}
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": result})

    return httpx.MockTransport(handler)


def _patched_client(monkeypatch, timestamps, head=1000):
    transport = _mock_rpc(timestamps, head)
    real_client = httpx.Client

    def _factory(*args, **kwargs):
        kwargs.setdefault("transport", transport)
        kwargs.setdefault("base_url", "http://x")
        return real_client(*args, **kwargs)

    monkeypatch.setattr(httpx, "Client", _factory)


def test_resolve_range_block_mode():
    assert resolve_range(
        from_block=100, to_block=109, from_date=None, to_date=None,
        erpc_base_url="http://x",
    ) == (100, 109)


def test_resolve_range_rejects_both_modes():
    with pytest.raises(ValueError, match="not both"):
        resolve_range(from_block=1, to_block=2, from_date="2026-01-01",
                      to_date="2026-01-02", erpc_base_url="http://x")


def test_resolve_range_rejects_neither():
    with pytest.raises(ValueError, match="not neither"):
        resolve_range(from_block=None, to_block=None, from_date=None,
                      to_date=None, erpc_base_url="http://x")


def test_resolve_range_rejects_half_open():
    with pytest.raises(ValueError, match="need both from_block"):
        resolve_range(from_block=1, to_block=None, from_date=None,
                      to_date=None, erpc_base_url="http://x")
    with pytest.raises(ValueError, match="need both from_date"):
        resolve_range(from_block=None, to_block=None, from_date="2026-01-01",
                      to_date=None, erpc_base_url="http://x")


def test_resolve_range_rejects_empty():
    with pytest.raises(ValueError, match="empty range"):
        resolve_range(from_block=200, to_block=100, from_date=None,
                      to_date=None, erpc_base_url="http://x")


def test_resolve_date_to_block(monkeypatch):
    # 12s blocks starting 2026-01-01T00:00:00Z at block 0
    base = 1767225600
    timestamps = {n: base + n * 12 for n in range(0, 1000)}
    _patched_client(monkeypatch, timestamps, head=999)
    # 2026-01-02 starts at ts base+86400 -> block 7200/12=... 86400/12 = 7200 > head
    # use small numbers instead: day containing blocks 0..9 => 1970-01-01
    small = {n: n * 12 for n in range(0, 100)}
    _patched_client(monkeypatch, small, head=99)
    assert resolve_date_to_block("1970-01-01", "http://x", side="from") == 0
    # day 1970-01-01 spans ts [0, 86400): blocks 0..7199, capped by head
    assert resolve_date_to_block("1970-01-01", "http://x", side="to") == 99
    # a far-future day clamps to head on "from" side
    assert resolve_date_to_block("2030-01-01", "http://x", side="from") == 99


def test_resolve_range_date_mode(monkeypatch):
    small = {n: n * 12 for n in range(0, 100)}
    _patched_client(monkeypatch, small, head=99)
    fb, tb = resolve_range(
        from_block=None, to_block=None,
        from_date="1970-01-01", to_date="1970-01-01",
        erpc_base_url="http://x",
    )
    assert (fb, tb) == (0, 99)
