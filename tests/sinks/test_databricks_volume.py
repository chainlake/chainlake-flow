"""Offline tests for DatabricksVolumeSink (transport stubbed, no network)."""

import asyncio

from rpcstream.sinks.kafka.schema import DLQ_SCHEMA, EntitySchema, FieldSchema
from rpcstream.sinks.storage.databricks_writer import DatabricksVolumeSink


BLOCK_SCHEMA = EntitySchema(
    entity="block",
    message_name="EvmBlock",
    fields=(
        FieldSchema("type", "string"),
        FieldSchema("number", "int64"),
        FieldSchema("hash", "string"),
        FieldSchema("block_timestamp", "int64"),
        FieldSchema("id", "string"),
        FieldSchema("ingest_timestamp", "int64"),
    ),
)


class FakeResponse:
    def __init__(self, status_code=200, text=""):
        self.status_code = status_code
        self.text = text


class FakeClient:
    """Stands in for httpx.Client; records PUTs, answers volume checks."""

    def __init__(self, volume_exists=True, authed=True):
        self.puts = []
        self.volume_exists = volume_exists
        self.authed = authed

    def get(self, url):
        if not self.authed:
            return FakeResponse(401, '{"error_code":"UNAUTHENTICATED"}')
        if "unity-catalog/volumes" in url:
            if self.volume_exists:
                return FakeResponse(200, "{}")
            return FakeResponse(404, '{"error_code":"NOT_FOUND"}')
        # Files API directory listing: 200 when the volume has content,
        # 404 when nothing was ever written under it.
        if self.volume_exists:
            return FakeResponse(200, '{"contents":[]}')
        return FakeResponse(404, '{"error_code":"NOT_FOUND"}')

    def put(self, url, content=None, headers=None):
        self.puts.append({"url": url, "size": len(content), "headers": headers})
        if not self.authed:
            return FakeResponse(401, '{"error_code":"UNAUTHENTICATED"}')
        return FakeResponse(200, "")

    def close(self):
        pass


def make_sink(**over):
    kw = dict(
        host="https://test.cloud.databricks.com",
        token="dapi-test",
        catalog="raw",
        schema="ethereum",
        volume="landing",
        prefix="raw",
        chain_slug="ethereum-mainnet",
        entity_schemas={"block": BLOCK_SCHEMA},
        topic_to_entity={"raw.test.bsc.raw_block": "block"},
        checkpoint_topic="test.checkpoint",
        state_topic="test.watermark_state",
        dlq_topic="test.dlq",
        dlq_schema=DLQ_SCHEMA,
        flush_max_blocks=10,
        flush_interval_sec=3600.0,
        flush_max_rows=1_000_000,
        checkpoint_path="/tmp/db-checkpoint.json",
    )
    kw.update(over)
    return DatabricksVolumeSink(**kw)


def run(coro):
    return asyncio.run(coro)


def fake_block(n):
    return {
        "type": "canonical",
        "number": n,
        "hash": f"0xhash{n}",
        "block_timestamp": 1767000000 + n * 12,
        "id": f"block-{n}",
        "ingest_timestamp": 1767000000000,
    }


def test_put_url_auth_and_overwrite(tmp_path):
    sink = make_sink(checkpoint_path=str(tmp_path / "ckpt.json"))
    client = FakeClient()
    sink._client = client
    sink._running = True

    async def go():
        fut = await sink.send(
            "raw.test.bsc.raw_block", [fake_block(100)], wait_delivery=True
        )
        assert fut.done()
        await sink.send_checkpoint(
            "test.checkpoint",
            {
                "cursor": 100,
                "status": "running",
                "updated_at_ms": 1,
                "pipeline": "p",
                "chain_uid": "evm:1",
                "chain_type": "evm",
                "network": "mainnet",
                "mode": "realtime",
                "primary_unit": "block",
                "entities": ["block"],
            },
        )
        await sink.close()

    run(go())

    data_puts = [p for p in client.puts if ".parquet?" in p["url"]]
    assert len(data_puts) == 1
    url = data_puts[0]["url"]
    assert url.startswith(
        "/api/2.0/fs/files/Volumes/raw/ethereum/landing/"
        "raw/chain=ethereum-mainnet/entity=block/"
    )
    assert url.endswith("?overwrite=true")
    assert "part-0000000100-0000000100.parquet" in url
    # auth header present on the client (merged into every request by httpx),
    # token never in URL
    assert data_puts[0]["headers"].get("Content-Type") == "application/octet-stream"
    assert "dapi-test" not in url
    # checkpoint mirrored into the volume too
    mirror = [p for p in client.puts if "_checkpoint/checkpoint.json?" in p["url"]]
    assert len(mirror) == 1
    assert "/_checkpoint/checkpoint.json?overwrite=true" in mirror[0]["url"]
    # local checkpoint file written as well
    import json

    payload = json.loads((tmp_path / "ckpt.json").read_text())
    assert payload["cursor"] == 100


def test_client_carries_bearer_auth():
    sink = make_sink()
    client = sink._build_client()
    try:
        assert client.headers["authorization"] == "Bearer dapi-test"
        assert str(client.base_url).rstrip("/") == "https://test.cloud.databricks.com"
    finally:
        client.close()


def test_missing_volume_fails_fast_with_create_statement():
    sink = make_sink()
    sink._client = FakeClient(volume_exists=False)
    try:
        sink._ensure_volume()
    except RuntimeError as exc:
        assert "CREATE VOLUME raw.ethereum.landing" in str(exc)
    else:
        raise AssertionError("expected RuntimeError for missing volume")


def test_bad_token_fails_fast_without_leaking_token():
    sink = make_sink()
    sink._client = FakeClient(authed=False)
    try:
        sink._ensure_volume()
    except RuntimeError as exc:
        msg = str(exc)
        assert "401" in msg
        assert "dapi-test" not in msg
    else:
        raise AssertionError("expected RuntimeError for bad token")


def test_dlq_goes_to_underscore_dlq_prefix():
    sink = make_sink()
    client = FakeClient()
    sink._client = client
    sink._running = True

    async def go():
        await sink.send("test.dlq", [{"cursor": 5, "entity": "block"}])
        await sink.close()

    run(go())
    urls = [p["url"] for p in client.puts]
    assert any("/entity=_dlq/" in u for u in urls), urls


def test_empty_prefix_has_no_leading_slash():
    sink = make_sink(prefix="")
    assert sink._key_prefix() == ""
    key = sink._object_key("block", [fake_block(1)], 100, 100)
    assert key == ("chain=ethereum-mainnet/entity=block/event_date=2025-12-29/"
                   "part-0000000100-0000000100.parquet")
    assert not key.startswith("/")
    sink2 = make_sink(prefix="raw")
    key2 = sink2._object_key("block", [fake_block(1)], 100, 100)
    assert key2.startswith("raw/chain=")
