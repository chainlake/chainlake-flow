import asyncio
from types import SimpleNamespace

import pytest

from rpcstream import dlq_retry


class _StopLoop(Exception):
    """Sentinel to unwind run_dlq_retry's `while True` deterministically
    once the fake client's preset messages are exhausted."""


async def _noop_async():
    return None


class FakeMessage:
    def __init__(self, value):
        self.value = value


class FakeDlqClient:
    def __init__(self, messages):
        self._messages = list(messages)
        self.committed = []

    def subscribe(self):
        pass

    def poll(self, timeout):
        if not self._messages:
            raise _StopLoop()
        return self._messages.pop(0)

    def commit(self, message):
        self.committed.append(message)

    def close(self):
        pass


class FakeEngine:
    def __init__(self):
        self.retried = []
        self.resolved = []
        self.sink = SimpleNamespace(start=_noop_async, close=_noop_async)

    async def retry_dlq_record(self, record):
        self.retried.append(record)
        return True

    async def mark_dlq_resolved(self, record):
        self.resolved.append(record)


class FakeStack:
    def __init__(self, engine, entities=("block", "transaction", "log", "token_transfer")):
        self.engine = engine
        self.runtime = SimpleNamespace(
            topic_map=SimpleNamespace(dlq="dlq.ingestion"),
            kafka=SimpleNamespace(config={}, schema_registry_url=None, schema_registry_type=None),
            entities=list(entities),
        )
        self.logger = SimpleNamespace(info=lambda *a, **k: None, warn=lambda *a, **k: None)

    async def start(self):
        return None

    async def close(self):
        return None


def test_dlq_retry_skips_records_owned_by_a_different_shard(monkeypatch):
    """With ingestion sharded by entity (separate Deployments each with a
    disjoint entities: subset), each retry worker mirrors its own shard's
    entity list. Reprocessing a DLQ record for an entity outside that list
    would resink data this worker's engine has no processor for, and would
    complete it against this worker's own watermark identity -- which the
    shard that actually owns that entity never reads, leaving its cursor
    stuck "failed" forever. A record for a foreign shard's entity must be
    left untouched (committed, not retried, not resolved) for that other
    shard's own retry worker to pick up."""
    engine = FakeEngine()
    stack = FakeStack(engine, entities=("block", "transaction"))
    monkeypatch.setattr(dlq_retry, "build_runtime_stack", lambda **kwargs: stack)

    records = [
        {"entity": "log", "cursor": 7, "status": "pending", "retry_count": 0, "max_retry": 3, "next_retry_at": None},
        {"entity": "transaction", "cursor": 8, "status": "pending", "retry_count": 0, "max_retry": 3, "next_retry_at": None},
    ]
    fake_client = FakeDlqClient([FakeMessage(r) for r in records])
    monkeypatch.setattr(dlq_retry, "UnifiedDlqKafkaClient", lambda **kwargs: fake_client)

    with pytest.raises(_StopLoop):
        asyncio.run(dlq_retry.run_dlq_retry(config={}))

    assert [r["cursor"] for r in engine.retried] == [8]
    assert [r["cursor"] for r in engine.resolved] == [8]
    assert len(fake_client.committed) == 2


def test_dlq_retry_skips_already_resolved_cursor(monkeypatch):
    """A cursor can have multiple per-entity DLQ records queued (see
    engine._send_sink_failure_dlq's history: a sink hiccup that timed out
    several entities' deliveries at once used to fan out one DLQ record per
    entity for the same cursor). retry_dlq_record/_run_one always
    reprocesses and resinks the *whole* cursor regardless of which entity a
    record names, so replaying a second record for an already-succeeded
    cursor would just re-produce duplicate Kafka messages for entities that
    already landed. The retry worker must resolve later records for a
    cursor it has already succeeded on without reprocessing them."""
    engine = FakeEngine()
    stack = FakeStack(engine)
    monkeypatch.setattr(dlq_retry, "build_runtime_stack", lambda **kwargs: stack)

    records = [
        {"entity": "block", "cursor": 42, "status": "pending", "retry_count": 0, "max_retry": 3, "next_retry_at": None},
        {"entity": "log", "cursor": 42, "status": "pending", "retry_count": 0, "max_retry": 3, "next_retry_at": None},
    ]
    fake_client = FakeDlqClient([FakeMessage(r) for r in records])
    monkeypatch.setattr(dlq_retry, "UnifiedDlqKafkaClient", lambda **kwargs: fake_client)

    with pytest.raises(_StopLoop):
        asyncio.run(dlq_retry.run_dlq_retry(config={}))

    assert [r["entity"] for r in engine.retried] == ["block"]
    assert [r["entity"] for r in engine.resolved] == ["block", "log"]
    assert len(fake_client.committed) == 2


class RecordingLogger:
    def __init__(self):
        self.infos = []
        self.warns = []

    def info(self, *args, **kwargs):
        self.infos.append((args, kwargs))

    def warn(self, *args, **kwargs):
        self.warns.append((args, kwargs))


def test_dlq_retry_logs_not_retryable_skip(monkeypatch):
    """Regression test for the 2026-09-16 incident: the worker silently
    committed 719 pending DLQ records (consumer lag stayed 0, zero log lines
    in 5 days) because the not-retryable and foreign-entity skip paths
    committed without logging. Every skip must now warn with the record
    identity so a dead retry loop can never look healthy again."""
    engine = FakeEngine()
    stack = FakeStack(engine)
    logger = RecordingLogger()
    stack.logger = logger
    monkeypatch.setattr(dlq_retry, "build_runtime_stack", lambda **kwargs: stack)

    records = [
        # exhausted budget -> not retryable
        {"entity": "block", "cursor": 1, "stage": "rpc", "status": "pending",
         "retry_count": 3, "max_retry": 3, "next_retry_at": None},
        # foreign shard entity
        {"entity": "nope", "cursor": 2, "stage": "rpc", "status": "pending",
         "retry_count": 0, "max_retry": 3, "next_retry_at": None},
    ]
    fake_client = FakeDlqClient([FakeMessage(r) for r in records])
    monkeypatch.setattr(dlq_retry, "UnifiedDlqKafkaClient", lambda **kwargs: fake_client)

    with pytest.raises(_StopLoop):
        asyncio.run(dlq_retry.run_dlq_retry(config={}))

    assert engine.retried == []
    assert len(fake_client.committed) == 2
    warn_names = [args[0] for args, _ in logger.warns]
    assert "dlq.retry_skipped_not_retryable" in warn_names
    assert "dlq.retry_skipped_foreign_entity" in warn_names
    # skip warnings carry the record identity for triage
    skipped_kwargs = [kw for args, kw in logger.warns
                      if args[0] == "dlq.retry_skipped_not_retryable"][0]
    assert skipped_kwargs["cursor"] == 1
    assert skipped_kwargs["status"] == "pending"


def test_dlq_retry_waits_for_due_instead_of_skipping(monkeypatch):
    """A record whose only blocker is a future next_retry_at must be waited
    on and then retried -- not committed as skipped. (2026-09-16: 38 fresh
    records were skipped-not-due within ~1s of production, committed, and
    lost forever.)"""
    import time as time_mod

    engine = FakeEngine()
    stack = FakeStack(engine)
    monkeypatch.setattr(dlq_retry, "build_runtime_stack", lambda **kwargs: stack)

    due_at = int(time_mod.time() * 1000) + 80
    records = [
        {"entity": "block", "cursor": 9, "stage": "rpc", "status": "pending",
         "retry_count": 0, "max_retry": 3, "next_retry_at": due_at},
    ]
    fake_client = FakeDlqClient([FakeMessage(r) for r in records])
    monkeypatch.setattr(dlq_retry, "UnifiedDlqKafkaClient", lambda **kwargs: fake_client)

    with pytest.raises(_StopLoop):
        asyncio.run(dlq_retry.run_dlq_retry(config={}))

    assert [r["cursor"] for r in engine.retried] == [9]
    assert [r["cursor"] for r in engine.resolved] == [9]
    assert len(fake_client.committed) == 1


def test_dlq_retry_caps_far_future_due_wait(monkeypatch):
    """A garbage far-future next_retry_at must not wedge the serial loop:
    the wait is capped, then the record is skipped loudly and committed."""
    import time as time_mod

    engine = FakeEngine()
    stack = FakeStack(engine)
    logger = RecordingLogger()
    stack.logger = logger
    monkeypatch.setattr(dlq_retry, "build_runtime_stack", lambda **kwargs: stack)
    monkeypatch.setattr(dlq_retry, "DLQ_MAX_DUE_WAIT_MS", 50)

    records = [
        {"entity": "block", "cursor": 10, "stage": "rpc", "status": "pending",
         "retry_count": 0, "max_retry": 3,
         "next_retry_at": int(time_mod.time() * 1000) + 10 ** 12},
    ]
    fake_client = FakeDlqClient([FakeMessage(r) for r in records])
    monkeypatch.setattr(dlq_retry, "UnifiedDlqKafkaClient", lambda **kwargs: fake_client)

    with pytest.raises(_StopLoop):
        asyncio.run(dlq_retry.run_dlq_retry(config={}))

    assert engine.retried == []
    assert len(fake_client.committed) == 1
    warn_names = [args[0] for args, _ in logger.warns]
    assert "dlq.retry_skipped_due_wait_exceeded" in warn_names
