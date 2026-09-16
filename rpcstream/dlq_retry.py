from __future__ import annotations

import asyncio
import os
import time

from rpcstream.app_runtime import build_runtime_stack
from rpcstream.ingestion.dlq import retry_delay_ms, should_retry_record
from rpcstream.sinks.kafka.dlq import UnifiedDlqKafkaClient

DEFAULT_RETRY_GROUP = "rpcstream-dlq-retry"


async def run_dlq_retry(
    *,
    config_path: str | None = None,
    config=None,
    group_id: str | None = None,
) -> None:
    config_path = config_path or os.getenv("PIPELINE_CONFIG", "pipeline.yaml")
    group_id = group_id or os.getenv("DLQ_RETRY_GROUP_ID", DEFAULT_RETRY_GROUP)

    stack = build_runtime_stack(
        config_path=config_path,
        config=config,
        with_tracker=False,
    )
    client = UnifiedDlqKafkaClient(
        topic=stack.runtime.topic_map.dlq,
        producer_config=stack.runtime.kafka.config,
        schema_registry_url=stack.runtime.kafka.schema_registry_url,
        schema_registry_type=stack.runtime.kafka.schema_registry_type or "protobuf",
        group_id=group_id,
        logger=stack.logger,
    )

    await stack.start()
    await stack.engine.sink.start()
    client.subscribe()

    # With ingestion sharded by entity (separate rpcstream Deployments each
    # configured with a disjoint entities: subset, isolated via
    # CheckpointIdentity's entities-tuple key), this retry worker's own
    # pipeline.yaml carries the same subset as the shard it belongs to. A
    # DLQ record's `entity` field is always drawn from a single shard's
    # engine (see engine._send_sink_failure_dlq), so it is always either a
    # subset of this worker's own entities, or entirely disjoint from them
    # (belongs to a different shard's retry worker instead). Reprocessing a
    # foreign-shard record here would resink entities this worker's engine
    # was never given data for, and -- worse -- complete it against this
    # worker's own watermark identity, which the *other* shard never reads,
    # leaving that shard's cursor stuck "failed" forever even though a
    # (wrong-identity) retry "succeeded". Skip and leave it for the shard
    # that actually owns it.
    own_entities = set(stack.runtime.entities)

    stack.logger.info(
        "dlq.retry_worker_started",
        topic=stack.runtime.topic_map.dlq,
        group_id=group_id,
        own_entities=sorted(own_entities),
    )

    # A cursor can have multiple DLQ records (one per entity that failed --
    # see engine._send_sink_failure_dlq's history) queued back when a single
    # sink hiccup timed out several entities' deliveries at once. Each record
    # independently triggers a full cursor reprocess+resink on retry, so
    # replaying every one of them for an already-succeeded cursor would keep
    # producing duplicate Kafka messages for as long as the backlog takes to
    # drain. Once a cursor has succeeded in this process, later records for
    # the same cursor are resolved without reprocessing.
    resolved_cursors: set[int] = set()

    # Loop observability (added after the 2026-09-16 incident, where this
    # worker silently committed 719 pending DLQ records over ~8h without a
    # single retry attempt or log line -- consumer lag stayed 0 so everything
    # looked healthy). Every decision is now logged, and a periodic heartbeat
    # makes a wedged/idle loop visible even when the DLQ is quiet.
    HEARTBEAT_INTERVAL_SEC = 300.0
    stats = {"polled": 0, "retried": 0, "succeeded": 0, "failed": 0,
             "skipped_not_retryable": 0, "skipped_foreign_entity": 0,
             "skipped_resolved": 0}
    last_heartbeat = time.monotonic()
    last_poll_at: float | None = None

    def maybe_heartbeat(force: bool = False) -> None:
        nonlocal last_heartbeat
        now = time.monotonic()
        if force or (now - last_heartbeat) >= HEARTBEAT_INTERVAL_SEC:
            last_heartbeat = now
            stack.logger.info(
                "dlq.retry_heartbeat",
                topic=stack.runtime.topic_map.dlq,
                group_id=group_id,
                last_poll_age_sec=(round(now - last_poll_at, 1)
                                   if last_poll_at is not None else None),
                **stats,
            )

    try:
        while True:
            try:
                message = await asyncio.to_thread(client.poll, 1.0)
            except Exception as e:
                # Poll errors previously propagated uncaught (crash) with no
                # record of what the loop last saw -- log then re-raise so
                # the traceback still surfaces.
                stack.logger.warn(
                    "dlq.retry_poll_error",
                    error_type=type(e).__name__,
                    error_message=str(e),
                    **stats,
                )
                raise
            if message is None:
                await asyncio.sleep(0.1)
                maybe_heartbeat()
                continue

            last_poll_at = time.monotonic()
            stats["polled"] += 1
            record = message.value
            if not should_retry_record(record):
                stats["skipped_not_retryable"] += 1
                stack.logger.warn(
                    "dlq.retry_skipped_not_retryable",
                    entity=record.get("entity"),
                    cursor=record.get("cursor"),
                    stage=record.get("stage"),
                    status=record.get("status"),
                    retry_count=record.get("retry_count", 0),
                    max_retry=record.get("max_retry", 0),
                    next_retry_at=record.get("next_retry_at"),
                )
                client.commit(message)
                maybe_heartbeat()
                continue

            record_entities = {e for e in (record.get("entity") or "").split(",") if e}
            if not record_entities <= own_entities:
                stats["skipped_foreign_entity"] += 1
                stack.logger.warn(
                    "dlq.retry_skipped_foreign_entity",
                    entity=record.get("entity"),
                    cursor=record.get("cursor"),
                    own_entities=sorted(own_entities),
                )
                client.commit(message)
                maybe_heartbeat()
                continue

            cursor = record.get("cursor")
            if cursor in resolved_cursors:
                stats["skipped_resolved"] += 1
                await stack.engine.mark_dlq_resolved(record)
                stack.logger.info(
                    "dlq.retry_skipped_already_resolved",
                    entity=record.get("entity"),
                    cursor=cursor,
                )
                client.commit(message)
                maybe_heartbeat()
                continue

            delay_ms = retry_delay_ms(record)
            if delay_ms > 0:
                await asyncio.sleep(delay_ms / 1000.0)

            stats["retried"] += 1
            success = await stack.engine.retry_dlq_record(record)
            if success:
                stats["succeeded"] += 1
                resolved_cursors.add(cursor)
                await stack.engine.mark_dlq_resolved(record)
                stack.logger.info(
                    "dlq.retry_succeeded",
                    entity=record.get("entity"),
                    cursor=record.get("cursor"),
                    retry_count=record.get("retry_count", 0),
                )
            else:
                stats["failed"] += 1
                stack.logger.warn(
                    "dlq.retry_failed",
                    entity=record.get("entity"),
                    cursor=record.get("cursor"),
                    retry_count=record.get("retry_count", 0) + 1,
                )

            client.commit(message)
            maybe_heartbeat()
    finally:
        client.close()
        await stack.engine.sink.close()
        await stack.close()


async def main() -> None:
    await run_dlq_retry()


def cli() -> None:
    asyncio.run(main())


if __name__ == "__main__":
    cli()
