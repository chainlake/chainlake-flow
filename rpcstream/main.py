import asyncio
import os
import signal
from contextlib import suppress
from urllib.parse import urlparse
from confluent_kafka import Producer

from rpcstream.config.loader import load_pipeline_config
from rpcstream.config.resolver import resolve
from rpcstream.adapters import build_chain_adapter
from rpcstream.runtime.observability.provider import build_observability
from rpcstream.sinks.kafka.admin import KafkaTopicManager
from rpcstream.sinks.kafka.bootstrap import bootstrap_kafka_resources

from rpcstream.client.jsonrpc import JsonRpcClient
from rpcstream.scheduler.adaptive import AdaptiveRpcScheduler
from rpcstream.ingestion.engine import IngestionEngine
from rpcstream.sinks.kafka.producer import KafkaWriter
from rpcstream.planner.cursor_source import build_cursor_source
from rpcstream.state.checkpoint import (
    KafkaCheckpointReader,
    KafkaWatermarkStateReader,
    WatermarkManager,
    WatermarkStateRecord,
    build_checkpoint_identity,
)

from rpcstream.utils.logger import JsonLogger


def _append_no_proxy_hosts(hosts: list[str]) -> list[str]:
    clean_hosts = [host.strip() for host in hosts if host and host.strip()]
    if not clean_hosts:
        return []

    appended: list[str] = []
    for env_key in ("NO_PROXY", "no_proxy"):
        existing = [
            item.strip()
            for item in os.getenv(env_key, "").split(",")
            if item.strip()
        ]
        seen = set(existing)
        updated = list(existing)
        for host in clean_hosts:
            if host not in seen:
                updated.append(host)
                seen.add(host)
                if host not in appended:
                    appended.append(host)
        if updated:
            os.environ[env_key] = ",".join(updated)
    return appended


def _host_from_url(value: str | None) -> str | None:
    if not value:
        return None
    parsed = urlparse(value)
    return parsed.hostname


def _host_from_bootstrap_server(value: str) -> str | None:
    server = value.strip()
    if not server:
        return None
    if "://" in server:
        return _host_from_url(server)
    if server.startswith("["):
        end = server.find("]")
        return server[1:end] if end > 0 else None
    return server.rsplit(":", 1)[0] if ":" in server else server


def configure_local_proxy_bypass(runtime) -> list[str]:
    """Make local pipeline endpoints bypass shell-level HTTP proxies.

    Some Python clients do not honor CIDR entries in NO_PROXY. Adding exact
    hosts keeps Schema Registry/eRPC traffic local while preserving proxies for
    upstream RPC providers.
    """
    hosts: list[str] = []

    def add_host(host: str | None) -> None:
        if host and host not in hosts:
            hosts.append(host)

    for url in (
        getattr(runtime.client, "base_url", None),
        getattr(runtime.kafka, "schema_registry_url", None),
    ):
        add_host(_host_from_url(url))

    bootstrap_servers = getattr(runtime.kafka, "config", {}).get("bootstrap.servers", "")
    for server in str(bootstrap_servers).split(","):
        add_host(_host_from_bootstrap_server(server))

    return _append_no_proxy_hosts(hosts)


def install_shutdown_handlers(logger) -> asyncio.Event:
    shutdown_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    def request_shutdown(signal_name: str) -> None:
        if shutdown_event.is_set():
            return
        if logger:
            logger.warn(
                "runtime.shutdown_requested",
                signal=signal_name,
            )
        shutdown_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(
                sig,
                lambda _signum, _frame, name=sig.name: loop.call_soon_threadsafe(
                    request_shutdown,
                    name,
                ),
            )
        except (ValueError, RuntimeError):
            with suppress(NotImplementedError, RuntimeError):
                loop.add_signal_handler(sig, request_shutdown, sig.name)

    return shutdown_event


async def run_pipeline(*, config_path: str | None = None, config=None):
    if config is None:
        config_path = config_path or os.getenv("PIPELINE_CONFIG", "pipeline.yaml")
        config = load_pipeline_config(config_path)

    # Resolve config
    runtime = resolve(config)
    adapter = build_chain_adapter(runtime.chain.type)
    topic_maps = runtime.topic_map
    main_topics = topic_maps.main
    dlq_topics = topic_maps.dlq
    observability = build_observability(
        runtime.observability.config,
        runtime.pipeline.name,
        resource_attributes={"entities": ",".join(sorted(runtime.entities))},
    )
    logger = JsonLogger(
        level=config.logLevel,
        logger_provider=observability.get_logger_provider(),
    )
    shutdown_event = install_shutdown_handlers(logger)
    await observability.start()
    pipeline_start_cursor = runtime.pipeline.start_cursor
    schema_registry_enabled = getattr(
        runtime.kafka,
        "schema_registry_enabled",
        getattr(runtime.kafka, "protobuf_enabled", False),
    )
    schema_registry_type = getattr(
        runtime.kafka,
        "schema_registry_type",
        "protobuf" if getattr(runtime.kafka, "protobuf_enabled", False) else None,
    )
    logger.info(
        "runtime.startup_context",
        schema_registry_url=runtime.kafka.schema_registry_url,
        schema_registry_type=schema_registry_type,
        checkpoint_topic=runtime.checkpoint.topic,
        watermark_state_topic=runtime.checkpoint.watermark_state_topic,
        pipeline_start_cursor=pipeline_start_cursor,
        checkpoint_resume_enabled=(
            runtime.pipeline.mode == "backfill" or pipeline_start_cursor == "checkpoint"
        ),
    )
    bypass_hosts = configure_local_proxy_bypass(runtime)
    if bypass_hosts:
        logger.info(
            "runtime.proxy_bypass_configured",
            hosts=bypass_hosts,
        )

    client = None
    tracker = None
    watermark_manager = None
    checkpoint_reader = None
    state_reader = None
    checkpoint_identity = None
    resume_cursor = None
    state_records = {}
    checkpoint_resume_enabled = runtime.pipeline.mode == "backfill" or pipeline_start_cursor == "checkpoint"
    sink_type = getattr(runtime, "sink_type", "kafka") or "kafka"
    sink_writer = None
    
    try:
        internal_entities = getattr(runtime, "internal_entities", runtime.entities)

        client = JsonRpcClient(
            base_url=runtime.client.base_url,
            timeout_sec=runtime.client.timeout_sec,
            max_retries=runtime.client.max_retries,
            logger=logger,
            observability=observability,
        )
        
        # -------------------------
        # TRACKER
        # -------------------------
        if runtime.pipeline.mode == "realtime":
            tracker = adapter.build_tracker(
                client=client,
                poll_interval=runtime.tracker.poll_interval,
                websocket_url=runtime.tracker.websocket_url,
                logger=logger,
            )
            await tracker.start()
        
        # -------------------------
        # SCHEDULER
        # -------------------------

        scheduler = AdaptiveRpcScheduler(
            client,
            initial_inflight=runtime.scheduler.initial_inflight,
            max_inflight=runtime.scheduler.max_inflight,
            min_inflight=runtime.scheduler.min_inflight,
            latency_target_ms=runtime.scheduler.latency_target_ms,
            target_multiplier=runtime.scheduler.target_multiplier,
            queue_wait_target_ms=runtime.scheduler.queue_wait_target_ms,
            adjust_cooldown_windows=runtime.scheduler.adjust_cooldown_windows,
            circuit_breaker_enabled=runtime.scheduler.circuit_breaker_enabled,
            trip_consecutive_failures=runtime.scheduler.trip_consecutive_failures,
            trip_failure_rate=runtime.scheduler.trip_failure_rate,
            backoff_base_sec=runtime.scheduler.backoff_base_sec,
            backoff_max_sec=runtime.scheduler.backoff_max_sec,
            probe_budget=runtime.scheduler.probe_budget,
            logger=logger,
            observability=observability,
        )

        fetcher = adapter.build_fetcher(
            scheduler=scheduler,
            entities=internal_entities,
            logger=logger,
            tracker=tracker,
        )

        # -------------------------
        # CHECKPOINT
        # -------------------------
        checkpoint_identity = build_checkpoint_identity(runtime)
        if checkpoint_resume_enabled and sink_type == "kafka":
            checkpoint_reader = KafkaCheckpointReader(
                topic=runtime.checkpoint.topic,
                producer_config=runtime.kafka.config,
                identity=checkpoint_identity,
                schema_registry_url=(
                    runtime.kafka.schema_registry_url
                    if schema_registry_enabled
                    else None
                ),
                schema_registry_type=schema_registry_type or "protobuf",
                logger=logger,
            )
            logger.info(
                "checkpoint.load_started",
                topic=runtime.checkpoint.topic,
                key=checkpoint_reader.identity.key,
            )
            checkpoint_record = await asyncio.to_thread(checkpoint_reader.load)
            if checkpoint_record is not None:
                resume_cursor = checkpoint_record.cursor
            state_reader = KafkaWatermarkStateReader(
                topic=runtime.checkpoint.watermark_state_topic,
                producer_config=runtime.kafka.config,
                identity=checkpoint_identity,
                schema_registry_url=(
                    runtime.kafka.schema_registry_url
                    if schema_registry_enabled
                    else None
                ),
                schema_registry_type=schema_registry_type or "protobuf",
                logger=logger,
            )
            snapshot = (
                checkpoint_record.cursor_state_snapshot
                if checkpoint_record is not None
                else None
            )
            if snapshot:
                import json as _json
                snapshot_data = _json.loads(snapshot)
                if isinstance(snapshot_data, dict):
                    # New format: consumer positions {partition_str: offset}.
                    # Seek the state_reader consumer to these offsets so the
                    # first _refresh_loop call reads only records written after
                    # the checkpoint, skipping the full O(N) scan.
                    positions = {int(k): int(v) for k, v in snapshot_data.items()}
                    state_records = {}
                    await asyncio.to_thread(state_reader.fast_init, positions)
                else:
                    # Legacy format: list of inflight state records.
                    state_records = {
                        s["cursor"]: WatermarkStateRecord(
                            cursor=s["cursor"],
                            status=s["status"],
                            updated_at_ms=s["updated_at_ms"],
                            identity=checkpoint_identity,
                            error=s.get("error"),
                        )
                        for s in snapshot_data
                    }
                    await asyncio.to_thread(state_reader.fast_init)
                logger.info(
                    "watermark_state.loaded_from_snapshot",
                    topic=runtime.checkpoint.watermark_state_topic,
                    record_count=len(state_records),
                )
            else:
                state_records = await asyncio.to_thread(
                    state_reader.load, resume_cursor
                )
                logger.info(
                    "watermark_state.loaded",
                    topic=runtime.checkpoint.watermark_state_topic,
                    record_count=len(state_records),
                )

            if getattr(checkpoint_reader, "schema_missing", False) or getattr(
                state_reader, "schema_missing", False
            ):
                logger.warn(
                    "checkpoint.schema_reset_requested",
                    checkpoint_topic=runtime.checkpoint.topic,
                    watermark_state_topic=runtime.checkpoint.watermark_state_topic,
                    schema_registry_url=runtime.kafka.schema_registry_url,
                )
                topic_manager = KafkaTopicManager(
                    producer_config=runtime.kafka.config,
                    logger=logger,
                )
                await asyncio.to_thread(
                    topic_manager.delete_topics,
                    [runtime.checkpoint.topic, runtime.checkpoint.watermark_state_topic],
                )
                bootstrap_kafka_resources(runtime, adapter=adapter, logger=logger)
                resume_cursor = None
                state_records = {}
                checkpoint_reader = None
                state_reader = None

        if checkpoint_resume_enabled and sink_type in ("parquet_s3", "databricks"):
            from rpcstream.state.file_checkpoint import (
                FileCheckpointReader,
                FileWatermarkStateReader,
            )

            if sink_type == "parquet_s3":
                s3_mirror = (
                    runtime.s3.endpoint,
                    runtime.s3.bucket,
                    f"{runtime.s3.prefix}/_checkpoint/checkpoint.json",
                )
                checkpoint_path = runtime.s3.checkpoint_path
            else:
                s3_mirror = None
                checkpoint_path = runtime.databricks.checkpoint_path
            checkpoint_reader = FileCheckpointReader(
                path=checkpoint_path,
                identity=checkpoint_identity,
                s3_mirror=s3_mirror,
                logger=logger,
            )
            logger.info(
                "checkpoint.load_started",
                path=checkpoint_path,
                key=checkpoint_reader.identity.key,
            )
            checkpoint_record = await asyncio.to_thread(checkpoint_reader.load)
            if checkpoint_record is not None:
                resume_cursor = checkpoint_record.cursor
            state_reader = FileWatermarkStateReader(
                identity=checkpoint_identity,
                logger=logger,
            )
            logger.info(
                "checkpoint.loaded",
                resume_cursor=resume_cursor,
            )

        # -------------------------
        # PROCESSOR
        # -------------------------
        # Load processors dynamically based on the YAML configuration
        processors = adapter.build_processors(entities=internal_entities)
                
        
        # -------------------------
        # SINK (kafka | parquet_s3 | databricks)
        # -------------------------
        if sink_type == "parquet_s3":
            from rpcstream.sinks.kafka.schema import DLQ_SCHEMA
            from rpcstream.sinks.storage.parquet_writer import ParquetS3Sink

            topic_to_entity = {v: k for k, v in topic_maps.main.items()}
            parquet_sink = ParquetS3Sink(
                endpoint=runtime.s3.endpoint,
                bucket=runtime.s3.bucket,
                prefix=runtime.s3.prefix,
                access_key=runtime.s3.access_key,
                secret_key=runtime.s3.secret_key,
                region=runtime.s3.region,
                use_ssl=runtime.s3.use_ssl,
                chain_slug=f"{runtime.chain.name}-{runtime.chain.network}",
                entity_schemas=adapter.build_entity_schemas(),
                topic_to_entity=topic_to_entity,
                checkpoint_topic=runtime.checkpoint.topic,
                state_topic=runtime.checkpoint.watermark_state_topic,
                dlq_topic=topic_maps.dlq,
                dlq_schema=DLQ_SCHEMA,
                id_calculator=adapter.build_event_id_calculator(),
                time_calculator=adapter.build_event_time_calculator(),
                flush_max_blocks=runtime.s3.flush_max_blocks,
                flush_interval_sec=runtime.s3.flush_interval_sec,
                flush_max_rows=runtime.s3.flush_max_rows,
                checkpoint_path=runtime.s3.checkpoint_path,
                logger=logger,
            )
            # NOTE: the engine calls sink.start() itself (IngestionEngine.start),
            # which also launches the background flush loop. Do not start twice.
            sink_writer = parquet_sink
            eos_active = False
        elif sink_type == "databricks":
            from rpcstream.sinks.kafka.schema import DLQ_SCHEMA
            from rpcstream.sinks.storage.databricks_writer import (
                DatabricksVolumeSink,
            )

            db = runtime.databricks
            if not db.host or not db.token:
                raise RuntimeError(
                    "databricks sink needs DATABRICKS_HOST and DATABRICKS_TOKEN "
                    "in the environment (User Settings -> Developer -> "
                    "Access tokens). Nothing is committed to git."
                )
            topic_to_entity = {v: k for k, v in topic_maps.main.items()}
            databricks_sink = DatabricksVolumeSink(
                host=db.host,
                token=db.token,
                catalog=db.catalog,
                schema=db.schema,
                volume=db.volume,
                prefix=db.prefix,
                timeout_sec=600.0,
                chain_slug=f"{runtime.chain.name}-{runtime.chain.network}",
                entity_schemas=adapter.build_entity_schemas(),
                topic_to_entity=topic_to_entity,
                checkpoint_topic=runtime.checkpoint.topic,
                state_topic=runtime.checkpoint.watermark_state_topic,
                dlq_topic=topic_maps.dlq,
                dlq_schema=DLQ_SCHEMA,
                id_calculator=adapter.build_event_id_calculator(),
                time_calculator=adapter.build_event_time_calculator(),
                flush_max_blocks=db.flush_max_blocks,
                flush_interval_sec=db.flush_interval_sec,
                flush_max_rows=db.flush_max_rows,
                checkpoint_path=db.checkpoint_path,
                logger=logger,
            )
            # Same note as above: the engine starts the sink itself.
            sink_writer = databricks_sink
            eos_active = False
        else:
            producer = Producer(runtime.kafka.config)

            # raw_envelope produces plain JSON bytes; bypass Avro schema registry.
            raw_json_topics: set[str] = set()
            for entity in runtime.entities:
                if entity == "raw_envelope":
                    envelope_topic = topic_maps.main.get("raw_envelope")
                    if envelope_topic:
                        raw_json_topics.add(envelope_topic)

            kafka_write = KafkaWriter(
                producer=producer,
                id_calculator=adapter.build_event_id_calculator(),
                time_calculator=adapter.build_event_time_calculator(),
                logger=logger,
                config=runtime.kafka.streaming,
                producer_config=runtime.kafka.config,
                topic_maps=topic_maps,
                protobuf_enabled=runtime.kafka.protobuf_enabled,
                schema_registry_url=runtime.kafka.schema_registry_url,
                schema_registry_type=schema_registry_type,
                protobuf_topic_schemas=adapter.build_protobuf_topic_schemas(
                    topic_maps=topic_maps,
                    entities=runtime.entities,
                ),
                observability=observability,
                eos_enabled=runtime.kafka.eos_enabled,
                eos_init_timeout_sec=runtime.kafka.eos_init_timeout_sec,
                raw_json_topics=frozenset(raw_json_topics),
            )
            sink_writer = kafka_write
            eos_active = runtime.kafka.eos_enabled

        watermark_manager = WatermarkManager(
            sink=sink_writer,
            topic=runtime.checkpoint.topic,
            state_topic=runtime.checkpoint.watermark_state_topic,
            identity=checkpoint_identity,
            initial_cursor=resume_cursor,
            state_records=state_records,
            state_reader=state_reader,
            flush_interval_ms=runtime.checkpoint.flush_interval_ms,
            commit_batch_size=runtime.checkpoint.commit_batch_size,
            max_gap_age_sec=runtime.checkpoint.max_gap_age_sec,
            max_gap_count=runtime.checkpoint.max_gap_count,
            max_pending_completed=runtime.checkpoint.max_pending_completed,
            state_persist_window=runtime.checkpoint.state_persist_window,
            flush_on_advance=not eos_active,
            logger=logger,
            meter=observability.get_meter("rpcstream.watermark"),
        )

        # -------------------------
        # ENGINE
        # -------------------------
        engine = IngestionEngine(
            fetcher=fetcher,
            processors=processors,
            decoder=adapter.build_decoder(client=client),
            enricher=adapter.build_enricher(),
            sink=sink_writer,
            topics=main_topics,
            dlq_topic=dlq_topics,
            chain=runtime.chain,
            pipeline=runtime.pipeline,
            max_retry=runtime.client.max_retries,
            concurrency=runtime.engine.concurrency,
                    max_inflight=runtime.engine.max_inflight,
                    sink_failure_timeout_sec=runtime.engine.sink_failure_timeout_sec,
                    sink_cooldown_sec=runtime.engine.sink_cooldown_sec,
                    sink_inflight_cursors=runtime.engine.sink_inflight_cursors,
                    logger=logger,
            observability=observability,
            watermark_manager=watermark_manager,
            checkpoint_reader=checkpoint_reader,
            eos_enabled=eos_active,
        )
        
        # -------------------------
        # HEALTH ENDPOINT + RUN PIPELINE
        # -------------------------
        health_port = int(os.getenv("HEALTH_PORT", "8080") or "8080")
        health_task = None
        if health_port > 0:
            try:
                from rpcstream.utils.health import serve_health

                health_task = asyncio.create_task(
                    serve_health(engine, port=health_port)
                )
            except Exception:
                health_task = None
        cursor_source = build_cursor_source(
            runtime,
            tracker,
            observability=observability,
            resume_cursor=resume_cursor,
        )
        try:
            await engine.run_stream(cursor_source, shutdown_event=shutdown_event)
        finally:
            if health_task is not None:
                health_task.cancel()
                with suppress(asyncio.CancelledError):
                    await health_task
        
    finally:
        if tracker is not None:
            await tracker.stop()
        elif client is not None:
            await client.close()
        await observability.shutdown()
        if shutdown_event.is_set():
            logger.warn(
                "runtime.shutdown_complete",
            )


async def main():
    await run_pipeline()

def cli():
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
    
if __name__ == "__main__":
    cli()
