from __future__ import annotations

from dataclasses import dataclass

from confluent_kafka import Producer

from rpcstream.adapters import build_chain_adapter
from rpcstream.client.jsonrpc import JsonRpcClient
from rpcstream.config.loader import load_pipeline_config
from rpcstream.config.resolver import resolve
from rpcstream.ingestion.engine import IngestionEngine
from rpcstream.runtime.observability.provider import build_observability
from rpcstream.scheduler.adaptive import AdaptiveRpcScheduler
from rpcstream.sinks.kafka.producer import KafkaWriter
from rpcstream.state.checkpoint import (
    KafkaCheckpointReader,
    KafkaWatermarkStateReader,
    WatermarkManager,
    build_checkpoint_identity,
)
from rpcstream.utils.logger import JsonLogger
from rpcstream.utils.throttle import ThrottledLogger


@dataclass
class RuntimeStack:
    config: object
    runtime: object
    logger: JsonLogger
    observability: object
    client: JsonRpcClient
    tracker: object | None
    engine: IngestionEngine
    resume_cursor: int | None = None

    async def start(self) -> None:
        await self.observability.start()
        if self.tracker is not None:
            await self.tracker.start()

    async def close(self) -> None:
        if self.tracker is not None:
            await self.tracker.stop()
        else:
            await self.client.close()
        await self.observability.shutdown()


def build_runtime_stack(
    *,
    config_path: str | None = None,
    config: object | None = None,
    with_tracker: bool,
) -> RuntimeStack:
    if config is None:
        if config_path is None:
            raise ValueError("config_path is required when config is not provided")
        config = load_pipeline_config(config_path)
    runtime = resolve(config)
    adapter = build_chain_adapter(runtime.chain.type)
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
    observability = build_observability(
        runtime.observability.config,
        runtime.pipeline.name,
        resource_attributes={"entities": ",".join(sorted(runtime.entities))},
    )
    logger = JsonLogger(
        level=config.logLevel,
        logger_provider=observability.get_logger_provider(),
    )
    # Rate-limit repetitive error/warn lines so a failure storm can't saturate
    # disk I/O. All components below share this wrapped logger.
    logger = ThrottledLogger(logger)

    client = JsonRpcClient(
        base_url=runtime.client.base_url,
        timeout_sec=runtime.client.timeout_sec,
        max_retries=runtime.client.max_retries,
        logger=logger,
        observability=observability,
    )
    tracker = None
    if with_tracker and runtime.pipeline.mode == "realtime":
        tracker = adapter.build_tracker(
            client=client,
            poll_interval=runtime.tracker.poll_interval,
            websocket_url=runtime.tracker.websocket_url,
            logger=logger,
        )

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
    internal_entities = getattr(runtime, "internal_entities", runtime.entities)
    fetcher = adapter.build_fetcher(
        scheduler=scheduler,
        entities=internal_entities,
        logger=logger,
        tracker=tracker,
    )
    watermark_manager = None
    checkpoint_reader = None
    state_reader = None
    checkpoint_identity = None
    resume_cursor = None
    state_records = {}
    pipeline_start_cursor = getattr(runtime.pipeline, "start_cursor", "checkpoint")
    checkpoint_resume_enabled = (
        runtime.pipeline.mode == "backfill"
        or pipeline_start_cursor == "checkpoint"
    )
    sink_type = getattr(runtime, "sink_type", "kafka") or "kafka"
    sink_writer = None
    eos_active = sink_type == "kafka" and runtime.kafka.eos_enabled
    producer_config = dict(runtime.kafka.config)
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
        checkpoint_record = checkpoint_reader.load()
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
        # Pass the resume cursor so the reader drops already-committed records
        # while scanning instead of materialising the whole state topic first.
        state_records = state_reader.load(resume_cursor)
    processors = adapter.build_processors(entities=internal_entities)
    if sink_type == "parquet_s3":
        from rpcstream.sinks.kafka.schema import DLQ_SCHEMA
        from rpcstream.sinks.storage.parquet_writer import ParquetS3Sink
        from rpcstream.state.file_checkpoint import (
            FileCheckpointReader,
            FileWatermarkStateReader,
        )

        if checkpoint_resume_enabled:
            s3_mirror = (
                runtime.s3.endpoint,
                runtime.s3.bucket,
                f"{runtime.s3.prefix}/_checkpoint/checkpoint.json",
            )
            checkpoint_reader = FileCheckpointReader(
                path=runtime.s3.checkpoint_path,
                identity=checkpoint_identity,
                s3_mirror=s3_mirror,
                logger=logger,
            )
            checkpoint_record = checkpoint_reader.load()
            if checkpoint_record is not None:
                resume_cursor = checkpoint_record.cursor
            state_reader = FileWatermarkStateReader(
                identity=checkpoint_identity,
                logger=logger,
            )
        topic_to_entity = {v: k for k, v in runtime.topic_map.main.items()}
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
            dlq_topic=runtime.topic_map.dlq,
            dlq_schema=DLQ_SCHEMA,
            id_calculator=adapter.build_event_id_calculator(),
            time_calculator=adapter.build_event_time_calculator(),
            flush_max_blocks=runtime.s3.flush_max_blocks,
            flush_interval_sec=runtime.s3.flush_interval_sec,
            flush_max_rows=runtime.s3.flush_max_rows,
            checkpoint_path=runtime.s3.checkpoint_path,
            logger=logger,
        )
        sink_writer = parquet_sink
    elif sink_type == "databricks":
        from rpcstream.sinks.kafka.schema import DLQ_SCHEMA
        from rpcstream.sinks.storage.databricks_writer import (
            DatabricksVolumeSink,
        )
        from rpcstream.state.file_checkpoint import (
            FileCheckpointReader,
            FileWatermarkStateReader,
        )

        db = runtime.databricks
        if checkpoint_resume_enabled:
            checkpoint_reader = FileCheckpointReader(
                path=db.checkpoint_path,
                identity=checkpoint_identity,
                s3_mirror=None,
                logger=logger,
            )
            checkpoint_record = checkpoint_reader.load()
            if checkpoint_record is not None:
                resume_cursor = checkpoint_record.cursor
            state_reader = FileWatermarkStateReader(
                identity=checkpoint_identity,
                logger=logger,
            )
        if not db.host or not db.token:
            raise RuntimeError(
                "databricks sink needs DATABRICKS_HOST and DATABRICKS_TOKEN "
                "in the environment."
            )
        topic_to_entity = {v: k for k, v in runtime.topic_map.main.items()}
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
            dlq_topic=runtime.topic_map.dlq,
            dlq_schema=DLQ_SCHEMA,
            id_calculator=adapter.build_event_id_calculator(),
            time_calculator=adapter.build_event_time_calculator(),
            flush_max_blocks=db.flush_max_blocks,
            flush_interval_sec=db.flush_interval_sec,
            flush_max_rows=db.flush_max_rows,
            checkpoint_path=db.checkpoint_path,
            logger=logger,
        )
        sink_writer = databricks_sink
    # Kafka path (skipped when another sink branch already built the sink).
    # Topics that should be written as raw JSON bytes (no Avro schema registry).
    # raw_envelope is the canonical-fetch output topic; checkpoint/watermark
    # topics are NOT included so they keep their Avro encoding.
    raw_json_topics: set[str] = set()
    for entity in runtime.entities:
        if entity == "raw_envelope":
            envelope_topic = runtime.topic_map.main.get("raw_envelope")
            if envelope_topic:
                raw_json_topics.add(envelope_topic)

    kafka_writer = None
    if sink_writer is None:
        producer = Producer(producer_config)
        kafka_writer = KafkaWriter(
            producer=producer,
            id_calculator=adapter.build_event_id_calculator(),
            time_calculator=adapter.build_event_time_calculator(),
            logger=logger,
            config=runtime.kafka.streaming,
            producer_config=producer_config,
            topic_maps=runtime.topic_map,
            protobuf_enabled=runtime.kafka.protobuf_enabled,
            schema_registry_url=runtime.kafka.schema_registry_url,
            schema_registry_type=schema_registry_type,
            protobuf_topic_schemas=adapter.build_protobuf_topic_schemas(
                topic_maps=runtime.topic_map,
                entities=runtime.entities,
            ),
            observability=observability,
            eos_enabled=eos_active,
            eos_init_timeout_sec=runtime.kafka.eos_init_timeout_sec,
            raw_json_topics=frozenset(raw_json_topics),
        )
        sink_writer = kafka_writer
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
    engine = IngestionEngine(
        fetcher=fetcher,
        processors=processors,
        decoder=adapter.build_decoder(client=client),
        enricher=adapter.build_enricher(),
        sink=sink_writer,
        topics=runtime.topic_map.main,
        dlq_topic=runtime.topic_map.dlq,
        chain=runtime.chain,
        pipeline=runtime.pipeline,
        max_retry=runtime.client.max_retries,
        concurrency=runtime.engine.concurrency,
        max_inflight=runtime.engine.max_inflight,
        sink_failure_timeout_sec=runtime.engine.sink_failure_timeout_sec,
        sink_cooldown_sec=runtime.engine.sink_cooldown_sec,
        logger=logger,
        observability=observability,
        watermark_manager=watermark_manager,
        checkpoint_reader=checkpoint_reader,
        eos_enabled=eos_active,
    )

    return RuntimeStack(
        config=config,
        runtime=runtime,
        logger=logger,
        observability=observability,
        client=client,
        tracker=tracker,
        engine=engine,
        resume_cursor=resume_cursor,
    )
