from typing import Optional

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, model_validator
from rpcstream.runtime.observability.config import ObservabilityConfig


class KafkaAuth(BaseModel):
    username_env: Optional[str] = None
    password_env: Optional[str] = None


class KafkaSsl(BaseModel):
    ca_path_env: Optional[str] = None


class KafkaConnection(BaseModel):
    bootstrap_servers: str
    security_protocol: Optional[str] = None
    sasl_mechanism: Optional[str] = None
    auth: KafkaAuth = Field(default_factory=KafkaAuth)
    ssl: KafkaSsl = Field(default_factory=KafkaSsl)


class KafkaCommon(BaseModel):
    topic_template: Optional[str] = None


class KafkaProducer(BaseModel):
    linger_ms: int
    batch_size: int
    compression_type: str = "zstd"


class KafkaStreaming(BaseModel):
    batch_size: int = 100
    flush_interval_ms: int = 20
    # Sink buffer between the engine workers and the single sink worker. At
    # ~9 enqueues/s the old 100-item cap was only ~11s of slack, so a short
    # broker hiccup saturated it and every send started timing out.
    queue_maxsize: int = 400
    # How long a producer waits for room in the sink queue before the batch is
    # reported as failed. Was hardcoded at 0.1s, which turned sub-second
    # backpressure into failed cursors (-> sink cooldown -> circuit breaker trip).
    enqueue_timeout_ms: int = 2000
    # Number of asyncio worker coroutines draining the sink queue. Each worker
    # offloads Avro encoding to a dedicated thread in a shared ThreadPoolExecutor
    # (n_sink_workers threads total), so up to N cursors encode in parallel while
    # produce() and poll() stay on the event-loop thread (no callback livelock).
    # Default 1 = single worker, backward-compatible. Set to 4 for the log shard
    # where the serial single-worker bottleneck previously capped throughput below
    # chain rate regardless of upstream concurrency.
    n_sink_workers: int = 1


class KafkaSchemaRegistry(BaseModel):
    enabled: bool = True
    type: str = "avro"
    url: str = Field(
        default="http://localhost:30081",
        validation_alias=AliasChoices("url", "schema_registry_url"),
    )

    @model_validator(mode="after")
    def validate_schema_registry(self):
        schema_type = str(self.type).strip().lower()
        if schema_type not in {"avro", "protobuf"}:
            raise ValueError("kafka.schemaRegistry.type must be avro or protobuf")
        self.type = schema_type

        url = str(self.url).strip()
        if not url:
            raise ValueError("kafka.schemaRegistry.url must not be empty")
        self.url = url

        return self


class KafkaEos(BaseModel):
    enabled: bool = False
    transactional_id_template: str = (
        "{pipeline}.{chain_uid}.{mode}.{entities}.{hostname}.{pid}"
    )
    init_timeout_sec: float = 30.0
    transaction_timeout_ms: int = 60000


class S3Config(BaseModel):
    """Object-storage sink (MinIO / S3-compatible) for the parquet writer.

    Credentials follow the repo convention: the config names the *env vars*,
    the values come from the environment (never commit secrets).
    """

    endpoint: str = "http://localhost:9000"
    bucket: str = "lakehouse"
    prefix: str = "raw"
    access_key_env: str = "S3_ACCESS_KEY"
    secret_key_env: str = "S3_SECRET_KEY"
    region: str = "us-east-1"
    use_ssl: bool = False
    # Flush policy. The engine can only advance the watermark past data that
    # has been PUT to S3, and it waits at most
    # ``engine.sink_failure_timeout_sec`` for each delivery future -- so keep
    # ``flush_interval_sec`` comfortably BELOW that timeout, otherwise every
    # cursor times out and is marked failed.
    flush_max_blocks: int = 600
    flush_interval_sec: float = 120.0
    flush_max_rows: int = 500_000
    # Local JSON checkpoint file (mount a volume on this path in docker/k8s).
    checkpoint_path: str = "./data/checkpoint.json"


class DatabricksConfig(BaseModel):
    """Databricks Unity Catalog Volumes sink for the parquet writer.

    Writes Parquet objects with the Files API to
    ``/Volumes/<catalog>/<schema>/<volume>/``. Create the volume once:
    ``CREATE VOLUME <catalog>.<schema>.<volume>;``
    Credentials follow the repo convention: the config names the *env vars*,
    the values come from the environment (never commit secrets).
    """

    host: str = ""
    host_env: str = "DATABRICKS_HOST"
    token_env: str = "DATABRICKS_TOKEN"
    catalog: str = "raw"
    schema_: str = Field(default="ethereum", alias="schema")
    volume: str = "landing"
    prefix: str = "raw"
    # Uploads cross the internet (not LAN), so default to fewer, larger
    # files than the S3 sink: flush every ~10 min or ~200 blocks.
    flush_max_blocks: int = 200
    flush_interval_sec: float = 600.0
    flush_max_rows: int = 500_000
    # Local JSON checkpoint file (mount a volume on this path in docker/k8s).
    checkpoint_path: str = "./data/checkpoint.json"

    model_config = ConfigDict(populate_by_name=True)


class KafkaConfig(BaseModel):
    connection: KafkaConnection
    common: KafkaCommon
    producer: KafkaProducer
    streaming: KafkaStreaming
    schemaRegistry: KafkaSchemaRegistry = Field(
        default_factory=KafkaSchemaRegistry,
        validation_alias=AliasChoices("schemaRegistry", "protobuf"),
    )
    eos: KafkaEos = Field(default_factory=KafkaEos)

    @model_validator(mode="before")
    @classmethod
    def migrate_legacy_schema_registry(cls, values):
        if not isinstance(values, dict):
            return values

        if "schemaRegistry" in values or "protobuf" not in values:
            return values

        legacy = values.get("protobuf") or {}
        if isinstance(legacy, BaseModel):
            legacy = legacy.model_dump()
        elif not isinstance(legacy, dict):
            legacy = dict(getattr(legacy, "__dict__", {}))

        migrated = dict(legacy)
        migrated.setdefault("type", "protobuf")

        copied = dict(values)
        copied["schemaRegistry"] = migrated
        return copied


class ChainConfig(BaseModel):
    uid: str
    type: str
    name: str
    network: str


class ErpcInflight(BaseModel):
    max_inflight: int
    latency_target_ms: int = 0
    min_inflight: int = 1
    initial_inflight: int | None = None
    target_multiplier: float = 3.0
    # Queue-wait budget (ms). The PRIMARY congestion signal is how long a request
    # waits for an admission slot, not the raw rpc_latency of one (possibly heavy)
    # request. 0 = adaptive (derived from the effective latency target).
    queue_wait_target_ms: int = 0
    # Contiguous windows a congestion/growth signal must persist before the
    # adaptive window reacts, so a single heavy-request latency spike cannot
    # collapse concurrency.
    adjust_cooldown_windows: int = 3
    # Failure-aware circuit breaker: pause admission (and collapse concurrency)
    # when the upstream is unhealthy, so a temporary fault can't saturate CPU /
    # memory / disk. Safe defaults; only trips on real sustained failures.
    circuit_breaker_enabled: bool = True
    trip_consecutive_failures: int = 5
    trip_failure_rate: float = 0.5
    backoff_base_sec: float = 1.0
    backoff_max_sec: float = 30.0
    probe_budget: int = 3

    @model_validator(mode="after")
    def validate_bounds(self):
        if self.latency_target_ms < 0:
            raise ValueError("erpc.inflight.latency_target_ms must be >= 0")
        if self.target_multiplier <= 0:
            raise ValueError("erpc.inflight.target_multiplier must be > 0")
        if self.min_inflight < 1:
            raise ValueError("erpc.inflight.min_inflight must be >= 1")
        if self.max_inflight < self.min_inflight:
            raise ValueError("erpc.inflight.max_inflight must be >= erpc.inflight.min_inflight")
        if self.initial_inflight is None:
            self.initial_inflight = max(self.min_inflight, max(1, self.max_inflight // 2))
        elif not (self.min_inflight <= self.initial_inflight <= self.max_inflight):
            raise ValueError(
                "erpc.inflight.initial_inflight must be between "
                "erpc.inflight.min_inflight and erpc.inflight.max_inflight"
            )
        if self.trip_consecutive_failures < 1:
            raise ValueError("erpc.inflight.trip_consecutive_failures must be >= 1")
        if not (0.0 < self.trip_failure_rate <= 1.0):
            raise ValueError("erpc.inflight.trip_failure_rate must be in (0, 1]")
        if self.backoff_base_sec <= 0:
            raise ValueError("erpc.inflight.backoff_base_sec must be > 0")
        if self.backoff_max_sec < self.backoff_base_sec:
            raise ValueError("erpc.inflight.backoff_max_sec must be >= backoff_base_sec")
        if self.probe_budget < 1:
            raise ValueError("erpc.inflight.probe_budget must be >= 1")
        if self.queue_wait_target_ms < 0:
            raise ValueError("erpc.inflight.queue_wait_target_ms must be >= 0")
        if self.adjust_cooldown_windows < 1:
            raise ValueError("erpc.inflight.adjust_cooldown_windows must be >= 1")
        return self


class ErpcConfig(BaseModel):
    project_id: str
    base_url: str
    timeout_sec: int
    max_retries: int
    inflight: ErpcInflight
    

class CheckpointConfig(BaseModel):
    topic: Optional[str] = None
    flush_interval_ms: int = 100
    commit_batch_size: int = 100

    # ---- Unresolved-gap policy -------------------------------------------
    # The contiguous watermark can only advance while every cursor below it is
    # in _completed. One cursor that never succeeds (e.g. repeated sink
    # delivery timeouts) therefore pins the watermark *forever*, and every
    # structure that is released on advance -- _completed, _state_versions,
    # and the persisted checkpoint itself -- grows without bound. Observed in
    # production: 41 permanently failed cursors pinned the watermark for 3.3
    # days while the engine kept ingesting, growing RSS ~112 MB/day until the
    # container OOMKilled, and every restart then replayed the whole stale
    # range and OOMKilled again in ~86s.
    #
    # A gap older than max_gap_age_sec (or a gap set larger than
    # max_gap_count) is force-resolved: treated as consumed so the watermark
    # can move past it. This accepts an explicit, logged, alertable data hole
    # for those cursors instead of wedging the pipeline; backfill the logged
    # range with the backfill/DLQ-replay tooling afterwards.
    #
    # 0 disables either bound (not recommended for realtime pipelines).
    max_gap_age_sec: float = 900.0
    max_gap_count: int = 1000

    # Bound on cursors that completed but cannot be committed because the walk
    # is blocked by a cursor that will never complete at all -- a *hole*, not a
    # failure, so it never appears in _failed and the gap bounds above don't
    # see it. Observed live on the derived pipeline: gap_count stayed 0 while
    # _completed grew to 11,858 entries and the watermark sat pinned at
    # 119,315,828, which in turn made requires_cursor_state() true for every
    # new cursor and wrote ~10 rows/s into watermark_state forever (the reason
    # that topic kept growing after the canonical side was already at 0).
    #
    # When the pending set exceeds this, the blocking cursor is treated as
    # consumed so the watermark jumps to the true contiguous completion
    # frontier (almost all of those cursors really were processed -- only the
    # one hole is skipped) and the range is logged as an accepted data hole.
    #
    # 0 disables the bound.
    max_pending_completed: int = 0

    # Only persist a per-cursor `completed` state row (and its later tombstone)
    # when the cursor is more than this many blocks ahead of the next
    # uncommitted cursor. 0 keeps the historical behaviour (persist whenever
    # cursor > next_cursor), which writes ~one row per processed block and one
    # tombstone per committed block, growing the watermark_state topic by
    # ~2 records/block forever. A small window still covers genuine
    # out-of-order completions (the in-process _completed set already handles
    # the in-flight window) while keeping the topic, its cold-start scan, and
    # its live-key count bounded.
    state_persist_window: int = 0

    @model_validator(mode="after")
    def validate_gap_policy(self):
        if self.max_gap_age_sec < 0:
            raise ValueError("checkpoint.max_gap_age_sec must be >= 0")
        if self.max_gap_count < 0:
            raise ValueError("checkpoint.max_gap_count must be >= 0")
        if self.max_pending_completed < 0:
            raise ValueError("checkpoint.max_pending_completed must be >= 0")
        if self.state_persist_window < 0:
            raise ValueError("checkpoint.state_persist_window must be >= 0")
        return self


class PipelineConfigModel(BaseModel):
    name: str | None = None
    mode: str | None = None
    from_: str | int | None = Field(default=None, alias="from")
    to: str | int | None = None
    checkpoint: CheckpointConfig = Field(default_factory=CheckpointConfig)

    @model_validator(mode="after")
    def validate_mode_fields(self):
        mode = _infer_pipeline_mode(self.from_, self.to, self.mode)
        self.mode = mode

        if self.name is not None:
            name = str(self.name).strip()
            if not name:
                raise ValueError("pipeline.name must not be empty")
            self.name = name

        if self.from_ is None:
            raise ValueError("pipeline.from is required")

        if mode == "realtime":
            if self.to is not None:
                raise ValueError("pipeline.to is not allowed in realtime mode")
            if isinstance(self.from_, str):
                start_value = self.from_.strip().lower()
                if start_value == "latest":
                    start_value = "chainhead"
                if start_value not in {"chainhead", "checkpoint"}:
                    _parse_cursor_value(start_value, "pipeline.from")
                self.from_ = start_value
            else:
                _parse_cursor_value(self.from_, "pipeline.from")
            return self

        start_cursor = _parse_cursor_value(self.from_, "pipeline.from")
        end_cursor = _parse_cursor_value(self.to, "pipeline.to")
        if start_cursor > end_cursor:
            raise ValueError("pipeline.from must be <= pipeline.to in backfill mode")
        self.from_ = start_cursor
        self.to = end_cursor
        return self

class TrackerConfig(BaseModel):
    poll_interval: float = 0.5
    websocket_url: str | None = None

    @model_validator(mode="after")
    def validate_poll_interval(self):
        if self.poll_interval <= 0:
            raise ValueError("tracker.poll_interval must be > 0")
        if self.websocket_url is not None:
            websocket_url = str(self.websocket_url).strip()
            if not websocket_url:
                self.websocket_url = None
            elif not websocket_url.startswith(("ws://", "wss://")):
                raise ValueError("tracker.websocket_url must start with ws:// or wss://")
            else:
                self.websocket_url = websocket_url
        return self


class EngineConfig(BaseModel):
    concurrency: int = 0
    # Sink (Kafka) health: when delivery hangs/fails, pause pulling new cursors
    # so we don't generate unbounded failed work. Bounds checkpoint-task growth.
    sink_failure_timeout_sec: float = 10.0
    sink_cooldown_sec: float = 15.0
    # Max cursors concurrently in the sink pipeline (enqueued but not yet
    # delivery-confirmed). Bounds sink-queue depth so a slow-but-alive sink is
    # backpressured at the cursor boundary instead of filling the queue and
    # timing every queued delivery out at sink_failure_timeout_sec.
    sink_inflight_cursors: int = 2

    @model_validator(mode="after")
    def validate_concurrency(self):
        if self.concurrency < 0:
            raise ValueError("engine.concurrency must be >= 0 (0 = adaptive)")
        if self.sink_failure_timeout_sec <= 0:
            raise ValueError("engine.sink_failure_timeout_sec must be > 0")
        if self.sink_cooldown_sec <= 0:
            raise ValueError("engine.sink_cooldown_sec must be > 0")
        if self.sink_inflight_cursors < 1:
            raise ValueError("engine.sink_inflight_cursors must be >= 1")
        return self


class PipelineConfig(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    logLevel: str
    pipeline: PipelineConfigModel
    chain: ChainConfig
    entities: list[str]
    erpc: ErpcConfig
    tracker: TrackerConfig = Field(default_factory=TrackerConfig)
    engine: EngineConfig = Field(default_factory=EngineConfig)
    checkpoint: CheckpointConfig = Field(default_factory=CheckpointConfig)
    kafka: KafkaConfig
    # Sink selector: "kafka" (default, unchanged behaviour), "parquet_s3"
    # (write Parquet objects to MinIO/S3, resume from a local JSON file),
    # or "databricks" (write Parquet objects to a UC Volume via Files API).
    sink: str = "kafka"
    s3: S3Config = Field(default_factory=S3Config)
    databricks: DatabricksConfig = Field(default_factory=DatabricksConfig)
    observability: ObservabilityConfig = Field(
        default_factory=ObservabilityConfig,
        alias="telemetry",
    )

    @model_validator(mode="after")
    def validate_sink(self):
        sink = str(self.sink or "kafka").strip().lower()
        if sink not in {"kafka", "parquet_s3", "databricks"}:
            raise ValueError("sink must be 'kafka', 'parquet_s3' or 'databricks'")
        self.sink = sink
        return self


def _parse_cursor_value(value, field_name: str) -> int:
    if value is None:
        raise ValueError(f"{field_name} is required")

    if isinstance(value, int):
        if value < 0:
            raise ValueError(f"{field_name} must be >= 0")
        return value

    text = str(value).strip()
    if not text:
        raise ValueError(f"{field_name} must not be empty")

    number = int(text)
    if number < 0:
        raise ValueError(f"{field_name} must be >= 0")
    return number


def _infer_pipeline_mode(from_value, to_value, explicit_mode: str | None) -> str:
    inferred = "backfill" if to_value is not None else "realtime"
    if explicit_mode is None:
        return inferred

    mode = str(explicit_mode).strip().lower()
    if mode not in {"realtime", "backfill"}:
        raise ValueError("pipeline.mode must be either 'realtime' or 'backfill'")
    if mode != inferred:
        raise ValueError(
            f"pipeline.mode={mode!r} conflicts with pipeline.from/pipeline.to inferred mode {inferred!r}"
        )
    return mode
