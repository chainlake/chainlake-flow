# build runtime configs (kafka, rpc)
import os
import socket

from rpcstream.adapters import build_chain_adapter
from rpcstream.runtime.topic import (
    TopicMaps,
    build_checkpoint_topic,
    build_topics,
    build_unified_dlq_topic,
    build_watermark_state_topic,
    normalize_entity,
)

from .schema import PipelineConfig
from .naming import build_pipeline_name
from .profiles.store import get_chain_profile


def build_kafka_config(cfg: PipelineConfig) -> dict:
    kafka = cfg.kafka
    connection = kafka.connection

    result = {
        "bootstrap.servers": os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS",
            connection.bootstrap_servers,
        ),
    }
    if connection.security_protocol:
        result["security.protocol"] = os.getenv(
            "KAFKA_SECURITY_PROTOCOL",
            connection.security_protocol,
        )

    if connection.sasl_mechanism:
        result["sasl.mechanism"] = os.getenv(
            "KAFKA_SASL_MECHANISM",
            connection.sasl_mechanism,
        )

    username_env = connection.auth.username_env
    password_env = connection.auth.password_env
    if username_env:
        username = os.getenv(username_env)
        if username:
            result["sasl.username"] = username
    if password_env:
        password = os.getenv(password_env)
        if password:
            result["sasl.password"] = password

    ca_path_env = connection.ssl.ca_path_env
    if ca_path_env:
        ca_path = os.getenv(ca_path_env)
        if ca_path:
            result["ssl.ca.location"] = ca_path

    # -------------------------
    # Producer tuning
    # -------------------------
    result["linger.ms"] = kafka.producer.linger_ms
    result["batch.size"] = kafka.producer.batch_size
    result["compression.type"] = os.getenv(
        "KAFKA_COMPRESSION_TYPE",
        kafka.producer.compression_type,
    )

    # Bound the internal producer buffer so a broker outage can't make librdkafka
    # buffer up to ~1GB and exhaust memory. The sink already applies backpressure
    # (BufferError) once this is full. setdefault lets operators override.
    result.setdefault("queue.buffering.max.messages", 5000)
    result.setdefault("queue.buffering.max.kbytes", 32768)
    # BSC raw_envelope rows embed the full block JSON + receipts JSON, which can
    # exceed 1MB for blocks with many transactions.  The librdkafka default of
    # 1 048 576 bytes rejects these client-side before they reach the broker;
    # 10 MB covers the largest blocks observed in production.
    result.setdefault("message.max.bytes", 10485760)

    if kafka.eos.enabled:
        result["enable.idempotence"] = True
        result["acks"] = "all"
        result["transactional.id"] = build_transactional_id(cfg)
        result["transaction.timeout.ms"] = kafka.eos.transaction_timeout_ms

    return result


def build_transactional_id(cfg: PipelineConfig) -> str:
    template = cfg.kafka.eos.transactional_id_template
    entities = ",".join(sorted(cfg.entities))
    chain_uid = getattr(cfg.chain, "uid", None)
    if not chain_uid:
        chain_uid = get_chain_profile(cfg.chain.name, cfg.chain.network).chain_uid
    pipeline_name = getattr(cfg.pipeline, "name", None) or build_pipeline_name(
        chain_name=cfg.chain.name,
        network=cfg.chain.network,
        mode=cfg.pipeline.mode,
        from_value=cfg.pipeline.from_,
        to_value=cfg.pipeline.to,
    )
    return template.format(
        pipeline=pipeline_name,
        chain_uid=chain_uid,
        chain_type=cfg.chain.type,
        chain_name=cfg.chain.name,
        network=cfg.chain.network,
        mode=cfg.pipeline.mode,
        entities=entities,
        hostname=os.getenv("HOSTNAME", socket.gethostname()),
        pid=os.getpid(),
        pod_uid=os.getenv("POD_UID", ""),
    )


def build_schema_registry_config(cfg: PipelineConfig):
    schema_registry = getattr(cfg.kafka, "schemaRegistry", None)
    default_type = "avro"
    if schema_registry is None:
        schema_registry = getattr(cfg.kafka, "protobuf", None)
        if schema_registry is not None:
            default_type = "protobuf"
    if schema_registry is None or not getattr(schema_registry, "enabled", True):
        return None

    registry_type = os.getenv(
        "KAFKA_SCHEMA_REGISTRY_TYPE",
        getattr(schema_registry, "type", default_type),
    )
    raw = (
        os.getenv("KAFAK_SCHEMA_REGISTRY")
        or os.getenv("KAFKA_SCHEMA_REGISTRY")
        or getattr(schema_registry, "url", None)
        or getattr(schema_registry, "schema_registry_url", None)
    )
    if not raw:
        return None
    if raw.startswith(("http://", "https://")):
        url = raw
    else:
        url = f"https://{raw}"
    return {
        "enabled": True,
        "type": str(registry_type).strip().lower() or "avro",
        "url": url,
    }


def build_schema_registry_url(cfg: PipelineConfig) -> str | None:
    settings = build_schema_registry_config(cfg)
    if settings is None:
        return None
    return settings["url"]


def build_topic_maps(cfg, adapter=None) -> TopicMaps:
    """
    Convert TopicSet → engine-compatible maps
    """
    adapter = adapter or build_chain_adapter(cfg.chain.type)

    topics = {}

    for entity in adapter.resolve_sink_entities(cfg.entities):
        normalized = normalize_entity(entity)
        topic_set = build_topics(cfg, normalized, adapter=adapter)

        topics[normalized] = topic_set.main

    return TopicMaps(
        main=topics,
        dlq=build_unified_dlq_topic(cfg),
        checkpoint=build_checkpoint_topic(cfg),
        watermark_state=build_watermark_state_topic(cfg),
    )


def build_erpc_endpoint(cfg) -> str:
    profile = get_chain_profile(cfg.chain.name, cfg.chain.network)
    chain_type = profile.chain_type
    chain_id = profile.chain_uid.split(":")[-1]
    suffix = f"{cfg.erpc.project_id}/{chain_type}/{chain_id}"

    # Explicit endpoint override (e.g. a remote eRPC over tailnet). Follows
    # the same env-override convention as KAFKA_* / S3_* settings. The
    # project path suffix is still appended, so set only scheme+host(+port).
    override = os.getenv("ERPC_BASE_URL")
    if override and override.strip():
        return f"{override.strip().rstrip('/')}/{suffix}"

    return f"{cfg.erpc.base_url}/{suffix}"


def build_s3_config(cfg: PipelineConfig) -> dict:
    """Resolve the object-storage sink config (env overrides like kafka)."""
    s3 = cfg.s3

    def env(name: str | None, default: str | None = None) -> str | None:
        if not name:
            return default
        return os.getenv(name, default)

    return {
        "endpoint": os.getenv("S3_ENDPOINT", s3.endpoint),
        "bucket": os.getenv("S3_BUCKET", s3.bucket),
        "prefix": os.getenv("S3_PREFIX", s3.prefix),
        "access_key": env(s3.access_key_env),
        "secret_key": env(s3.secret_key_env),
        "region": os.getenv("S3_REGION", s3.region),
        "use_ssl": os.getenv("S3_USE_SSL", str(s3.use_ssl)).strip().lower()
        in {"1", "true", "yes"},
        "flush_max_blocks": int(os.getenv("S3_FLUSH_MAX_BLOCKS", s3.flush_max_blocks)),
        "flush_interval_sec": float(
            os.getenv("S3_FLUSH_INTERVAL_SEC", s3.flush_interval_sec)
        ),
        "flush_max_rows": int(os.getenv("S3_FLUSH_MAX_ROWS", s3.flush_max_rows)),
        "checkpoint_path": os.getenv("S3_CHECKPOINT_PATH", s3.checkpoint_path),
    }


def build_databricks_config(cfg: PipelineConfig) -> dict:
    """Resolve the Databricks Volumes sink config.

    Host/token come from the standard Databricks SDK env vars
    (DATABRICKS_HOST / DATABRICKS_TOKEN) unless the config names
    different ones; never commit secrets.
    """
    db = cfg.databricks

    def env(name: str | None, default: str | None = None) -> str | None:
        if not name:
            return default
        value = os.getenv(name, default)
        return value.strip() if isinstance(value, str) else value

    host = env(db.host_env, db.host) or ""
    host = host.strip()
    if host and "://" not in host:
        # dbt profiles store bare hosts (dbc-....cloud.databricks.com).
        host = "https://" + host
    return {
        "host": host.rstrip("/"),
        "token": env(db.token_env),
        "catalog": os.getenv("DATABRICKS_CATALOG", db.catalog),
        "schema": os.getenv("DATABRICKS_SCHEMA", db.schema_),
        "volume": os.getenv("DATABRICKS_VOLUME", db.volume),
        "prefix": os.getenv("DATABRICKS_PREFIX", db.prefix),
        "flush_max_blocks": int(
            os.getenv("DATABRICKS_FLUSH_MAX_BLOCKS", db.flush_max_blocks)
        ),
        "flush_interval_sec": float(
            os.getenv("DATABRICKS_FLUSH_INTERVAL_SEC", db.flush_interval_sec)
        ),
        "flush_max_rows": int(
            os.getenv("DATABRICKS_FLUSH_MAX_ROWS", db.flush_max_rows)
        ),
        "checkpoint_path": os.getenv(
            "DATABRICKS_CHECKPOINT_PATH", db.checkpoint_path
        ),
    }
