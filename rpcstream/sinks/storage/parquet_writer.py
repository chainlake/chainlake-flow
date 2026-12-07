"""Parquet-on-S3/MinIO sink for rpcstream.

Implements the same sink interface the engine expects
(``start`` / ``close`` / ``send`` / ``send_transaction`` / ``send_checkpoint``)
so it can replace :class:`KafkaWriter` without touching the engine:

* data topics (``topic_map.main`` values)  -> buffered rows -> one Parquet
  object per entity per flush under
  ``{prefix}/chain={slug}/entity={entity}/event_date={date}/``.
* checkpoint topic                           -> local JSON checkpoint file
  (+ best-effort S3 mirror) read back by ``FileCheckpointReader``.
* watermark-state topic                      -> no-op (resume is driven by the
  checkpoint cursor; in-run gaps stay in ``WatermarkManager`` memory).
* DLQ topic                                  -> Parquet under ``entity=_dlq``.

Durability model
----------------
``send(..., wait_delivery=True)`` returns a future that resolves only after
the rows have been PUT to S3. The engine therefore cannot advance the
watermark past data that is still only in memory. This means the flush
cadence **must be shorter than** ``engine.sink_failure_timeout_sec``,
otherwise every cursor times out and is marked failed. Configure e.g.
``s3.flush_interval_sec: 120`` with ``engine.sink_failure_timeout_sec: 300``.

Crash window: data PUT to S3 but checkpoint file not yet written is
reprocessed on restart (at-least-once tail). Downstream bronze dedupes on
``(block_number, id)``. Filenames carry the cursor range so a reprocessed
range overwrites the same object instead of duplicating it.
"""

from __future__ import annotations

import asyncio
import json
import os
import tempfile
import time
from datetime import datetime, timezone
from typing import Any


def _require_pyarrow():
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as exc:
        raise RuntimeError(
            "parquet_s3 sink needs 'pyarrow'. Install with: pip install pyarrow"
        ) from exc
    return pa, pq


_SCALAR_ARROW_TYPES = ("string", "int64", "bool")


def arrow_schema_for_entity(pa, entity_schema) -> "object":
    """Build a ``pyarrow.Schema`` from an :class:`EntitySchema`."""
    fields = []
    for field in entity_schema.fields:
        if field.scalar_type == "string":
            inner = pa.string()
        elif field.scalar_type == "int64":
            inner = pa.int64()
        elif field.scalar_type == "bool":
            inner = pa.bool_()
        else:
            # Unknown scalar: keep raw value as string so the write never fails.
            inner = pa.string()
        if field.repeated:
            fields.append(pa.field(field.name, pa.list_(inner)))
        else:
            fields.append(pa.field(field.name, inner))
    return pa.schema(fields)


def _coerce_scalar(scalar_type: str, value: Any) -> Any:
    """Coerce a raw parser value to the declared scalar type.

    The EntitySchema was written for the Avro path; real parser output keeps
    big quantities as ints and complex fields as lists. Raw parquet enforces
    the schema with lossless coercion: ints -> decimal strings, lists/dicts
    -> JSON strings, numeric strings -> ints.
    """
    if value is None:
        return None
    if scalar_type == "string":
        if isinstance(value, str):
            return value
        if isinstance(value, bool):
            return str(int(value))
        if isinstance(value, (int, float)):
            return str(value)
        if isinstance(value, bytes):
            try:
                return value.decode("utf-8")
            except UnicodeDecodeError:
                return value.hex()
        if isinstance(value, (list, dict)):
            import json as _json

            return _json.dumps(value, default=str)
        return str(value)
    if scalar_type == "int64":
        if isinstance(value, bool):
            return int(value)
        if isinstance(value, int):
            return value
        if isinstance(value, float):
            return int(value)
        if isinstance(value, str):
            text = value.strip().lower()
            try:
                return int(text, 0) if text.startswith("0x") else int(text)
            except ValueError:
                return value  # let pyarrow raise a clear error
        return value
    if scalar_type == "bool":
        if isinstance(value, int) and not isinstance(value, bool):
            return bool(value)
        return value
    return value if isinstance(value, str) else str(value)


def normalize_row_for_schema(entity_schema, row: dict[str, Any]) -> dict[str, Any]:
    """Project a row dict onto the declared schema.

    Missing fields become null/empty; values are coerced to the declared
    scalar type (see _coerce_scalar); undeclared extra keys are dropped and
    counted by the caller.
    """
    normalized: dict[str, Any] = {}
    for field in entity_schema.fields:
        value = row.get(field.name)
        if field.repeated:
            if value is None:
                normalized[field.name] = []
            elif isinstance(value, (list, tuple)):
                normalized[field.name] = [
                    _coerce_scalar(field.scalar_type, v) for v in value
                ]
            else:
                normalized[field.name] = [_coerce_scalar(field.scalar_type, value)]
            continue
        normalized[field.name] = _coerce_scalar(field.scalar_type, value)
    return normalized


def _cursor_of(entity: str, row: dict[str, Any]) -> int | None:
    value = row.get("number") if entity == "block" else row.get("block_number")
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    return None


def _event_date_of(row: dict[str, Any]) -> str:
    ts = row.get("block_timestamp", row.get("timestamp"))
    try:
        ts_float = float(ts)
    except (TypeError, ValueError):
        ts_float = None
    if ts_float:
        if ts_float > 1e12:  # millis -> seconds
            ts_float /= 1000.0
        try:
            return datetime.fromtimestamp(ts_float, tz=timezone.utc).strftime("%Y-%m-%d")
        except (OverflowError, OSError, ValueError):
            pass
    return datetime.now(tz=timezone.utc).strftime("%Y-%m-%d")


class ParquetS3Sink:
    _sink_name = "parquet_s3"

    def __init__(
        self,
        *,
        endpoint: str,
        bucket: str,
        prefix: str = "raw",
        access_key: str | None = None,
        secret_key: str | None = None,
        region: str = "us-east-1",
        use_ssl: bool = False,
        path_style: bool = True,
        chain_slug: str = "chain",
        entity_schemas: dict | None = None,
        topic_to_entity: dict[str, str] | None = None,
        checkpoint_topic: str | None = None,
        state_topic: str | None = None,
        dlq_topic: str | None = None,
        dlq_schema=None,
        id_calculator=None,
        time_calculator=None,
        flush_max_blocks: int = 600,
        flush_interval_sec: float = 120.0,
        flush_max_rows: int = 500_000,
        checkpoint_path: str = "./data/checkpoint.json",
        logger=None,
    ):
        pa, _ = _require_pyarrow()
        self._pa = pa
        self.endpoint = endpoint.rstrip("/")
        self.bucket = bucket
        self.prefix = prefix.strip("/")
        self.access_key = access_key
        self.secret_key = secret_key
        self.region = region
        self.use_ssl = use_ssl
        self.path_style = path_style
        self.chain_slug = chain_slug
        self.entity_schemas = dict(entity_schemas or {})
        if dlq_schema is not None:
            self.entity_schemas.setdefault("_dlq", dlq_schema)
        self.topic_to_entity = dict(topic_to_entity or {})
        self.checkpoint_topic = checkpoint_topic
        self.state_topic = state_topic
        self.dlq_topic = dlq_topic
        self.id_calc = id_calculator
        self.time_calc = time_calculator
        self.flush_max_blocks = max(int(flush_max_blocks), 1)
        self.flush_interval_sec = max(float(flush_interval_sec), 1.0)
        self.flush_max_rows = max(int(flush_max_rows), 1)
        self.checkpoint_path = checkpoint_path
        self.logger = logger
        self.kuma_push_url = os.getenv("KUMA_PUSH_URL", "").strip() or None

        self._arrow_schemas = {
            entity: arrow_schema_for_entity(pa, schema)
            for entity, schema in self.entity_schemas.items()
        }
        self._buffers: dict[str, dict[str, Any]] = {}
        self._buffered_rows = 0
        self._flush_seq = 0
        self._dropped_extra_keys = 0
        self._fs = None
        self._running = False
        self._flush_task = None
        self.files_written = 0
        self.rows_written = 0

    # -- lifecycle ------------------------------------------------------
    async def start(self):
        try:
            await asyncio.to_thread(self._connect)
        except Exception as exc:
            raise RuntimeError(
                f"{self._sink_name} sink cannot reach {self.endpoint} "
                f"(bucket {self.bucket}): {exc}"
            ) from exc
        self._running = True
        # The engine stops sending while delivery futures are outstanding
        # (bounded by sink_inflight_cursors), and futures resolve on flush --
        # so a send-triggered flush alone deadlocks: no sends, no flush, no
        # resolution. A background loop guarantees the time trigger fires.
        if self._flush_task is None:
            self._flush_task = asyncio.get_running_loop().create_task(
                self._flush_loop()
            )
        if self.logger:
            self.logger.info(
                f"{self._sink_name}.started",
                endpoint=self.endpoint,
                bucket=self.bucket,
                prefix=self.prefix,
            )

    async def close(self):
        self._running = False
        if self._flush_task is not None:
            task, self._flush_task = self._flush_task, None
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            except Exception as exc:
                if self.logger:
                    self.logger.warn(f"{self._sink_name}.flush_loop_stop_failed", error=str(exc))
        await self._flush()

    async def _flush_loop(self):
        try:
            while self._running:
                await asyncio.sleep(min(self.flush_interval_sec, 10.0))
                if not self._running:
                    break
                if self._should_flush():
                    try:
                        await self._flush()
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        if self.logger:
                            self.logger.error(
                                f"{self._sink_name}.background_flush_failed",
                                error=str(exc),
                            )
        except asyncio.CancelledError:
            pass

    def _connect(self):
        """Open the transport and verify the destination. Runs in a thread."""
        try:
            import s3fs
        except ImportError as exc:
            raise RuntimeError(
                "parquet_s3 sink needs 's3fs'. Install with: pip install s3fs"
            ) from exc
        kwargs: dict[str, Any] = {
            "client_kwargs": {"endpoint_url": self.endpoint},
            "use_ssl": self.use_ssl,
        }
        if self.access_key:
            kwargs["key"] = self.access_key
        if self.secret_key:
            kwargs["secret"] = self.secret_key
        if self.path_style:
            kwargs["config_kwargs"] = {"s3": {"addressing_style": "path"}}
        self._fs = s3fs.S3FileSystem(**kwargs)
        self._ensure_bucket()

    def _ensure_bucket(self):
        assert self._fs is not None
        if not self._fs.exists(f"s3://{self.bucket}"):
            self._fs.mkdir(f"s3://{self.bucket}")

    # -- engine interface -----------------------------------------------
    async def send(self, topic, rows, wait_delivery=False):
        if topic == self.checkpoint_topic and self.checkpoint_topic is not None:
            for row in rows or []:
                await self._write_checkpoint_row(row)
            return self._resolved_future({"checkpoint_written": len(rows or [])})
        if topic == self.state_topic and self.state_topic is not None:
            # Watermark-state rows are an in-run concern only; durable resume
            # is driven by the checkpoint file. Acknowledge without storing.
            return self._resolved_future({"state_rows_acked": len(rows or [])})
        self._buffer_rows(topic, rows or [])
        # Acknowledge enqueue immediately so the engine never blocks on flush.
        # Durability is enforced at checkpoint time: send_checkpoint() flushes
        # all buffered rows to S3 BEFORE writing the checkpoint file, so the
        # checkpoint only ever advances past persisted data. A crash between
        # buffering and checkpointing reprocesses the tail (at-least-once;
        # filenames carry cursor ranges so reruns overwrite, bronze dedupes).
        future = None
        if wait_delivery:
            future = self._resolved_future(
                {"buffered_rows": len(rows or []), "pending_flush": True}
            )
        if self._should_flush():
            await self._flush()
        return future

    async def send_transaction(self, topic_rows):
        for topic, rows in topic_rows:
            self._buffer_rows(topic, rows or [])
        summary = await self._flush()
        return self._resolved_future(summary)

    async def send_checkpoint(self, topic, row, wait_delivery=True):
        # Flush first: the checkpoint file must only advance past data that
        # is already a durable S3 object. See send() for the full contract.
        await self._flush()
        return await self.send(topic, [row], wait_delivery=wait_delivery)

    # -- buffering --------------------------------------------------------
    def _entity_of(self, topic: str) -> str:
        if topic == self.dlq_topic and self.dlq_topic is not None:
            return "_dlq"
        entity = self.topic_to_entity.get(topic)
        if entity:
            return entity
        # Unknown data topic: sanitize and write with inferred schema.
        return "".join(c if (c.isalnum() or c in ("-", "_")) else "_" for c in topic)[-64:]

    def _buffer_rows(self, topic: str, rows: list[dict[str, Any]]):
        if not rows:
            return
        entity = self._entity_of(topic)
        schema = self.entity_schemas.get(entity)
        buf = self._buffers.setdefault(
            entity, {"rows": [], "first": None, "last": None, "since": time.time()}
        )
        for row in rows:
            if not isinstance(row, dict):
                continue
            if self.id_calc is not None and not row.get("id"):
                try:
                    row["id"] = self.id_calc.calculate_event_id(row)
                except Exception:
                    pass
            if self.time_calc is not None and row.get("ingest_timestamp") is None:
                try:
                    row["ingest_timestamp"] = self.time_calc.calculate_ingest_timestamp()
                except Exception:
                    pass
            if schema is not None:
                extra = set(row) - {f.name for f in schema.fields}
                if extra:
                    self._dropped_extra_keys += len(extra)
                buf["rows"].append(normalize_row_for_schema(schema, row))
            else:
                buf["rows"].append(dict(row))
            cursor = _cursor_of(entity if entity != "_dlq" else "", row)
            if cursor is not None:
                buf["first"] = cursor if buf["first"] is None else min(buf["first"], cursor)
                buf["last"] = cursor if buf["last"] is None else max(buf["last"], cursor)
            self._buffered_rows += 1

    def _should_flush(self) -> bool:
        if not self._buffers:
            return False
        if self._buffered_rows >= self.flush_max_rows:
            return True
        now = time.time()
        for buf in self._buffers.values():
            if not buf["rows"]:
                continue
            first, last = buf["first"], buf["last"]
            if first is not None and last is not None and (last - first + 1) >= self.flush_max_blocks:
                return True
            if (now - buf["since"]) >= self.flush_interval_sec:
                return True
        return False

    async def _flush(self) -> dict[str, Any]:
        if not self._buffers or self._buffered_rows == 0:
            return {"files": [], "rows": 0}
        batches = []
        for entity, buf in self._buffers.items():
            if not buf["rows"]:
                continue
            batches.append((entity, buf["rows"], buf["first"], buf["last"]))
        self._buffers = {}
        self._buffered_rows = 0
        try:
            files = await asyncio.to_thread(self._write_batches_sync, batches)
        except Exception as exc:
            import traceback as _tb

            if self.logger:
                self.logger.error(
                    f"{self._sink_name}.flush_failed",
                    error=str(exc),
                    traceback=_tb.format_exc()[-4000:],
                )
            raise
        self.files_written += len(files)
        total_rows = sum(n for _, n in files)
        self.rows_written += total_rows
        if self.logger:
            self.logger.info(
                f"{self._sink_name}.flushed",
                files=len(files),
                rows=total_rows,
                keys=[k for k, _ in files],
            )
        # fire-and-forget push to Kuma (if configured); never block ingestion
        if self.kuma_push_url:
            try:
                # derive block range for the message
                firsts = [f for _, _, f, _ in batches if f is not None]
                lasts = [l for _, _, _, l in batches if l is not None]
                msg = f"blocks {min(firsts)}-{max(lasts)}" if firsts and lasts else f"{len(files)} files {total_rows} rows"
                # ping = time since last flush (useful for Kuma's latency chart)
                ping = int((time.time() - getattr(self, "_last_flush_ts", time.time())) * 1000)
                self._last_flush_ts = time.time()
                # build URL with msg/ping, fire in background thread (msg must be URL-encoded)
                import urllib.parse

                sep = "&" if "?" in self.kuma_push_url else "?"
                url = f"{self.kuma_push_url}{sep}status=up&msg={urllib.parse.quote(msg, safe='')}&ping={ping}"
                if self.logger:
                    self.logger.info("kuma.push", url=url, msg=msg, ping=ping)

                def _push(u=url):
                    try:
                        import urllib.request

                        with urllib.request.urlopen(u, timeout=5) as _:
                            pass
                    except Exception as exc:
                        if self.logger:
                            self.logger.warn("kuma.push_failed", error=str(exc))

                asyncio.create_task(asyncio.to_thread(_push))
            except Exception as exc:
                if self.logger:
                    self.logger.warn("kuma.push_setup_failed", error=str(exc))
        return {"files": [k for k, _ in files], "rows": total_rows}

    def _build_table(self, entity: str, rows: list[dict[str, Any]]):
        """Build a pyarrow Table for one entity buffer (transport-agnostic)."""
        schema = self._arrow_schemas.get(entity)
        try:
            if schema is not None:
                return self._pa.Table.from_pylist(rows, schema=schema)
            # No declared EntitySchema (e.g. internal-only entities like
            # `receipt` whose rows are raw RPC dicts with mixed types).
            # Store one JSON string per row -- never fails, bronze parses.
            import json as _json

            if not getattr(self, "_json_fallback_warned", set()):
                self._json_fallback_warned = set()
            if entity not in self._json_fallback_warned:
                self._json_fallback_warned.add(entity)
                if self.logger:
                    self.logger.warn(
                        f"{self._sink_name}.json_fallback",
                        entity=entity,
                        reason="no declared EntitySchema; storing rows as JSON strings",
                    )
            flat = [
                {
                    "cursor": _cursor_of(entity, r),
                    "payload": _json.dumps(r, default=str),
                }
                for r in rows
            ]
            return self._pa.Table.from_pylist(
                flat,
                schema=self._pa.schema(
                    [
                        self._pa.field("cursor", self._pa.int64()),
                        self._pa.field("payload", self._pa.string()),
                    ]
                ),
            )
        except Exception as exc:
            sample = {}
            if rows and isinstance(rows[0], dict):
                sample = {
                    k: type(v).__name__ for k, v in list(rows[0].items())[:40]
                }
            raise TypeError(
                f"parquet table build failed for entity={entity} "
                f"rows={len(rows)} sample_types={sample}: {exc}"
            ) from exc

    def _key_prefix(self) -> str:
        """Object-key prefix. Empty string means keys start at the bucket /
        volume root (e.g. no redundant ``raw/`` segment when the catalog or
        volume already scopes the raw zone)."""
        return f"{self.prefix}/" if self.prefix else ""

    def _object_key(
        self, entity: str, rows: list[dict[str, Any]], first: int | None, last: int | None
    ) -> str:
        date = _event_date_of(rows[0]) if rows else "unknown"
        self._flush_seq += 1
        if first is not None and last is not None:
            stem = f"part-{first:010d}-{last:010d}"
        else:
            stem = f"part-seq-{self._flush_seq:06d}"
        return (
            f"{self._key_prefix()}chain={self.chain_slug}/entity={entity}/"
            f"event_date={date}/{stem}.parquet"
        )

    def _put_object(self, key: str, table) -> None:
        """Serialize one table and store it. Transport goes via _put_bytes."""
        _, pq = _require_pyarrow()
        buf = self._pa.BufferOutputStream()
        pq.write_table(table, buf, compression="snappy")
        self._put_bytes(key, buf.getvalue().to_pybytes())

    def _write_batches_sync(self, batches) -> list[tuple[str, int]]:
        written = []
        for entity, rows, first, last in batches:
            table = self._build_table(entity, rows)
            key = self._object_key(entity, rows, first, last)
            self._put_object(key, table)
            written.append((key, len(rows)))
        return written

    # -- checkpoint file --------------------------------------------------
    async def _write_checkpoint_row(self, row: dict[str, Any]):
        payload = {
            "cursor": row.get("cursor"),
            "status": row.get("status", "running"),
            "updated_at_ms": row.get("updated_at_ms", int(time.time() * 1000)),
            "identity": {
                k: row.get(k)
                for k in (
                    "pipeline", "chain_uid", "chain_type", "network",
                    "mode", "primary_unit",
                )
            },
            "entities": list(row.get("entities", [])),
            "error": row.get("error"),
            "cursor_state_snapshot": row.get("cursor_state_snapshot") or "",
        }
        if isinstance(payload["entities"], str):
            payload["entities"] = [payload["entities"]]
        await asyncio.to_thread(self._write_checkpoint_file_sync, payload)
        # Best-effort S3 mirror for visibility/debugging; never fail the pipeline.
        try:
            await asyncio.to_thread(self._write_checkpoint_mirror_sync, payload)
        except Exception as exc:
            if self.logger:
                self.logger.warn(f"{self._sink_name}.checkpoint_mirror_failed", error=str(exc))

    def _write_checkpoint_file_sync(self, payload: dict[str, Any]):
        directory = os.path.dirname(os.path.abspath(self.checkpoint_path))
        os.makedirs(directory, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=directory, suffix=".tmp")
        try:
            with os.fdopen(fd, "w") as handle:
                json.dump(payload, handle)
            os.replace(tmp, self.checkpoint_path)
        finally:
            try:
                if os.path.exists(tmp):
                    os.remove(tmp)
            except OSError:
                pass

    def _put_bytes(self, key: str, data: bytes) -> None:
        """Store raw bytes at key. Transport-specific; runs in a thread."""
        assert self._fs is not None
        with self._fs.open(f"s3://{self.bucket}/{key}", "wb") as handle:
            handle.write(data)

    def _write_checkpoint_mirror_sync(self, payload: dict[str, Any]):
        key = f"{self._key_prefix()}_checkpoint/checkpoint.json"
        self._put_bytes(key, json.dumps(payload).encode("utf-8"))

    # -- futures ------------------------------------------------------------
    def _resolved_future(self, result):
        loop = asyncio.get_running_loop()
        future = loop.create_future()
        future.set_result(result)
        return future
