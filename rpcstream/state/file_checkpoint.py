"""File-backed checkpoint/state readers for non-Kafka sinks.

``FileCheckpointReader`` / ``FileWatermarkStateReader`` mirror the interface
of their Kafka counterparts (``load`` / ``fast_init`` / ``topic`` /
``identity`` / ``schema_missing``) so ``main.py`` and ``app_runtime.py`` can
swap them in when ``sink`` is not ``kafka``.

Resume semantics: the durable resume point is the checkpoint cursor written
by :class:`ParquetS3Sink`. State rows are intentionally *not* persisted --
in-run gaps stay in ``WatermarkManager`` memory and an uncommitted tail is
reprocessed on restart (at-least-once; downstream bronze dedupes on
``(block_number, id)``).
"""

from __future__ import annotations

import json
import os
from typing import Any

from rpcstream.state.checkpoint import (
    CheckpointIdentity,
    CheckpointRecord,
)


def _read_json(path: str) -> dict[str, Any] | None:
    try:
        with open(path, "r") as handle:
            payload = json.load(handle)
    except (OSError, ValueError):
        return None
    return payload if isinstance(payload, dict) else None


class FileCheckpointReader:
    def __init__(
        self,
        path: str,
        identity: CheckpointIdentity,
        s3_mirror: tuple | None = None,
        logger=None,
    ):
        """``s3_mirror`` is an optional ``(endpoint, bucket, key)`` triple used
        as a read fallback when the local file is missing (volume lost)."""
        self.path = path
        self.identity = identity
        self.s3_mirror = s3_mirror
        self.logger = logger
        self.schema_missing = False

    @property
    def topic(self) -> str:
        return "file-checkpoint"

    def load(self) -> CheckpointRecord | None:
        payload = _read_json(self.path)
        if payload is None and self.s3_mirror is not None:
            payload = self._load_s3_mirror()
        if payload is None:
            return None
        try:
            cursor = int(payload["cursor"])
        except (KeyError, TypeError, ValueError):
            return None
        # Guard against resuming a checkpoint from a different chain/pipeline
        # (e.g. switching the same checkpoint path from BSC to Ethereum):
        # a mismatched identity resumes from scratch instead of jumping to a
        # foreign cursor.
        stored = payload.get("identity") or {}
        try:
            stored_identity = CheckpointIdentity(
                pipeline=str(stored.get("pipeline", "")),
                chain_uid=str(stored.get("chain_uid", "")),
                chain_type=str(stored.get("chain_type", "")),
                network=str(stored.get("network", "")),
                mode=str(stored.get("mode", "")),
                primary_unit=str(stored.get("primary_unit", "")),
                entities=tuple(payload.get("entities", [])),
            )
        except Exception:
            stored_identity = None
        if stored_identity is None or stored_identity.key != self.identity.key:
            if self.logger:
                self.logger.warn(
                    "file_checkpoint.identity_mismatch",
                    stored_key=getattr(stored_identity, "key", None),
                    current_key=self.identity.key,
                )
            return None
        return CheckpointRecord(
            cursor=cursor,
            status=str(payload.get("status", "running")),
            updated_at_ms=int(payload.get("updated_at_ms", 0)),
            identity=self.identity,
            error=payload.get("error"),
            cursor_state_snapshot=payload.get("cursor_state_snapshot") or None,
        )

    def _load_s3_mirror(self) -> dict[str, Any] | None:
        try:
            import s3fs
        except ImportError:
            return None
        try:
            endpoint, bucket, key = self.s3_mirror
            fs = s3fs.S3FileSystem(
                client_kwargs={"endpoint_url": endpoint},
                config_kwargs={"s3": {"addressing_style": "path"}},
            )
            with fs.open(f"s3://{bucket}/{key}", "rb") as handle:
                payload = json.load(handle)
            return payload if isinstance(payload, dict) else None
        except Exception as exc:
            if self.logger:
                self.logger.warn("file_checkpoint.s3_mirror_read_failed", error=str(exc))
            return None


class FileWatermarkStateReader:
    def __init__(self, identity: CheckpointIdentity, logger=None):
        self.identity = identity
        self.logger = logger
        self.schema_missing = False
        self._last_consumer_positions: dict = {}

    @property
    def topic(self) -> str:
        return "file-watermark-state"

    def load(self, committed_cursor: int | None = None) -> dict:
        # No durable per-cursor state in file mode; the checkpoint cursor is
        # the only resume signal. Returning {} tells WatermarkManager there is
        # no external state to merge.
        return {}

    def fast_init(self, positions: dict | None = None) -> None:
        return None

    def close(self) -> None:
        return None
