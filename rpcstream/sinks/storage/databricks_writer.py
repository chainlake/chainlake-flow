"""Parquet-to-Databricks-Volume sink for rpcstream.

Writes the same Parquet objects as :class:`ParquetS3Sink`, but transports
them with the Databricks Files API instead of S3::

    PUT https://<workspace>/api/2.0/fs/files/Volumes/<catalog>/<schema>/<volume>/<key>?overwrite=true

Only the transport differs (``_connect`` / ``_put_bytes``); buffering,
Arrow schemas, deterministic filenames, checkpointing and the at-least-once
contract are all inherited unchanged.

Setup (one time, in the workspace):
    CREATE VOLUME raw.ethereum.landing;
    -- User Settings -> Developer -> Access tokens -> Generate new token

Runtime config (``sink: databricks`` + ``databricks:`` section, credentials
exclusively via env vars -- never committed):

    export DATABRICKS_HOST="https://<workspace>.cloud.databricks.com"
    export DATABRICKS_TOKEN="dapi..."

Prerequisites on the token identity: USE CATALOG on ``raw``, USE SCHEMA +
READ VOLUME + WRITE VOLUME on the target volume. A missing volume fails
fast at startup with the exact CREATE VOLUME statement.
"""

from __future__ import annotations

from typing import Any
from urllib.parse import quote

from rpcstream.sinks.storage.parquet_writer import ParquetS3Sink


def _require_httpx():
    try:
        import httpx
    except ImportError as exc:
        raise RuntimeError(
            "databricks sink needs 'httpx'. Install with: pip install httpx"
        ) from exc
    return httpx


class DatabricksVolumeSink(ParquetS3Sink):
    _sink_name = "databricks"

    def __init__(
        self,
        *,
        host: str,
        token: str | None,
        catalog: str = "raw",
        schema: str = "ethereum",
        volume: str = "landing",
        prefix: str = "raw",
        timeout_sec: float = 600.0,
        **kwargs: Any,
    ):
        # endpoint/bucket are only labels here; real addressing is volume_root.
        # They are never used because _connect/_put_bytes are overridden.
        super().__init__(endpoint=host, bucket=catalog, prefix=prefix, **kwargs)
        self.host = host.rstrip("/")
        self.token = token
        self.volume_root = f"Volumes/{catalog}/{schema}/{volume}"
        self.timeout_sec = max(float(timeout_sec), 1.0)
        self._client = None
        if self.logger:
            # Never log the token.
            self.logger.info(
                "databricks_sink.configured",
                host=self.host,
                volume=self.volume_root,
                prefix=self.prefix,
            )

    # -- transport ------------------------------------------------------
    def _build_client(self):
        """Create the authed HTTP client. No I/O; safe to unit test."""
        httpx = _require_httpx()
        if not self.token:
            raise RuntimeError(
                "databricks sink needs a token: set DATABRICKS_TOKEN "
                "(User Settings -> Developer -> Access tokens)"
            )
        return httpx.Client(
            base_url=self.host,
            headers={"Authorization": f"Bearer {self.token}"},
            timeout=httpx.Timeout(connect=10.0, read=60.0, write=self.timeout_sec, pool=10.0),
        )

    def _connect(self):
        self._client = self._build_client()
        self._ensure_volume()

    def _ensure_volume(self):
        """Fail fast with an actionable message if the volume is unusable."""
        assert self._client is not None
        resp = self._client.get(f"/api/2.0/fs/directories/{self.volume_root}/")
        if resp.status_code in (200, 404):
            # 200: volume exists (possibly empty). 404 on a fresh volume is
            # fine -- the first PUT auto-creates parent "directories"; the
            # volume object itself must exist, which a 404 here cannot
            # distinguish from an empty volume, so probe deeper below.
            if resp.status_code == 200:
                return
        if resp.status_code in (401, 403):
            raise RuntimeError(
                "databricks sink: auth failed for "
                f"{self.volume_root} (HTTP {resp.status_code}). Check the "
                "token (User Settings -> Developer) and that the identity has "
                "USE CATALOG + USE SCHEMA + READ/WRITE VOLUME grants. "
                f"Body: {resp.text[:300]}"
            )
        # Definitive existence check via the Unity Catalog API.
        parts = self.volume_root.split("/")
        if len(parts) == 4:
            _, catalog, schema, volume = parts
            check = self._client.get(
                "/api/2.1/unity-catalog/volumes/"
                f"{catalog}.{schema}.{volume}"
            )
            if check.status_code == 404:
                raise RuntimeError(
                    "databricks sink: volume "
                    f"{catalog}.{schema}.{volume} does not exist. Create it "
                    "once in SQL: "
                    f"CREATE VOLUME {catalog}.{schema}.{volume};"
                )
            if check.status_code in (401, 403):
                raise RuntimeError(
                    "databricks sink: cannot read Unity Catalog metadata "
                    f"(HTTP {check.status_code}). Check token/grants. "
                    f"Body: {check.text[:300]}"
                )
            check.raise_for_status()

    def _put_bytes(self, key: str, data: bytes) -> None:
        assert self._client is not None
        # Keep hive-style separators (=, /) human-readable; encode the rest.
        url = (
            f"/api/2.0/fs/files/{self.volume_root}"
            f"/{quote(key, safe='/=')}?overwrite=true"
        )
        resp = self._client.put(
            url,
            content=data,
            headers={"Content-Type": "application/octet-stream"},
        )
        # Files API answers PUT with 200/201; some deployments answer 204
        # (No Content) on overwrite -- both mean the bytes landed.
        if resp.status_code not in (200, 201, 204):
            raise RuntimeError(
                f"databricks sink: PUT {key} failed "
                f"(HTTP {resp.status_code}, {len(data)} bytes): "
                f"{resp.text[:500]}"
            )
        if self.logger:
            self.logger.debug(
                "databricks_sink.uploaded", key=key, size=len(data)
            )

    async def close(self):
        await super().close()
        client, self._client = self._client, None
        if client is not None:
            client.close()
