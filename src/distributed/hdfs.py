"""Optional HDFS integration through Spark's Hadoop FileSystem client.

The JVM access is real Hadoop ``FileSystem`` access, not a mock and not a
local-Pandas shortcut. Tests use a local ``file://`` URI to exercise the client
plumbing; HDFS is only marked integration-verified after running against a live
NameNode/DataNode cluster.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Sequence
from urllib.parse import urlparse

from ..config import HADOOP_CONF_DIR, HDFS_URI, HDFS_USER


class HDFSError(RuntimeError):
    """An HDFS operation failed or the configuration is invalid."""


@dataclass(frozen=True)
class HDFSConfig:
    uri: str
    user: str | None = None
    conf_dir: str | None = None
    allow_local_filesystem: bool = False
    replication: int = 1
    client_use_datanode_hostname: bool = True

    @classmethod
    def from_env(cls, *, allow_local_filesystem: bool = False) -> "HDFSConfig":
        uri = HDFS_URI or ""
        if not uri:
            raise HDFSError("HDFS_URI is not configured")
        use_hostname = os.environ.get("HDFS_USE_DATANODE_HOSTNAME", "1").lower() not in {"0", "false", "no"}
        return cls(
            uri=uri,
            user=HDFS_USER or None,
            conf_dir=HADOOP_CONF_DIR or None,
            allow_local_filesystem=allow_local_filesystem,
            client_use_datanode_hostname=use_hostname,
        )

    def validate(self) -> None:
        parsed = urlparse(self.uri)
        if not parsed.scheme:
            raise HDFSError("HDFS URI must include a scheme, e.g. hdfs://namenode:9000")
        if parsed.scheme == "hdfs" and not parsed.netloc:
            raise HDFSError("HDFS URI must include a host, e.g. hdfs://namenode:9000")
        if parsed.scheme != "hdfs" and not (self.allow_local_filesystem and parsed.scheme == "file"):
            raise HDFSError(f"unsupported filesystem scheme {parsed.scheme!r}; expected hdfs://")
        if self.replication < 1:
            raise HDFSError("replication must be at least 1")


class HDFSClient:
    """Thin, explicit wrapper over Hadoop FileSystem for Spark environments."""

    def __init__(self, spark, config: HDFSConfig) -> None:
        config.validate()
        self.spark = spark
        self.config = config
        self._jvm = spark._jvm
        self._hadoop_conf = spark._jsc.hadoopConfiguration()
        if config.conf_dir:
            conf_path = Path(config.conf_dir)
            if not conf_path.is_dir():
                raise HDFSError(f"Hadoop configuration directory not found: {conf_path}")
            for name in ("core-site.xml", "hdfs-site.xml"):
                candidate = conf_path / name
                if candidate.exists():
                    self._hadoop_conf.addResource(self._jvm.org.apache.hadoop.fs.Path(str(candidate)))
        self._hadoop_conf.set("fs.defaultFS", config.uri)
        if config.replication:
            self._hadoop_conf.set("dfs.replication", str(config.replication))
        if config.client_use_datanode_hostname:
            self._hadoop_conf.set("dfs.client.use.datanode.hostname", "true")
        self._fs = self._get_filesystem()

    def _get_filesystem(self):
        if self.config.user:
            return self._jvm.org.apache.hadoop.fs.FileSystem.get(
                self._jvm.java.net.URI(self.config.uri),
                self._hadoop_conf,
                self.config.user,
            )
        return self._jvm.org.apache.hadoop.fs.FileSystem.get(
            self._jvm.java.net.URI(self.config.uri),
            self._hadoop_conf,
        )

    def _path(self, path: str):
        return self._jvm.org.apache.hadoop.fs.Path(path)

    def exists(self, path: str) -> bool:
        return bool(self._fs.exists(self._path(path)))

    def list(self, path: str, *, recursive: bool = False) -> list[dict[str, Any]]:
        if recursive:
            iterator = self._fs.listFiles(self._path(path), True)
            statuses = []
            while iterator.hasNext():
                statuses.append(iterator.next())
        else:
            statuses = list(self._fs.listStatus(self._path(path)))
        result = []
        for status in statuses:
            result.append(
                {
                    "path": str(status.getPath().toString()),
                    "length": int(status.getLen()),
                    "is_dir": bool(status.isDirectory()),
                    "modification_time": int(status.getModificationTime()),
                    "replication": int(status.getReplication()) if hasattr(status, "getReplication") else None,
                }
            )
        return sorted(result, key=lambda item: item["path"])

    def mkdirs(self, path: str) -> bool:
        return bool(self._fs.mkdirs(self._path(path)))

    def copy_from_local(self, local: str | Path, remote: str, *, overwrite: bool = False) -> None:
        local_path = Path(local)
        if not local_path.exists():
            raise HDFSError(f"local file not found: {local_path}")
        try:
            # (deleteSource, overwrite, source, destination)
            self._fs.copyFromLocalFile(False, bool(overwrite), self._path(str(local_path)), self._path(remote))
        except Exception as exc:  # noqa: BLE001 - JVM exception translation
            raise HDFSError(f"upload to HDFS failed: {exc}") from exc

    def copy_to_local(self, remote: str, local: str | Path, *, overwrite: bool = False) -> None:
        destination = Path(local)
        destination.parent.mkdir(parents=True, exist_ok=True)
        if destination.exists() and not overwrite:
            raise HDFSError(f"local destination exists: {destination}")
        try:
            self._fs.copyToLocalFile(self._path(remote), self._path(str(destination)))
            # copyToLocalFile may append the source basename; normalise if needed.
            if not destination.exists():
                candidate = destination.parent / Path(remote).name
                if candidate.exists():
                    os.replace(candidate, destination)
        except Exception as exc:  # noqa: BLE001
            raise HDFSError(f"download from HDFS failed: {exc}") from exc

    def read_spark(self, path: str, *, format: str = "parquet", options: Mapping[str, Any] | None = None):
        from .spark import read_spark

        return read_spark(self.spark, path, format=format, options=options)

    def write_spark(
        self,
        dataframe,
        path: str,
        *,
        format: str = "parquet",
        mode: str = "overwrite",
        partition_by: Sequence[str] | None = None,
    ) -> None:
        from .spark import write_spark

        write_spark(
            dataframe,
            path,
            format=format,
            mode=mode,
            partition_by=partition_by,
            options={"compression": "snappy"} if format.lower() == "parquet" else None,
        )

    def write_text(self, path: str, text: str, *, overwrite: bool = True) -> None:
        """Write text through Hadoop ``FSDataOutputStream``.

        This is a real filesystem write, independent of Spark's DataFrame
        writer. It is intended for small config/probe files, not datasets.
        """
        payload = text.encode("utf-8")
        try:
            stream = self._fs.create(self._path(path), bool(overwrite))
            try:
                stream.write(payload)
            finally:
                stream.close()
        except Exception as exc:  # noqa: BLE001 - JVM exception translation
            raise HDFSError(f"writing text to HDFS failed: {exc}") from exc

    def read_text(self, path: str, *, max_bytes: int = 10_000_000) -> str:
        """Read a small text file through Spark (not a local-Pandas shortcut)."""
        if not self.exists(path):
            raise HDFSError(f"path does not exist: {path}")
        try:
            lines = self.spark.read.text(path).collect()
        except Exception as exc:  # noqa: BLE001 - JVM/Spark exception translation
            raise HDFSError(f"reading text from HDFS failed: {exc}") from exc
        payload = "\n".join(str(row.value) for row in lines)
        encoded = payload.encode("utf-8")
        if len(encoded) > max_bytes:
            raise HDFSError(f"file exceeds max_bytes ({len(encoded)} > {max_bytes})")
        return payload

    def delete(self, path: str, *, recursive: bool = False) -> bool:
        normalized = path.rstrip("/")
        root = self.config.uri.rstrip("/")
        if normalized in {root, ""} or normalized == root + "/":
            raise HDFSError("refusing to delete the filesystem root")
        return bool(self._fs.delete(self._path(path), bool(recursive)))


def create_hdfs_client(spark, config: HDFSConfig | None = None, **kwargs: Any) -> HDFSClient:
    return HDFSClient(spark, config or HDFSConfig.from_env(**kwargs))


def hdfs_action(
    action: str,
    path: str,
    *,
    uri: str | None = None,
    local: str | None = None,
    master: str = "local[*]",
) -> dict[str, Any]:
    """CLI helper for optional HDFS list/read/write operations."""
    from .spark import SparkConfig, create_spark_session

    if action not in {"list", "read", "write"}:
        raise HDFSError("action must be list, read or write")
    config = HDFSConfig.from_env(allow_local_filesystem=uri is not None and uri.startswith("file://")) if uri is None else HDFSConfig(uri=uri)
    # When an explicit file:// URI is used, allow it for local verification.
    if uri and uri.startswith("file://"):
        config = HDFSConfig(uri=uri, allow_local_filesystem=True)
    spark = create_spark_session(SparkConfig(master=master, app_name="data-audit-hdfs"))
    try:
        client = HDFSClient(spark, config)
        if action == "list":
            return {"action": action, "path": path, "entries": client.list(path)}
        if action == "write":
            if not local:
                raise HDFSError("--local is required for write")
            client.copy_from_local(local, path, overwrite=True)
            return {"action": action, "path": path, "local": local, "exists": client.exists(path)}
        # read
        lower = path.lower()
        if lower.endswith(".parquet"):
            frame = client.read_spark(path, format="parquet")
        elif lower.endswith(".json") or lower.endswith(".jsonl"):
            frame = client.read_spark(path, format="json")
        else:
            frame = client.read_spark(path, format="csv")
        return {
            "action": action,
            "path": path,
            "rows": int(frame.count()),
            "columns": frame.columns,
            "schema": frame.dtypes,
        }
    finally:
        spark.stop()
