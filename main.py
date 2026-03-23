from __future__ import annotations

import asyncio
import json
import math
import os
import random
import re
import ssl
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Deque

from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient
from cryptography.hazmat.primitives.serialization import Encoding
from cryptography.hazmat.primitives.serialization.pkcs12 import load_key_and_certificates
from fastapi import FastAPI, File, HTTPException, Query, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

BASE_DIR = Path(__file__).resolve().parent
CLUSTER_CONFIG_PATH = Path(
    os.getenv("KYRO_CLUSTER_CONFIG", os.getenv("HIM_KAFKA_CLUSTER_CONFIG", BASE_DIR / "clusters.json"))
)
SNAPSHOT_LOG_PATH = Path(
    os.getenv("KYRO_SNAPSHOT_LOG", os.getenv("HIM_KAFKA_SNAPSHOT_LOG", "/data/lag-snapshots.log"))
)
UPLOADS_DIR = Path(
    os.getenv("KYRO_UPLOADS_DIR", os.getenv("HIM_KAFKA_UPLOADS_DIR", "/data/uploads"))
)
AUTO_REFRESH_SECONDS = 30
BACKGROUND_SAMPLE_SECONDS = 300
MAX_TOPIC_HISTORY = 8
MAX_PARTITION_HISTORY = 8
ZERO_LAG_GRACE_CYCLES = 2
ALLOWED_SECURITY_PROTOCOLS = {"PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"}
ALLOWED_SASL_MECHANISMS = {"PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"}
SUPPORTED_JAVA_STYLE_SETTINGS = {
    "security.protocol",
    "sasl.mechanism",
    "sasl.jaas.config",
    "ssl.truststore.location",
    "ssl.truststore.password",
}
SECRET_SETTING_TOKENS = ("password", "secret", "token", "jaas")
JAAS_CREDENTIAL_PATTERN = re.compile(
    r'(?P<key>username|password)\s*=\s*(?:"(?P<quoted>[^"]*)"|(?P<bare>[^";\s]+))'
)
SSL_CONTEXT_CACHE: dict[tuple[str, str, int], ssl.SSLContext] = {}


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def isoformat(ts: datetime | None) -> str | None:
    if ts is None:
        return None
    return ts.astimezone(timezone.utc).isoformat()


def parse_bootstrap_servers(value: list[str] | str) -> list[str]:
    if isinstance(value, list):
        servers = [str(item).strip() for item in value if str(item).strip()]
    else:
        servers = [item.strip() for item in value.split(",") if item.strip()]
    if not servers:
        raise ValueError("At least one bootstrap server is required.")
    return servers


def normalize_optional_string(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def sanitize_upload_filename(filename: str | None) -> str:
    candidate = Path(filename or "truststore").name
    sanitized = re.sub(r"[^A-Za-z0-9._-]+", "-", candidate).strip("-.")
    return sanitized or "truststore"


def parse_jaas_credentials(value: str) -> tuple[str | None, str | None]:
    username: str | None = None
    password: str | None = None
    for match in JAAS_CREDENTIAL_PATTERN.finditer(value):
        parsed = match.group("quoted") or match.group("bare")
        if match.group("key") == "username":
            username = parsed
        elif match.group("key") == "password":
            password = parsed
    return username, password


def mask_client_settings(settings: dict[str, Any]) -> dict[str, Any]:
    masked: dict[str, Any] = {}
    for key, value in settings.items():
        key_text = str(key)
        if any(token in key_text.lower() for token in SECRET_SETTING_TOKENS):
            masked[key_text] = "******"
        else:
            masked[key_text] = value
    return masked


def build_ssl_context(
    truststore_location: str, truststore_password: str | None = None
) -> ssl.SSLContext:
    path = Path(truststore_location).expanduser()
    if not path.exists():
        raise ValueError(f"Truststore file not found: {path}")
    if not path.is_file():
        raise ValueError(f"Truststore path is not a file: {path}")

    cache_key = (
        str(path),
        truststore_password or "",
        path.stat().st_mtime_ns,
    )
    cached = SSL_CONTEXT_CACHE.get(cache_key)
    if cached is not None:
        return cached

    suffix = path.suffix.lower()
    is_pkcs12 = suffix in {".pkcs12", ".p12", ".pfx"}
    is_jks = suffix == ".jks"
    is_der_or_cer = suffix in {".der", ".cer"}
    context = ssl.create_default_context()

    if is_pkcs12:
        raw = path.read_bytes()
        password_bytes = (
            truststore_password.encode("utf-8") if truststore_password is not None else None
        )
        _, certificate, additional_certificates = load_key_and_certificates(raw, password_bytes)
        pem_chunks: list[bytes] = []
        if certificate is not None:
            pem_chunks.append(certificate.public_bytes(Encoding.PEM))
        for item in additional_certificates or []:
            pem_chunks.append(item.public_bytes(Encoding.PEM))
        if not pem_chunks:
            raise ValueError(f"PKCS12 truststore does not contain any certificates: {path}")
        context.load_verify_locations(cadata=b"".join(pem_chunks).decode("ascii"))
    elif is_jks:
        raise ValueError(
            "JKS truststores are not supported by KYRO. Use PKCS12/P12 or PEM truststores instead."
        )
    elif is_der_or_cer:
        raw = path.read_bytes()
        try:
            context.load_verify_locations(cadata=raw)
        except ssl.SSLError:
            context.load_verify_locations(cafile=str(path))
    else:
        context.load_verify_locations(cafile=str(path))

    SSL_CONTEXT_CACHE[cache_key] = context
    return context


async def save_uploaded_file(file: UploadFile, target_dir: Path) -> Path:
    target_dir.mkdir(parents=True, exist_ok=True)
    filename = sanitize_upload_filename(file.filename)
    timestamp = int(time.time())
    target = target_dir / f"{filename}-{timestamp}"
    counter = 1
    while target.exists():
        target = target_dir / f"{filename}-{timestamp}-{counter}"
        counter += 1
    try:
        with target.open("wb") as handle:
            while True:
                chunk = await file.read(1024 * 1024)
                if not chunk:
                    break
                handle.write(chunk)
    finally:
        await file.close()
    return target


@dataclass
class ClusterConnectionConfig:
    security_protocol: str | None = None
    sasl_mechanism: str | None = None
    sasl_username: str | None = None
    sasl_password: str | None = None
    truststore_location: str | None = None
    truststore_password: str | None = None


@dataclass
class ClusterConfig:
    name: str
    bootstrap_servers: list[str]
    read_only: bool = False
    connection: ClusterConnectionConfig = field(default_factory=ClusterConnectionConfig)
    client_settings: dict[str, Any] = field(default_factory=dict)


@dataclass
class PartitionState:
    samples: Deque[tuple[datetime, int]] = field(
        default_factory=lambda: deque(maxlen=MAX_PARTITION_HISTORY)
    )


@dataclass
class TopicState:
    partitions: dict[int, PartitionState] = field(default_factory=dict)


@dataclass
class GroupState:
    topics: dict[str, TopicState] = field(default_factory=dict)


@dataclass
class TopicMetricState:
    history: Deque[tuple[datetime, int]] = field(
        default_factory=lambda: deque(maxlen=MAX_TOPIC_HISTORY)
    )
    lag_delta: int = 0
    reduction_rate: float = 0.0
    zero_cycles: int = 0
    partitions: dict[int, int] = field(default_factory=dict)
    last_updated: datetime | None = None


@dataclass
class ClusterRuntimeState:
    groups: dict[str, GroupState] = field(default_factory=dict)
    topic_metrics: dict[str, TopicMetricState] = field(default_factory=dict)
    last_updated: datetime | None = None


@dataclass
class LagRecord:
    consumer_group: str
    topic: str
    partition: int
    lag_value: int
    timestamp: datetime


@dataclass
class DemoClusterState:
    tick: int = 0
    topics: dict[str, dict[int, int]] = field(default_factory=dict)


class ClusterStore:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.clusters: dict[str, ClusterConfig] = {}
        self.active_cluster: str | None = None
        self._load()

    @staticmethod
    def _serialize_cluster(cluster: ClusterConfig, include_secrets: bool) -> dict[str, Any]:
        payload = {
            "name": cluster.name,
            "bootstrap_servers": cluster.bootstrap_servers,
            "read_only": cluster.read_only,
        }

        connection_payload: dict[str, Any] = {}
        if cluster.connection.security_protocol:
            connection_payload["security_protocol"] = cluster.connection.security_protocol
        if cluster.connection.sasl_mechanism:
            connection_payload["sasl_mechanism"] = cluster.connection.sasl_mechanism
        if cluster.connection.truststore_location:
            connection_payload["truststore_location"] = cluster.connection.truststore_location
        if include_secrets:
            if cluster.connection.sasl_username:
                connection_payload["sasl_username"] = cluster.connection.sasl_username
            if cluster.connection.sasl_password:
                connection_payload["sasl_password"] = cluster.connection.sasl_password
            if cluster.connection.truststore_password:
                connection_payload["truststore_password"] = cluster.connection.truststore_password
        else:
            connection_payload["has_sasl_credentials"] = bool(
                cluster.connection.sasl_username and cluster.connection.sasl_password
            )
            connection_payload["has_truststore_password"] = bool(
                cluster.connection.truststore_location and cluster.connection.truststore_password
            )

        if connection_payload:
            payload["connection"] = connection_payload

        if include_secrets:
            payload["client_settings"] = cluster.client_settings
        else:
            payload["client_settings"] = mask_client_settings(cluster.client_settings)

        return payload

    def _load(self) -> None:
        if not self.path.exists():
            self._persist()
            return

        try:
            payload = json.loads(self.path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            payload = {}

        clusters = payload.get("clusters", [])
        for cluster in clusters:
            name = str(cluster.get("name", "")).strip()
            if not name:
                continue

            try:
                bootstrap_servers = parse_bootstrap_servers(
                    cluster.get("bootstrap_servers", [])
                )
            except ValueError:
                continue

            client_settings = cluster.get("client_settings") or {}
            if not isinstance(client_settings, dict):
                client_settings = {}

            read_only = bool(cluster.get("read_only", False))
            connection_payload = cluster.get("connection") or {}
            if not isinstance(connection_payload, dict):
                connection_payload = {}

            self.clusters[name] = ClusterConfig(
                name=name,
                bootstrap_servers=bootstrap_servers,
                read_only=read_only,
                connection=ClusterConnectionConfig(
                    security_protocol=normalize_optional_string(
                        connection_payload.get("security_protocol")
                    ),
                    sasl_mechanism=normalize_optional_string(
                        connection_payload.get("sasl_mechanism")
                    ),
                    sasl_username=normalize_optional_string(connection_payload.get("sasl_username")),
                    sasl_password=normalize_optional_string(connection_payload.get("sasl_password")),
                    truststore_location=normalize_optional_string(
                        connection_payload.get("truststore_location")
                    ),
                    truststore_password=normalize_optional_string(
                        connection_payload.get("truststore_password")
                    ),
                ),
                client_settings=client_settings,
            )

        active = payload.get("active_cluster")
        if isinstance(active, str) and active in self.clusters:
            self.active_cluster = active
        elif self.clusters:
            self.active_cluster = next(iter(self.clusters))
        else:
            self.active_cluster = None

    def _persist(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "clusters": [
                self._serialize_cluster(cluster, include_secrets=True)
                for cluster in sorted(self.clusters.values(), key=lambda item: item.name)
            ],
            "active_cluster": self.active_cluster,
        }
        self.path.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    def list_clusters(self) -> list[dict[str, Any]]:
        return [
            self._serialize_cluster(cluster, include_secrets=False)
            for cluster in sorted(self.clusters.values(), key=lambda item: item.name)
        ]

    def add_cluster(self, cluster: ClusterConfig) -> None:
        self.clusters[cluster.name] = cluster
        if not self.active_cluster:
            self.active_cluster = cluster.name
        self._persist()

    def switch_cluster(self, name: str) -> None:
        if name not in self.clusters:
            raise KeyError(name)
        self.active_cluster = name
        self._persist()


class LagMonitorService:
    def __init__(self, store: ClusterStore) -> None:
        self.store = store
        self.auto_mode = False
        self.cluster_state: dict[str, ClusterRuntimeState] = {}
        self.demo_state: dict[str, DemoClusterState] = {}
        self._refresh_lock = asyncio.Lock()
        self._task_stop = asyncio.Event()
        self._auto_refresh_task: asyncio.Task[None] | None = None
        self._background_sample_task: asyncio.Task[None] | None = None

    def start_background_tasks(self) -> None:
        self._task_stop.clear()
        self._auto_refresh_task = asyncio.create_task(self._auto_refresh_loop())
        self._background_sample_task = asyncio.create_task(self._background_sample_loop())

    async def stop_background_tasks(self) -> None:
        self._task_stop.set()
        tasks = [
            task
            for task in [self._auto_refresh_task, self._background_sample_task]
            if task is not None
        ]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _auto_refresh_loop(self) -> None:
        while not self._task_stop.is_set():
            try:
                await asyncio.wait_for(
                    self._task_stop.wait(), timeout=AUTO_REFRESH_SECONDS
                )
            except asyncio.TimeoutError:
                pass

            if self._task_stop.is_set():
                return

            if self.auto_mode and self.store.active_cluster:
                try:
                    await self.refresh_active_cluster(trigger="auto-refresh")
                except Exception:
                    continue

    async def _background_sample_loop(self) -> None:
        while not self._task_stop.is_set():
            try:
                await asyncio.wait_for(
                    self._task_stop.wait(), timeout=BACKGROUND_SAMPLE_SECONDS
                )
            except asyncio.TimeoutError:
                pass

            if self._task_stop.is_set():
                return

            if self.auto_mode and self.store.active_cluster:
                try:
                    await self.refresh_active_cluster(trigger="background-sample")
                except Exception:
                    continue

    def _extract_client_settings(
        self, raw_settings: dict[str, Any]
    ) -> tuple[dict[str, Any], ClusterConnectionConfig]:
        normalized: dict[str, Any] = {}
        connection = ClusterConnectionConfig()
        unsupported_java_settings: list[str] = []

        for raw_key, raw_value in raw_settings.items():
            key = str(raw_key)
            if "." not in key:
                normalized[key] = raw_value
                continue

            if key not in SUPPORTED_JAVA_STYLE_SETTINGS:
                unsupported_java_settings.append(key)
                continue

            if key == "security.protocol":
                connection.security_protocol = normalize_optional_string(raw_value)
            elif key == "sasl.mechanism":
                connection.sasl_mechanism = normalize_optional_string(raw_value)
            elif key == "sasl.jaas.config":
                username, password = parse_jaas_credentials(str(raw_value))
                connection.sasl_username = connection.sasl_username or username
                connection.sasl_password = connection.sasl_password or password
            elif key == "ssl.truststore.location":
                connection.truststore_location = normalize_optional_string(raw_value)
            elif key == "ssl.truststore.password":
                connection.truststore_password = normalize_optional_string(raw_value)

        if unsupported_java_settings:
            rendered = ", ".join(sorted(unsupported_java_settings))
            raise ValueError(
                "Unsupported Java-style client settings: "
                f"{rendered}. Use KYRO's structured fields or aiokafka-style option names."
            )

        return normalized, connection

    def _build_client_settings(self, cluster: ClusterConfig) -> dict[str, Any]:
        normalized_settings, legacy_connection = self._extract_client_settings(
            cluster.client_settings
        )
        settings = dict(normalized_settings)
        connection = cluster.connection

        security_protocol = (
            connection.security_protocol
            or legacy_connection.security_protocol
            or normalize_optional_string(settings.get("security_protocol"))
        )
        sasl_mechanism = (
            connection.sasl_mechanism
            or legacy_connection.sasl_mechanism
            or normalize_optional_string(settings.get("sasl_mechanism"))
        )
        sasl_username = (
            connection.sasl_username
            or legacy_connection.sasl_username
            or normalize_optional_string(settings.get("sasl_plain_username"))
        )
        sasl_password = (
            connection.sasl_password
            or legacy_connection.sasl_password
            or normalize_optional_string(settings.get("sasl_plain_password"))
        )
        truststore_location = connection.truststore_location or legacy_connection.truststore_location
        truststore_password = connection.truststore_password or legacy_connection.truststore_password

        if security_protocol:
            security_protocol = security_protocol.upper()
            if security_protocol not in ALLOWED_SECURITY_PROTOCOLS:
                raise ValueError(
                    "Unsupported security protocol. Expected one of: "
                    f"{', '.join(sorted(ALLOWED_SECURITY_PROTOCOLS))}."
                )
            settings["security_protocol"] = security_protocol
        if sasl_mechanism:
            sasl_mechanism = sasl_mechanism.upper()
            if sasl_mechanism not in ALLOWED_SASL_MECHANISMS:
                raise ValueError(
                    "Unsupported SASL mechanism. Expected one of: "
                    f"{', '.join(sorted(ALLOWED_SASL_MECHANISMS))}."
                )
            settings["sasl_mechanism"] = sasl_mechanism
        if sasl_username:
            settings["sasl_plain_username"] = sasl_username
        if sasl_password:
            settings["sasl_plain_password"] = sasl_password

        if truststore_location:
            settings["ssl_context"] = build_ssl_context(truststore_location, truststore_password)
        elif security_protocol in {"SSL", "SASL_SSL"}:
            settings["ssl_context"] = ssl.create_default_context()

        return settings

    def _prepare_cluster(
        self,
        name: str,
        bootstrap_servers: list[str] | str,
        read_only: bool,
        connection: ClusterConnectionConfig,
        client_settings: dict[str, Any],
        require_name: bool = True,
    ) -> ClusterConfig:
        normalized_name = name.strip()
        if require_name and not normalized_name:
            raise HTTPException(status_code=400, detail="Cluster name is required.")
        if not normalized_name:
            normalized_name = "__connection_test__"

        try:
            servers = parse_bootstrap_servers(bootstrap_servers)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        security_protocol = normalize_optional_string(connection.security_protocol)
        if security_protocol:
            security_protocol = security_protocol.upper()
            if security_protocol not in ALLOWED_SECURITY_PROTOCOLS:
                raise HTTPException(
                    status_code=400,
                    detail=(
                        "Unsupported security protocol. Expected one of: "
                        f"{', '.join(sorted(ALLOWED_SECURITY_PROTOCOLS))}."
                    ),
                )

        sasl_mechanism = normalize_optional_string(connection.sasl_mechanism)
        if sasl_mechanism:
            sasl_mechanism = sasl_mechanism.upper()
            if sasl_mechanism not in ALLOWED_SASL_MECHANISMS:
                raise HTTPException(
                    status_code=400,
                    detail=(
                        "Unsupported SASL mechanism. Expected one of: "
                        f"{', '.join(sorted(ALLOWED_SASL_MECHANISMS))}."
                    ),
                )

        sasl_username = normalize_optional_string(connection.sasl_username)
        sasl_password = normalize_optional_string(connection.sasl_password)
        truststore_location = normalize_optional_string(connection.truststore_location)
        truststore_password = normalize_optional_string(connection.truststore_password)

        if security_protocol in {"SASL_PLAINTEXT", "SASL_SSL"}:
            if not sasl_mechanism:
                raise HTTPException(
                    status_code=400,
                    detail="SASL mechanism is required for SASL security protocols.",
                )
            if not sasl_username or not sasl_password:
                raise HTTPException(
                    status_code=400,
                    detail="SASL username and password are required for SASL security protocols.",
                )

        cluster = ClusterConfig(
            name=normalized_name,
            bootstrap_servers=servers,
            read_only=bool(read_only),
            connection=ClusterConnectionConfig(
                security_protocol=security_protocol,
                sasl_mechanism=sasl_mechanism,
                sasl_username=sasl_username,
                sasl_password=sasl_password,
                truststore_location=truststore_location,
                truststore_password=truststore_password,
            ),
            client_settings=client_settings,
        )

        try:
            if not bool(cluster.client_settings.get("demo_mode")):
                self._build_client_settings(cluster)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        return cluster

    async def add_cluster(
        self,
        name: str,
        bootstrap_servers: list[str] | str,
        read_only: bool,
        connection: ClusterConnectionConfig,
        client_settings: dict[str, Any],
    ) -> dict[str, Any]:
        normalized_name = name.strip()
        if normalized_name in self.store.clusters:
            raise HTTPException(status_code=409, detail="Cluster name already exists.")
        cluster = self._prepare_cluster(
            name=name,
            bootstrap_servers=bootstrap_servers,
            read_only=read_only,
            connection=connection,
            client_settings=client_settings,
            require_name=True,
        )

        self.store.add_cluster(cluster)
        return {
            "cluster": ClusterStore._serialize_cluster(cluster, include_secrets=False),
            "active_cluster": self.store.active_cluster,
        }

    async def test_cluster_connection(
        self,
        name: str,
        bootstrap_servers: list[str] | str,
        read_only: bool,
        connection: ClusterConnectionConfig,
        client_settings: dict[str, Any],
    ) -> dict[str, Any]:
        cluster = self._prepare_cluster(
            name=name,
            bootstrap_servers=bootstrap_servers,
            read_only=read_only,
            connection=connection,
            client_settings=client_settings,
            require_name=False,
        )

        if bool(cluster.client_settings.get("demo_mode")):
            return {
                "ok": True,
                "message": "Demo cluster configuration is valid.",
                "cluster_name": cluster.name,
            }

        resolved_settings = self._build_client_settings(cluster)
        admin = AIOKafkaAdminClient(
            bootstrap_servers=cluster.bootstrap_servers,
            **resolved_settings,
        )

        await admin.start()
        try:
            cluster_metadata = await admin.describe_cluster()
            consumer_groups = await admin.list_consumer_groups()
        except Exception as exc:
            raise HTTPException(
                status_code=502,
                detail=f"Connection test failed: {exc}",
            ) from exc
        finally:
            await admin.close()

        return {
            "ok": True,
            "message": "Connection test succeeded.",
            "cluster_name": cluster.name,
            "cluster_id": cluster_metadata.get("cluster_id"),
            "controller_id": cluster_metadata.get("controller_id"),
            "broker_count": len(cluster_metadata.get("brokers") or []),
            "consumer_group_count": len(consumer_groups or []),
        }

    async def add_demo_cluster(self, name: str = "demo-local") -> dict[str, Any]:
        normalized_name = name.strip() or "demo-local"
        if normalized_name not in self.store.clusters:
            cluster = ClusterConfig(
                name=normalized_name,
                bootstrap_servers=["demo:9092"],
                client_settings={"demo_mode": True},
            )
            self.store.add_cluster(cluster)
        else:
            cluster = self.store.clusters[normalized_name]
            if not bool(cluster.client_settings.get("demo_mode")):
                raise HTTPException(
                    status_code=409,
                    detail=f"Cluster '{normalized_name}' already exists and is not a demo cluster.",
                )

        self.store.switch_cluster(normalized_name)
        return {
            "cluster": ClusterStore._serialize_cluster(
                self.store.clusters[normalized_name], include_secrets=False
            ),
            "active_cluster": self.store.active_cluster,
        }

    def list_clusters_payload(self) -> dict[str, Any]:
        return {
            "clusters": self.store.list_clusters(),
            "active_cluster": self.store.active_cluster,
            "auto_mode": self.auto_mode,
            "last_updated": isoformat(self._active_state().last_updated)
            if self.store.active_cluster
            else None,
        }

    def switch_cluster(self, name: str) -> dict[str, Any]:
        try:
            self.store.switch_cluster(name)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail="Cluster not found.") from exc

        return {
            "active_cluster": self.store.active_cluster,
            "auto_mode": self.auto_mode,
        }

    async def set_auto_mode(self, enabled: bool) -> dict[str, Any]:
        self.auto_mode = bool(enabled)
        return {
            "auto_mode": self.auto_mode,
            "auto_refresh_seconds": AUTO_REFRESH_SECONDS,
            "background_sample_seconds": BACKGROUND_SAMPLE_SECONDS,
        }

    async def get_lag_snapshot(self, refresh: bool = False) -> dict[str, Any]:
        if not self.store.active_cluster:
            raise HTTPException(
                status_code=400,
                detail="No active cluster. Add a cluster from the sidebar first.",
            )

        state = self._active_state()
        if refresh or state.last_updated is None:
            return await self.refresh_active_cluster(trigger="manual-refresh")

        return self._snapshot_payload(self.store.active_cluster, state)

    async def refresh_active_cluster(self, trigger: str) -> dict[str, Any]:
        cluster_name = self.store.active_cluster
        if not cluster_name:
            raise HTTPException(status_code=400, detail="No active cluster selected.")

        cluster = self.store.clusters.get(cluster_name)
        if cluster is None:
            raise HTTPException(status_code=404, detail="Active cluster config is missing.")

        try:
            async with self._refresh_lock:
                timestamp = utc_now()
                records = await self._fetch_lag_records(cluster, timestamp)
                state = self.cluster_state.setdefault(cluster_name, ClusterRuntimeState())
                self._apply_records(state, records, timestamp)
                payload = self._snapshot_payload(cluster_name, state)
                self._append_snapshot_log(payload, trigger)
                return payload
        except HTTPException:
            raise
        except Exception as exc:
            raise HTTPException(
                status_code=502,
                detail=f"Failed to fetch lag data from cluster '{cluster_name}': {exc}",
            ) from exc

    def get_partition_details(self, topic: str) -> dict[str, Any]:
        active = self.store.active_cluster
        if not active:
            raise HTTPException(status_code=400, detail="No active cluster selected.")

        state = self.cluster_state.setdefault(active, ClusterRuntimeState())
        metric = state.topic_metrics.get(topic)
        if metric is None:
            raise HTTPException(status_code=404, detail="Topic not found in active snapshot.")

        partitions = [
            {
                "partition": partition,
                "lag_value": lag_value,
                "visual_size": round(math.log10(lag_value + 1), 4),
            }
            for partition, lag_value in sorted(metric.partitions.items(), key=lambda item: item[0])
        ]

        return {
            "cluster": active,
            "topic": topic,
            "last_updated": isoformat(metric.last_updated),
            "partitions": partitions,
        }

    def _active_state(self) -> ClusterRuntimeState:
        active = self.store.active_cluster
        if not active:
            return ClusterRuntimeState()
        return self.cluster_state.setdefault(active, ClusterRuntimeState())

    async def _fetch_lag_records(
        self, cluster: ClusterConfig, timestamp: datetime
    ) -> list[LagRecord]:
        if bool(cluster.client_settings.get("demo_mode")):
            return self._generate_demo_records(cluster, timestamp)

        client_settings = self._build_client_settings(cluster)
        admin = AIOKafkaAdminClient(
            bootstrap_servers=cluster.bootstrap_servers,
            **client_settings,
        )
        consumer: AIOKafkaConsumer | None = None

        await admin.start()
        try:
            groups_raw = await admin.list_consumer_groups()
            group_ids: list[str] = []
            for item in groups_raw:
                if isinstance(item, (tuple, list)):
                    group = item[0]
                else:
                    group = getattr(item, "group_id", None)
                if group:
                    group_ids.append(str(group))

            group_offsets: dict[str, dict[TopicPartition, int]] = {}
            tracked_partitions: set[TopicPartition] = set()

            for group in group_ids:
                try:
                    offsets = await admin.list_consumer_group_offsets(group)
                except Exception:
                    continue

                normalized_offsets: dict[TopicPartition, int] = {}
                for topic_partition, offset_meta in offsets.items():
                    raw_offset = getattr(offset_meta, "offset", offset_meta)
                    if raw_offset is None:
                        continue

                    try:
                        committed = int(raw_offset)
                    except (TypeError, ValueError):
                        continue

                    normalized_offsets[topic_partition] = committed
                    tracked_partitions.add(topic_partition)

                if normalized_offsets:
                    group_offsets[group] = normalized_offsets

            if not tracked_partitions:
                return []

            consumer = AIOKafkaConsumer(
                bootstrap_servers=cluster.bootstrap_servers,
                enable_auto_commit=False,
                **client_settings,
            )
            await consumer.start()

            end_offsets = await consumer.end_offsets(list(tracked_partitions))

            records: list[LagRecord] = []
            for group, offsets in group_offsets.items():
                for topic_partition, committed in offsets.items():
                    latest = int(end_offsets.get(topic_partition, 0))
                    baseline = committed if committed >= 0 else 0
                    lag = max(latest - baseline, 0)
                    records.append(
                        LagRecord(
                            consumer_group=group,
                            topic=topic_partition.topic,
                            partition=topic_partition.partition,
                            lag_value=lag,
                            timestamp=timestamp,
                        )
                    )

            return records
        finally:
            if consumer is not None:
                await consumer.stop()
            await admin.close()

    def _generate_demo_records(
        self, cluster: ClusterConfig, timestamp: datetime
    ) -> list[LagRecord]:
        state = self.demo_state.setdefault(cluster.name, DemoClusterState())
        if not state.topics:
            state.topics = {
                "orders.events": {0: 250_000, 1: 180_000, 2: 210_000, 3: 140_000},
                "payments.processed": {0: 72_000, 1: 58_000, 2: 34_000},
                "inventory.sync": {0: 12_000, 1: 9_500, 2: 8_200, 3: 6_000},
                "audit.critical": {0: 1_900_000, 1: 1_300_000},
                "notifications.dispatch": {0: 3_400, 1: 2_100, 2: 900},
            }

        state.tick += 1
        seed = f"{cluster.name}:{state.tick}"
        rng = random.Random(seed)

        if state.tick % 7 == 0:
            state.topics["replay.backfill"] = {0: 240_000, 1: 170_000}
        if state.tick % 10 == 0 and "replay.backfill" in state.topics:
            state.topics["replay.backfill"] = {0: 0, 1: 0}

        for topic_name, partitions in state.topics.items():
            for partition_id, current in list(partitions.items()):
                if topic_name == "audit.critical":
                    delta = rng.randint(-120_000, 90_000)
                elif topic_name == "notifications.dispatch":
                    delta = rng.randint(-1200, 2000)
                else:
                    pct = rng.uniform(-0.25, 0.18)
                    delta = int(current * pct) + rng.randint(-2500, 3500)

                if state.tick % 9 == 0 and topic_name in {
                    "notifications.dispatch",
                    "inventory.sync",
                }:
                    delta -= rng.randint(5000, 12000)

                if state.tick % 13 == 0 and topic_name == "orders.events":
                    delta += rng.randint(90_000, 180_000)

                next_value = max(current + delta, 0)
                partitions[partition_id] = int(next_value)

        records: list[LagRecord] = []
        for topic_name, partitions in state.topics.items():
            for partition_id, lag_value in partitions.items():
                records.append(
                    LagRecord(
                        consumer_group="demo-consumer-group",
                        topic=topic_name,
                        partition=partition_id,
                        lag_value=int(lag_value),
                        timestamp=timestamp,
                    )
                )

        return records

    def _apply_records(
        self, state: ClusterRuntimeState, records: list[LagRecord], timestamp: datetime
    ) -> None:
        seen_keys: set[tuple[str, str, int]] = set()

        for record in records:
            group_state = state.groups.setdefault(record.consumer_group, GroupState())
            topic_state = group_state.topics.setdefault(record.topic, TopicState())
            partition_state = topic_state.partitions.setdefault(
                record.partition, PartitionState()
            )
            partition_state.samples.append((record.timestamp, record.lag_value))
            seen_keys.add((record.consumer_group, record.topic, record.partition))

        # If a previously tracked partition no longer appears, treat it as zero lag.
        for group_name, group_state in list(state.groups.items()):
            for topic_name, topic_state in list(group_state.topics.items()):
                for partition_id, partition_state in list(topic_state.partitions.items()):
                    if (group_name, topic_name, partition_id) not in seen_keys:
                        partition_state.samples.append((timestamp, 0))

        topic_totals: dict[str, int] = defaultdict(int)
        topic_partition_totals: dict[str, dict[int, int]] = defaultdict(
            lambda: defaultdict(int)
        )

        for group_state in state.groups.values():
            for topic_name, topic_state in group_state.topics.items():
                for partition_id, partition_state in topic_state.partitions.items():
                    if not partition_state.samples:
                        continue
                    latest_lag = partition_state.samples[-1][1]
                    topic_totals[topic_name] += latest_lag
                    topic_partition_totals[topic_name][partition_id] += latest_lag

        all_topics = set(topic_totals.keys()) | set(state.topic_metrics.keys())
        for topic in all_topics:
            total_lag = int(topic_totals.get(topic, 0))
            metric_state = state.topic_metrics.setdefault(topic, TopicMetricState())

            if metric_state.history:
                prev_time, prev_lag = metric_state.history[-1]
            else:
                prev_time, prev_lag = (timestamp, total_lag)

            metric_state.history.append((timestamp, total_lag))
            metric_state.lag_delta = total_lag - prev_lag
            elapsed = max((timestamp - prev_time).total_seconds(), 1.0)
            metric_state.reduction_rate = round(
                max(prev_lag - total_lag, 0) / elapsed,
                4,
            )
            metric_state.zero_cycles = (
                metric_state.zero_cycles + 1 if total_lag == 0 else 0
            )
            metric_state.partitions = {
                int(partition): int(lag)
                for partition, lag in sorted(
                    topic_partition_totals.get(topic, {}).items(), key=lambda item: item[0]
                )
            }
            metric_state.last_updated = timestamp

        removable_topics = [
            topic
            for topic, metric in state.topic_metrics.items()
            if self._latest_total(metric) == 0 and metric.zero_cycles > ZERO_LAG_GRACE_CYCLES
        ]

        for topic in removable_topics:
            state.topic_metrics.pop(topic, None)
            for group_name, group_state in list(state.groups.items()):
                group_state.topics.pop(topic, None)
                if not group_state.topics:
                    state.groups.pop(group_name, None)

        state.last_updated = timestamp

    def _latest_total(self, metric: TopicMetricState) -> int:
        if not metric.history:
            return 0
        return int(metric.history[-1][1])

    def _severity(self, lag_value: int) -> str:
        if lag_value > 1_000_000:
            return "critical"
        if lag_value >= 50_000:
            return "red"
        if lag_value >= 10_000:
            return "orange"
        return "green"

    def _snapshot_payload(
        self, cluster_name: str, state: ClusterRuntimeState
    ) -> dict[str, Any]:
        topics: list[dict[str, Any]] = []

        for topic, metric in state.topic_metrics.items():
            total_lag = self._latest_total(metric)
            retained_zero = total_lag == 0 and metric.zero_cycles <= ZERO_LAG_GRACE_CYCLES
            if total_lag <= 0 and not retained_zero:
                continue

            lag_delta = int(metric.lag_delta)
            trend = "up" if lag_delta > 0 else "down" if lag_delta < 0 else "flat"

            topics.append(
                {
                    "topic": topic,
                    "aggregated_topic_lag": total_lag,
                    "lag_delta": lag_delta,
                    "reduction_rate": metric.reduction_rate,
                    "trend": trend,
                    "visual_size": round(math.log10(total_lag + 1), 4),
                    "severity": self._severity(total_lag),
                    "is_retained_zero": retained_zero,
                    "last_updated": isoformat(metric.last_updated),
                }
            )

        topics.sort(key=lambda item: item["aggregated_topic_lag"], reverse=True)

        return {
            "cluster": cluster_name,
            "auto_mode": self.auto_mode,
            "last_updated": isoformat(state.last_updated),
            "topics": topics,
            "visible_topic_count": len(topics),
        }

    def _append_snapshot_log(self, snapshot: dict[str, Any], trigger: str) -> None:
        entry = {
            "trigger": trigger,
            "captured_at": isoformat(utc_now()),
            **snapshot,
        }

        try:
            SNAPSHOT_LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
            with SNAPSHOT_LOG_PATH.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(entry) + "\n")
        except OSError:
            # Optional debug sink; skip if unavailable.
            return


class ClusterConnectionRequest(BaseModel):
    bootstrap_servers: list[str] | str
    read_only: bool = False
    security_protocol: str | None = None
    sasl_mechanism: str | None = None
    sasl_username: str | None = None
    sasl_password: str | None = None
    truststore_location: str | None = None
    truststore_password: str | None = None
    client_settings: dict[str, Any] = Field(default_factory=dict)


class AddClusterRequest(ClusterConnectionRequest):
    name: str = Field(min_length=1, max_length=128)


class TestClusterRequest(ClusterConnectionRequest):
    name: str = ""


class SwitchClusterRequest(BaseModel):
    name: str


class AutoModeRequest(BaseModel):
    enabled: bool


class DemoClusterRequest(BaseModel):
    name: str = "demo-local"


store = ClusterStore(CLUSTER_CONFIG_PATH)
service = LagMonitorService(store)
app = FastAPI(title="KYRO", version="0.1.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.on_event("startup")
async def startup_event() -> None:
    service.start_background_tasks()


@app.on_event("shutdown")
async def shutdown_event() -> None:
    await service.stop_background_tasks()


@app.get("/api/health")
async def healthcheck() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/api/clusters")
async def list_clusters() -> dict[str, Any]:
    return service.list_clusters_payload()


@app.post("/api/clusters")
async def add_cluster(request: AddClusterRequest) -> dict[str, Any]:
    return await service.add_cluster(
        name=request.name,
        bootstrap_servers=request.bootstrap_servers,
        read_only=request.read_only,
        connection=ClusterConnectionConfig(
            security_protocol=request.security_protocol,
            sasl_mechanism=request.sasl_mechanism,
            sasl_username=request.sasl_username,
            sasl_password=request.sasl_password,
            truststore_location=request.truststore_location,
            truststore_password=request.truststore_password,
        ),
        client_settings=request.client_settings,
    )


@app.post("/api/clusters/test")
async def test_cluster(request: TestClusterRequest) -> dict[str, Any]:
    return await service.test_cluster_connection(
        name=request.name,
        bootstrap_servers=request.bootstrap_servers,
        read_only=request.read_only,
        connection=ClusterConnectionConfig(
            security_protocol=request.security_protocol,
            sasl_mechanism=request.sasl_mechanism,
            sasl_username=request.sasl_username,
            sasl_password=request.sasl_password,
            truststore_location=request.truststore_location,
            truststore_password=request.truststore_password,
        ),
        client_settings=request.client_settings,
    )


@app.post("/api/clusters/demo")
async def add_demo_cluster(request: DemoClusterRequest) -> dict[str, Any]:
    return await service.add_demo_cluster(request.name)


@app.post("/api/clusters/switch")
async def switch_cluster(request: SwitchClusterRequest) -> dict[str, Any]:
    return service.switch_cluster(request.name)


@app.post("/api/uploads/truststore")
async def upload_truststore(file: UploadFile = File(...)) -> dict[str, str]:
    if not file.filename:
        raise HTTPException(status_code=400, detail="Truststore file is required.")

    try:
        location = await save_uploaded_file(file, UPLOADS_DIR)
    except OSError as exc:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to save truststore upload: {exc}",
        ) from exc

    return {"location": str(location)}


@app.get("/api/lag-snapshot")
async def lag_snapshot(refresh: bool = Query(default=False)) -> dict[str, Any]:
    return await service.get_lag_snapshot(refresh=refresh)


@app.post("/api/auto-mode")
async def toggle_auto_mode(request: AutoModeRequest) -> dict[str, Any]:
    return await service.set_auto_mode(request.enabled)


@app.get("/api/topics/{topic}/partitions")
async def topic_partition_details(topic: str) -> dict[str, Any]:
    return service.get_partition_details(topic)


FRONTEND_DIST = BASE_DIR / "frontend" / "dist"
if (FRONTEND_DIST / "assets").exists():
    app.mount(
        "/assets",
        StaticFiles(directory=FRONTEND_DIST / "assets"),
        name="frontend-assets",
    )


@app.get("/", include_in_schema=False)
async def root():
    index_path = FRONTEND_DIST / "index.html"
    if index_path.exists():
        return FileResponse(index_path)
    return JSONResponse(
        {
            "message": "Frontend bundle not found. For local UI dev run: cd frontend && npm run dev"
        },
        status_code=503,
    )


@app.get("/{path:path}", include_in_schema=False)
async def spa_fallback(path: str):
    if path.startswith("api/"):
        raise HTTPException(status_code=404, detail="Not found")

    static_candidate = FRONTEND_DIST / path
    if static_candidate.exists() and static_candidate.is_file():
        return FileResponse(static_candidate)

    index_path = FRONTEND_DIST / "index.html"
    if index_path.exists():
        return FileResponse(index_path)

    raise HTTPException(status_code=404, detail="Frontend bundle not found.")
