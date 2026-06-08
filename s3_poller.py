"""Core S3 polling + shipping logic, decoupled from Azure Functions bindings
so it can be unit-tested and re-invoked from both the timer and HTTP triggers.
"""

from __future__ import annotations

import base64
import json
import logging
import os
import urllib.parse
from dataclasses import dataclass
from typing import Iterable

import boto3
import urllib3
from azure.core.exceptions import ResourceExistsError, ResourceNotFoundError
from azure.data.tables import TableClient, TableServiceClient, UpdateMode

log = logging.getLogger("s3_poller")

_DEFAULT_TABLE = "S3PollerProcessed"


@dataclass
class Config:
    az_function_base_url: str
    az_function_key: str
    a365_tenant_id: str
    s3_bucket: str
    s3_prefixes: list[str]
    agent_map: dict[str, str]
    default_a365_agent_id: str
    aws_region: str
    table_name: str
    max_per_run: int
    http_timeout: int

    @classmethod
    def from_env(cls) -> "Config":
        required = ("AZ_FUNCTION_BASE_URL", "AZ_FUNCTION_KEY", "A365_TENANT_ID", "S3_BUCKET")
        missing = [n for n in required if not os.environ.get(n)]
        if missing:
            raise RuntimeError(f"missing required env vars: {', '.join(missing)}")

        raw_prefixes = os.environ.get("S3_PREFIXES", "")
        prefixes = [p.strip() for p in raw_prefixes.split(",")]
        # Allow a deliberate single empty prefix (whole bucket) via S3_PREFIXES=""
        if not raw_prefixes.strip():
            prefixes = [""]

        agent_map_raw = os.environ.get("AGENT_ID_MAP_JSON", "{}")
        try:
            agent_map = json.loads(agent_map_raw)
        except json.JSONDecodeError as ex:
            raise RuntimeError(f"AGENT_ID_MAP_JSON is not valid JSON: {ex}") from ex
        if not isinstance(agent_map, dict):
            raise RuntimeError("AGENT_ID_MAP_JSON must be a JSON object")

        return cls(
            az_function_base_url=os.environ["AZ_FUNCTION_BASE_URL"].rstrip("/"),
            az_function_key=os.environ["AZ_FUNCTION_KEY"],
            a365_tenant_id=os.environ["A365_TENANT_ID"],
            s3_bucket=os.environ["S3_BUCKET"],
            s3_prefixes=prefixes,
            agent_map={str(k): str(v) for k, v in agent_map.items()},
            default_a365_agent_id=os.environ.get("DEFAULT_A365_AGENT_ID", ""),
            aws_region=os.environ.get("AWS_REGION", "us-east-1"),
            table_name=os.environ.get("CHECKPOINT_TABLE_NAME", _DEFAULT_TABLE),
            max_per_run=int(os.environ.get("MAX_OBJECTS_PER_RUN", "500")),
            http_timeout=int(os.environ.get("HTTP_TIMEOUT_SECONDS", "60")),
        )


def parse_key(key: str) -> dict[str, str]:
    """Extract Hive-style partition values from an S3 key."""
    parts: dict[str, str] = {}
    for segment in key.split("/"):
        if "=" in segment:
            k, _, v = segment.partition("=")
            if k and v:
                parts[k] = urllib.parse.unquote_plus(v)
    return parts


def _content_type_for(key: str) -> str:
    k = key.lower()
    if k.endswith(".jsonl") or k.endswith(".ndjson"):
        return "application/x-ndjson"
    return "application/json"


def _checkpoint_key(bucket: str, key: str) -> tuple[str, str]:
    """Return (PartitionKey, RowKey) for the checkpoint table.

    Azure Table keys cannot contain '/', '\\', '#', '?'. Base64-url the
    full key into the RowKey; partition by bucket so per-bucket queries
    stay cheap.
    """
    row = base64.urlsafe_b64encode(key.encode("utf-8")).decode("ascii").rstrip("=")
    return bucket, row


def _ensure_table(connection_string: str, table_name: str) -> TableClient:
    svc = TableServiceClient.from_connection_string(connection_string)
    try:
        svc.create_table(table_name)
    except ResourceExistsError:
        pass
    return svc.get_table_client(table_name)


def _already_processed(table: TableClient, bucket: str, key: str, etag: str) -> bool:
    pk, rk = _checkpoint_key(bucket, key)
    try:
        existing = table.get_entity(partition_key=pk, row_key=rk)
    except ResourceNotFoundError:
        return False
    return existing.get("ETag") == etag


def _record_processed(table: TableClient, bucket: str, key: str, etag: str, status_code: int) -> None:
    pk, rk = _checkpoint_key(bucket, key)
    table.upsert_entity(
        {
            "PartitionKey": pk,
            "RowKey": rk,
            "Key": key,
            "ETag": etag,
            "StatusCode": status_code,
        },
        mode=UpdateMode.REPLACE,
    )


def _iter_s3_objects(s3, bucket: str, prefix: str, max_keys: int) -> Iterable[dict]:
    paginator = s3.get_paginator("list_objects_v2")
    seen = 0
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []) or []:
            yield obj
            seen += 1
            if seen >= max_keys:
                return


def _build_url(cfg: Config, qs_params: dict[str, str]) -> str:
    qs = {"code": cfg.az_function_key, **{k: v for k, v in qs_params.items() if v}}
    return f"{cfg.az_function_base_url}/transform?{urllib.parse.urlencode(qs)}"


def _ship_object(s3, http: urllib3.PoolManager, cfg: Config, key: str) -> tuple[int, int]:
    """Fetch from S3 and POST to Azure Function /api/transform.

    Returns (status_code, bytes_sent).
    """
    parts = parse_key(key)
    agent_id = parts.get("agent_id", "")
    a365_agent_id = cfg.agent_map.get(agent_id) or cfg.default_a365_agent_id
    if not a365_agent_id:
        raise ValueError(f"no a365AgentId mapping for agent_id={agent_id!r}")

    obj = s3.get_object(Bucket=cfg.s3_bucket, Key=key)
    body = obj["Body"].read()

    qs = {
        "tenantId": cfg.a365_tenant_id,
        "a365AgentId": a365_agent_id,
        "agentName": agent_id,
    }
    if parts.get("version"):
        qs["blueprintId"] = parts["version"]

    url = _build_url(cfg, qs)
    resp = http.request(
        "POST",
        url,
        body=body,
        headers={"Content-Type": _content_type_for(key)},
    )
    if resp.status >= 300:
        snippet = (resp.data or b"")[:500].decode("utf-8", errors="replace")
        raise RuntimeError(f"Azure Function {resp.status}: {snippet}")
    return resp.status, len(body)


def run_once(cfg: Config | None = None) -> dict:
    """Single poll cycle. Returns a summary dict."""
    cfg = cfg or Config.from_env()
    connection_string = os.environ.get("AzureWebJobsStorage")
    if not connection_string:
        raise RuntimeError("AzureWebJobsStorage app setting is required")

    table = _ensure_table(connection_string, cfg.table_name)
    s3 = boto3.client("s3", region_name=cfg.aws_region)
    http = urllib3.PoolManager(timeout=urllib3.Timeout(connect=10, read=cfg.http_timeout))

    processed: list[dict] = []
    skipped: list[dict] = []
    errors: list[dict] = []
    remaining = cfg.max_per_run

    for prefix in cfg.s3_prefixes:
        if remaining <= 0:
            break
        log.info("listing s3://%s/%s (cap=%d)", cfg.s3_bucket, prefix, remaining)
        for obj in _iter_s3_objects(s3, cfg.s3_bucket, prefix, remaining):
            key = obj["Key"]
            etag = (obj.get("ETag") or "").strip('"')

            if _already_processed(table, cfg.s3_bucket, key, etag):
                skipped.append({"key": key, "reason": "already-processed"})
                continue

            try:
                status, n = _ship_object(s3, http, cfg, key)
                _record_processed(table, cfg.s3_bucket, key, etag, status)
                processed.append({"key": key, "status": status, "bytes": n})
                remaining -= 1
                if remaining <= 0:
                    break
            except Exception as ex:  # noqa: BLE001
                log.exception("ship failed for s3://%s/%s", cfg.s3_bucket, key)
                errors.append({"key": key, "error": str(ex)})

    summary = {
        "bucket": cfg.s3_bucket,
        "processed": len(processed),
        "skipped": len(skipped),
        "failed": len(errors),
        "results": processed,
        "errors": errors,
    }
    log.info(
        "done bucket=%s processed=%d skipped=%d failed=%d",
        cfg.s3_bucket, len(processed), len(skipped), len(errors),
    )
    return summary
