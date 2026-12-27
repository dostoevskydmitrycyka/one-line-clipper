#!/usr/bin/env python3
"""
Pluggable S3-compatible temporary object storage pool (zero extra deps).

Works out of the box with Backblaze B2 today, and lets you add Cloudflare R2,
Oracle Cloud (OCI) Object Storage, AWS S3, or additional B2 buckets later just
by appending another entry to `.storage_config.json` -> `"providers"`.

Features:
- Pure stdlib AWS SigV4 signing (works on Python 3.11-3.14, macOS & GitHub Actions)
- Streaming single PUT (low RAM, supports files up to 5 GB on B2/S3)
- ASCII-safe unique object keys (handles Hindi/emoji filenames cleanly for Meta APIs)
- Temporary presigned GET URLs for Private buckets (default 2 hours)
- Context manager `staged_public_url()` that auto-deletes right after publish
- Multi-provider quota check (`quota_gb * max_usage_ratio`) with automatic spillover

CLI:
    python3 -m platform_uploaders.storage_pool --status
    python3 -m platform_uploaders.storage_pool --test
    python3 -m platform_uploaders.storage_pool --cleanup --older-than-hours 24
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import mimetypes
import os
import re
import time
import uuid
import xml.etree.ElementTree as ET
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator
from urllib.parse import quote

import requests

BOT_DIR = Path(__file__).resolve().parent.parent
WORKSPACE_ROOT = BOT_DIR.parent.parent
DEFAULT_CONFIG_PATHS = (
    WORKSPACE_ROOT / ".storage_config.json",
    BOT_DIR / ".storage_config.json",
)
DEFAULT_PRESIGN_TTL = 7200  # 2 hours (enough for Meta/Threads processing)
DEFAULT_TIMEOUT = 300
MAX_PRESIGN_TTL = 604800  # 7 days (SigV4 max)


@dataclass(frozen=True)
class StoredObject:
    provider_id: str
    bucket: str
    endpoint: str
    key: str
    size_bytes: int
    content_type: str = "application/octet-stream"


def _uri_encode(value: str, *, safe: str = "-_.~") -> str:
    return quote(str(value), safe=safe)


def _encode_key_path(key: str) -> str:
    return "/".join(_uri_encode(seg) for seg in key.lstrip("/").split("/"))


def _hmac_sha256(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def _signing_key(secret_key: str, date_stamp: str, region: str, service: str = "s3") -> bytes:
    k_date = _hmac_sha256(("AWS4" + secret_key).encode("utf-8"), date_stamp)
    k_region = _hmac_sha256(k_date, region)
    k_service = _hmac_sha256(k_region, service)
    return _hmac_sha256(k_service, "aws4_request")


def _utc_stamps(now: datetime | None = None) -> tuple[str, str]:
    dt = now or datetime.now(timezone.utc)
    return dt.strftime("%Y%m%dT%H%M%SZ"), dt.strftime("%Y%m%d")


def _build_env_config() -> dict[str, Any] | None:
    raw_json = os.environ.get("STORAGE_CONFIG_JSON", "").strip()
    if raw_json:
        try:
            data = json.loads(raw_json)
            if isinstance(data, dict) and data.get("providers"):
                return data
        except Exception:
            pass

    key_id = os.environ.get("B2_KEY_ID", "").strip()
    app_key = os.environ.get("B2_APP_KEY", "").strip()
    bucket = os.environ.get("B2_BUCKET", "").strip()
    endpoint = os.environ.get("B2_ENDPOINT", "").strip()
    region = os.environ.get("B2_REGION", "").strip()
    if key_id and app_key and bucket and endpoint:
        if not region:
            m = re.match(r"s3\.([^.]+)\.", endpoint)
            region = m.group(1) if m else "us-east-1"
        return {
            "default_provider": f"b2-{bucket}",
            "presign_ttl_seconds": int(os.environ.get("STORAGE_PRESIGN_TTL", DEFAULT_PRESIGN_TTL)),
            "auto_delete_after_publish": True,
            "providers": [
                {
                    "id": f"b2-{bucket}",
                    "type": "s3",
                    "provider": "backblaze_b2",
                    "enabled": True,
                    "priority": 1,
                    "bucket": bucket,
                    "endpoint": endpoint,
                    "region": region,
                    "access_key_id": key_id,
                    "secret_access_key": app_key,
                    "addressing_style": "path",
                    "quota_gb": float(os.environ.get("B2_QUOTA_GB", 10)),
                    "max_usage_ratio": 0.9,
                    "key_prefix": os.environ.get("B2_KEY_PREFIX", "staging/"),
                    "public_base_url": os.environ.get("B2_PUBLIC_BASE_URL", ""),
                }
            ],
        }
    return None


def find_config_path() -> Path | None:
    env_path = os.environ.get("STORAGE_CONFIG_PATH", "").strip()
    if env_path:
        p = Path(env_path).expanduser()
        return p if p.exists() else None
    for p in DEFAULT_CONFIG_PATHS:
        if p.exists():
            return p
    return None


def load_storage_config() -> dict[str, Any]:
    env_cfg = _build_env_config()
    if env_cfg is not None:
        return env_cfg
    path = find_config_path()
    if path is None:
        return {"providers": []}
    with path.open("r", encoding="utf-8") as fh:
        data = json.load(fh)
    return data if isinstance(data, dict) else {"providers": []}


def get_active_providers(config: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    cfg = config if config is not None else load_storage_config()
    providers = [
        p
        for p in cfg.get("providers", [])
        if isinstance(p, dict)
        and p.get("enabled", True)
        and p.get("bucket")
        and p.get("endpoint")
        and p.get("access_key_id")
        and p.get("secret_access_key")
    ]
    providers.sort(key=lambda p: (int(p.get("priority", 100)), str(p.get("id", ""))))
    return providers


def get_provider(provider_id: str, config: dict[str, Any] | None = None) -> dict[str, Any]:
    for p in get_active_providers(config):
        if p.get("id") == provider_id:
            return p
    raise KeyError(f"Storage provider '{provider_id}' not found or disabled.")


def is_configured() -> bool:
    return bool(get_active_providers())


def _host_and_canonical_uri(provider: dict[str, Any], key: str = "") -> tuple[str, str, str]:
    endpoint = str(provider["endpoint"]).strip().removeprefix("https://").removeprefix("http://").rstrip("/")
    bucket = str(provider["bucket"]).strip()
    style = str(provider.get("addressing_style", "path")).strip().lower()
    encoded_key = _encode_key_path(key) if key else ""

    if style == "virtual":
        host = f"{bucket}.{endpoint}"
        canonical_uri = f"/{encoded_key}" if encoded_key else "/"
    else:
        host = endpoint
        canonical_uri = f"/{_uri_encode(bucket)}/{encoded_key}" if encoded_key else f"/{_uri_encode(bucket)}"

    url = f"https://{host}{canonical_uri}"
    return host, canonical_uri, url


def _canonical_query_string(params: dict[str, str]) -> str:
    if not params:
        return ""
    items = sorted((_uri_encode(k), _uri_encode(v)) for k, v in params.items())
    return "&".join(f"{k}={v}" for k, v in items)


def _signed_headers(
    provider: dict[str, Any],
    method: str,
    key: str,
    *,
    query: dict[str, str] | None = None,
    extra_headers: dict[str, str] | None = None,
    payload_hash: str = "UNSIGNED-PAYLOAD",
) -> tuple[str, dict[str, str]]:
    host, canonical_uri, base_url = _host_and_canonical_uri(provider, key)
    amz_date, date_stamp = _utc_stamps()
    region = str(provider.get("region") or "us-east-1").strip()
    access_key = str(provider["access_key_id"]).strip()
    secret_key = str(provider["secret_access_key"]).strip()

    q = dict(query or {})
    canonical_qs = _canonical_query_string(q)
    full_url = f"{base_url}?{canonical_qs}" if canonical_qs else base_url

    headers_to_sign: dict[str, str] = {
        "host": host,
        "x-amz-content-sha256": payload_hash,
        "x-amz-date": amz_date,
    }
    req_headers: dict[str, str] = {
        "Host": host,
        "x-amz-content-sha256": payload_hash,
        "x-amz-date": amz_date,
    }
    for k, v in (extra_headers or {}).items():
        lk = k.lower().strip()
        sv = str(v).strip()
        req_headers[k] = sv
        if lk in ("content-type", "content-md5", "cache-control") or lk.startswith("x-amz-"):
            headers_to_sign[lk] = sv

    sorted_keys = sorted(headers_to_sign.keys())
    canonical_headers = "".join(f"{k}:{re.sub(r' +', ' ', headers_to_sign[k].strip())}\n" for k in sorted_keys)
    signed_headers_str = ";".join(sorted_keys)

    canonical_request = "\n".join(
        [method.upper(), canonical_uri, canonical_qs, canonical_headers, signed_headers_str, payload_hash]
    )
    credential_scope = f"{date_stamp}/{region}/s3/aws4_request"
    string_to_sign = "\n".join(
        [
            "AWS4-HMAC-SHA256",
            amz_date,
            credential_scope,
            hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
        ]
    )
    k_sign = _signing_key(secret_key, date_stamp, region, "s3")
    signature = hmac.new(k_sign, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()

    req_headers["Authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{credential_scope}, "
        f"SignedHeaders={signed_headers_str}, Signature={signature}"
    )
    return full_url, req_headers


def _strip_xml_ns(tag: str) -> str:
    return tag.split("}", 1)[-1] if "}" in tag else tag


def list_objects(
    provider: dict[str, Any],
    *,
    prefix: str = "",
    max_pages: int = 50,
    timeout: int = 30,
) -> list[dict[str, Any]]:
    """List objects in an S3-compatible bucket via ListObjectsV2."""
    results: list[dict[str, Any]] = []
    continuation_token = ""

    for _ in range(max_pages):
        query: dict[str, str] = {"list-type": "2", "max-keys": "1000"}
        if prefix:
            query["prefix"] = prefix
        if continuation_token:
            query["continuation-token"] = continuation_token

        url, headers = _signed_headers(provider, "GET", "", query=query)
        resp = requests.get(url, headers=headers, timeout=timeout)
        if not resp.ok:
            raise RuntimeError(
                f"ListObjectsV2 failed on {provider['id']} ({resp.status_code}): {resp.text[:300]}"
            )

        root = ET.fromstring(resp.content)
        is_truncated = False
        next_token = ""
        for elem in root:
            name = _strip_xml_ns(elem.tag)
            if name == "Contents":
                entry: dict[str, Any] = {}
                for child in elem:
                    cname = _strip_xml_ns(child.tag)
                    if cname == "Key":
                        entry["key"] = child.text or ""
                    elif cname == "Size":
                        entry["size"] = int(child.text or 0)
                    elif cname == "LastModified":
                        entry["last_modified"] = child.text or ""
                if entry.get("key"):
                    results.append(entry)
            elif name == "IsTruncated":
                is_truncated = (elem.text or "").lower() == "true"
            elif name == "NextContinuationToken":
                next_token = elem.text or ""

        if not is_truncated or not next_token:
            break
        continuation_token = next_token

    return results


def get_bucket_usage_bytes(provider: dict[str, Any], *, prefix: str = "") -> tuple[int, int]:
    """Return (total_bytes, object_count)."""
    objs = list_objects(provider, prefix=prefix)
    total = sum(int(o.get("size", 0)) for o in objs)
    return total, len(objs)


def pick_provider(
    required_bytes: int = 0,
    *,
    provider_id: str | None = None,
    config: dict[str, Any] | None = None,
    check_quota: bool = True,
) -> dict[str, Any]:
    """Choose the highest-priority enabled provider that fits `required_bytes`."""
    cfg = config if config is not None else load_storage_config()
    if provider_id:
        return get_provider(provider_id, cfg)

    providers = get_active_providers(cfg)
    if not providers:
        raise RuntimeError(
            "No storage provider configured. Create .storage_config.json (see .storage_config.example.json)."
        )
    if len(providers) == 1 or not check_quota:
        return providers[0]

    last_err = ""
    for p in providers:
        quota_gb = float(p.get("quota_gb", 0) or 0)
        ratio = float(p.get("max_usage_ratio", 0.9) or 0.9)
        if quota_gb <= 0:
            return p
        budget_bytes = int(quota_gb * (1024 ** 3) * ratio)
        try:
            used_bytes, _ = get_bucket_usage_bytes(p)
            if used_bytes + required_bytes <= budget_bytes:
                return p
            last_err = (
                f"{p['id']} full ({used_bytes / (1024**3):.2f}/{quota_gb:.1f} GB, cap {ratio*100:.0f}%)"
            )
        except Exception as exc:
            last_err = f"{p['id']} check failed: {exc}"
    raise RuntimeError(f"All storage providers are full or unreachable. Last: {last_err}")


def make_safe_object_key(local_path: Path, prefix: str = "staging/", tag: str = "") -> str:
    """Build an ASCII-safe unique object key suitable for Meta/Threads URL fetching."""
    ext = local_path.suffix.lower() or ".mp4"
    if not re.match(r"^\.[a-z0-9]{1,8}$", ext):
        ext = ".mp4"
    clean_tag = re.sub(r"[^a-zA-Z0-9_-]+", "_", (tag or "").strip().lower()).strip("_")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    uid = uuid.uuid4().hex[:10]
    base_prefix = prefix.strip("/")
    parts = [p for p in (base_prefix, clean_tag, f"{stamp}_{uid}{ext}") if p]
    return "/".join(parts)


def upload_file(
    local_path: str | Path,
    *,
    key: str | None = None,
    tag: str = "",
    content_type: str | None = None,
    provider_id: str | None = None,
    check_quota: bool = True,
    timeout: int = DEFAULT_TIMEOUT,
) -> StoredObject:
    """Stream a local file to an S3-compatible bucket (supports files up to 5 GB)."""
    path = Path(local_path)
    if not path.is_file():
        raise FileNotFoundError(f"File not found for upload: {path}")

    size_bytes = path.stat().st_size
    if size_bytes > 5 * 1024 * 1024 * 1024:
        raise ValueError(f"Single PUT upload supports up to 5 GB; file is {size_bytes / (1024**3):.2f} GB.")

    cfg = load_storage_config()
    provider = pick_provider(size_bytes, provider_id=provider_id, config=cfg, check_quota=check_quota)
    obj_key = key or make_safe_object_key(path, prefix=str(provider.get("key_prefix", "staging/")), tag=tag)
    ctype = content_type or mimetypes.guess_type(str(path))[0] or "video/mp4"

    url, headers = _signed_headers(
        provider,
        "PUT",
        obj_key,
        extra_headers={
            "Content-Type": ctype,
            "Content-Length": str(size_bytes),
        },
        payload_hash="UNSIGNED-PAYLOAD",
    )
    with path.open("rb") as fh:
        resp = requests.put(url, data=fh, headers=headers, timeout=timeout)
    if resp.status_code not in (200, 201, 204):
        raise RuntimeError(
            f"Upload to {provider['id']} failed ({resp.status_code}): {resp.text[:350]}"
        )

    return StoredObject(
        provider_id=str(provider["id"]),
        bucket=str(provider["bucket"]),
        endpoint=str(provider["endpoint"]),
        key=obj_key,
        size_bytes=size_bytes,
        content_type=ctype,
    )


def generate_presigned_get_url(
    target: StoredObject | str,
    *,
    key: str | None = None,
    expires_seconds: int | None = None,
) -> str:
    """Generate a temporary SigV4 presigned GET URL (or plain public URL if configured)."""
    cfg = load_storage_config()
    if isinstance(target, StoredObject):
        provider = get_provider(target.provider_id, cfg)
        obj_key = target.key
    else:
        provider = get_provider(target, cfg)
        if not key:
            raise ValueError("key is required when passing a provider_id string.")
        obj_key = key

    public_base = str(provider.get("public_base_url", "") or "").rstrip("/")
    if public_base:
        return f"{public_base}/{_encode_key_path(obj_key)}"

    ttl = int(expires_seconds or cfg.get("presign_ttl_seconds") or DEFAULT_PRESIGN_TTL)
    ttl = max(60, min(ttl, MAX_PRESIGN_TTL))

    host, canonical_uri, base_url = _host_and_canonical_uri(provider, obj_key)
    amz_date, date_stamp = _utc_stamps()
    region = str(provider.get("region") or "us-east-1").strip()
    access_key = str(provider["access_key_id"]).strip()
    secret_key = str(provider["secret_access_key"]).strip()
    credential_scope = f"{date_stamp}/{region}/s3/aws4_request"

    query = {
        "X-Amz-Algorithm": "AWS4-HMAC-SHA256",
        "X-Amz-Credential": f"{access_key}/{credential_scope}",
        "X-Amz-Date": amz_date,
        "X-Amz-Expires": str(ttl),
        "X-Amz-SignedHeaders": "host",
    }
    canonical_qs = _canonical_query_string(query)
    canonical_request = "\n".join(
        ["GET", canonical_uri, canonical_qs, f"host:{host}\n", "host", "UNSIGNED-PAYLOAD"]
    )
    string_to_sign = "\n".join(
        [
            "AWS4-HMAC-SHA256",
            amz_date,
            credential_scope,
            hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
        ]
    )
    k_sign = _signing_key(secret_key, date_stamp, region, "s3")
    signature = hmac.new(k_sign, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()
    return f"{base_url}?{canonical_qs}&X-Amz-Signature={signature}"


def delete_object(
    target: StoredObject | str,
    *,
    key: str | None = None,
    timeout: int = 30,
) -> bool:
    """Delete an object from its S3-compatible bucket. Returns True on 200/204."""
    cfg = load_storage_config()
    if isinstance(target, StoredObject):
        provider = get_provider(target.provider_id, cfg)
        obj_key = target.key
    else:
        provider = get_provider(target, cfg)
        if not key:
            raise ValueError("key is required when passing a provider_id string.")
        obj_key = key

    url, headers = _signed_headers(provider, "DELETE", obj_key)
    resp = requests.delete(url, headers=headers, timeout=timeout)
    if resp.status_code in (200, 204, 404):
        return True
    raise RuntimeError(f"Delete failed on {provider['id']} ({resp.status_code}): {resp.text[:250]}")


@contextmanager
def staged_public_url(
    local_path: str | Path,
    *,
    tag: str = "",
    expires_seconds: int | None = None,
    auto_delete: bool | None = None,
    provider_id: str | None = None,
) -> Iterator[tuple[str, StoredObject]]:
    """
    Upload `local_path`, yield `(https_url, stored_obj)`, and auto-delete in `finally:`.
    If `auto_delete` is None, reads `auto_delete_after_publish` from `.storage_config.json` (default True).
    """
    cfg = load_storage_config()
    should_delete = bool(cfg.get("auto_delete_after_publish", True)) if auto_delete is None else auto_delete
    stored = upload_file(local_path, tag=tag, provider_id=provider_id)
    try:
        url = generate_presigned_get_url(stored, expires_seconds=expires_seconds)
        yield url, stored
    finally:
        if should_delete:
            try:
                delete_object(stored)
            except Exception as exc:
                print(f"[storage_pool] Cleanup warning for {stored.provider_id}/{stored.key}: {exc}", flush=True)


def cleanup_stale(older_than_hours: float = 24.0, prefix: str | None = None) -> dict[str, int]:
    """Delete objects under each provider's staging prefix older than `older_than_hours`."""
    cutoff = time.time() - (older_than_hours * 3600.0)
    stats: dict[str, int] = {"checked": 0, "deleted": 0, "errors": 0}
    for provider in get_active_providers():
        pfx = prefix if prefix is not None else str(provider.get("key_prefix", "staging/"))
        for obj in list_objects(provider, prefix=pfx):
            stats["checked"] += 1
            lm = str(obj.get("last_modified", ""))
            try:
                dt = datetime.fromisoformat(lm.replace("Z", "+00:00"))
                if dt.timestamp() > cutoff:
                    continue
            except Exception:
                continue
            try:
                delete_object(str(provider["id"]), key=obj["key"])
                stats["deleted"] += 1
            except Exception:
                stats["errors"] += 1
    return stats


def _cli() -> int:
    parser = argparse.ArgumentParser(description="Pluggable S3/Backblaze B2 Storage Pool")
    parser.add_argument("--status", action="store_true", help="Show usage for all enabled providers")
    parser.add_argument("--test", action="store_true", help="Smoke-test upload, presigned GET, and delete")
    parser.add_argument("--cleanup", action="store_true", help="Delete stale staging files")
    parser.add_argument("--older-than-hours", type=float, default=24.0)
    args = parser.parse_args()

    if args.status or (not args.test and not args.cleanup):
        providers = get_active_providers()
        if not providers:
            print("No active storage providers configured.")
            return 1
        for p in providers:
            used_b, count = get_bucket_usage_bytes(p)
            quota_gb = float(p.get("quota_gb", 0) or 0)
            used_mb = used_b / (1024 ** 2)
            print(
                f"[{p['id']}] provider={p.get('provider')} bucket={p['bucket']} "
                f"used={used_mb:.2f} MB / {quota_gb:.1f} GB objects={count} endpoint={p['endpoint']}"
            )

    if args.test:
        import tempfile

        payload = f"onelinecliper-smoke-{uuid.uuid4().hex}".encode("utf-8")
        with tempfile.NamedTemporaryFile(suffix=".txt", delete=False) as tf:
            tf.write(payload)
            tmp_path = Path(tf.name)
        try:
            with staged_public_url(tmp_path, tag="smoke_test", expires_seconds=300, auto_delete=True) as (url, stored):
                r = requests.get(url, timeout=30)
                if r.status_code != 200 or r.content != payload:
                    raise RuntimeError(f"Presigned GET mismatch: HTTP {r.status_code}, len={len(r.content)}")
                print(f"SMOKE OK: uploaded & fetched {stored.provider_id}/{stored.key} ({stored.size_bytes} bytes)")
            # Confirm deletion
            remaining = [o["key"] for o in list_objects(get_provider(stored.provider_id), prefix=stored.key)]
            print("DELETE OK:" if stored.key not in remaining else "DELETE WARN: still listed!", stored.key)
        finally:
            tmp_path.unlink(missing_ok=True)

    if args.cleanup:
        print("Cleanup result:", cleanup_stale(older_than_hours=args.older_than_hours))

    return 0


if __name__ == "__main__":
    raise SystemExit(_cli())
