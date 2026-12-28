#!/usr/bin/env python3
"""
b2_storage.py - Zero-dependency S3-compatible / Backblaze B2 transfer helper.

Used by:
- GitHub Actions (`cloud_download.yml` and `cloud_clipper.yml`) to upload finished
  downloads/clips into organized Backblaze B2 folders (instead of the 500 MB
  GitHub Actions artifact pool).
- Local `mycliper/cloud_runner.py` & `yt-studio-bot/cloud_collector.py` to pull
  files directly into the exact target local folder and auto-delete from B2
  only after every file is downloaded and byte-size verified.

Uses ONLY Python stdlib (`http.client`, `urllib`, `hmac`, `hashlib`, `xml`) so it
runs identically in `mycliper/.venv`, `yt-studio-bot/.venv`, system Python, and
GitHub Actions with zero extra pip installs.
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import http.client
import json
import mimetypes
import os
import re
import ssl
import sys
import uuid
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set, Tuple
from urllib.parse import quote

BASE_DIR = Path(__file__).resolve().parent
WORKSPACE_ROOT = BASE_DIR.parent
DEFAULT_CONFIG_PATHS = (
    WORKSPACE_ROOT / ".storage_config.json",
    BASE_DIR / ".storage_config.json",
)
CHUNK_SIZE = 256 * 1024
DEFAULT_TIMEOUT = 300
MANIFEST_NAME = "_manifest.json"


def _ssl_context() -> ssl.SSLContext:
    try:
        import certifi
        return ssl.create_default_context(cafile=certifi.where())
    except Exception:
        return ssl.create_default_context()


def sanitize_folder_slug(value: str, fallback: str = "default") -> str:
    """Turn a folder name or channel_id into a clean ASCII B2 path segment."""
    s = re.sub(r"[^a-zA-Z0-9_-]+", "_", (value or "").strip().lower()).strip("_-")
    return s[:64] if s else fallback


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


def _utc_stamps() -> Tuple[str, str]:
    dt = datetime.now(timezone.utc)
    return dt.strftime("%Y%m%dT%H%M%SZ"), dt.strftime("%Y%m%d")


def _canonical_query(params: Dict[str, str]) -> str:
    if not params:
        return ""
    return "&".join(f"{k}={v}" for k, v in sorted((_uri_encode(k), _uri_encode(v)) for k, v in params.items()))


def load_b2_config() -> Optional[Dict[str, Any]]:
    """
    Resolve active S3/B2 provider config from:
    1. `STORAGE_CONFIG_JSON` env var
    2. `B2_KEY_ID` + `B2_APP_KEY` + `B2_BUCKET` + `B2_ENDPOINT` env vars
    3. `.storage_config.json` at workspace root (or `mycliper/`)
    """
    raw_json = os.environ.get("STORAGE_CONFIG_JSON", "").strip()
    if raw_json:
        try:
            doc = json.loads(raw_json)
            providers = [
                p for p in doc.get("providers", [])
                if isinstance(p, dict)
                and p.get("enabled", True)
                and p.get("bucket")
                and p.get("endpoint")
                and p.get("access_key_id")
                and p.get("secret_access_key")
            ]
            if providers:
                providers.sort(key=lambda p: (int(p.get("priority", 100)), str(p.get("id", ""))))
                return providers[0]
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
            "id": f"b2-{bucket}",
            "provider": "backblaze_b2",
            "bucket": bucket,
            "endpoint": endpoint,
            "region": region,
            "access_key_id": key_id,
            "secret_access_key": app_key,
            "addressing_style": "path",
        }

    env_path = os.environ.get("STORAGE_CONFIG_PATH", "").strip()
    paths = [Path(env_path).expanduser()] if env_path else list(DEFAULT_CONFIG_PATHS)
    for cfg_path in paths:
        if not cfg_path.exists():
            continue
        try:
            doc = json.loads(cfg_path.read_text(encoding="utf-8"))
            providers = [
                p for p in doc.get("providers", [])
                if isinstance(p, dict)
                and p.get("enabled", True)
                and p.get("bucket")
                and p.get("endpoint")
                and p.get("access_key_id")
                and p.get("secret_access_key")
            ]
            if providers:
                providers.sort(key=lambda p: (int(p.get("priority", 100)), str(p.get("id", ""))))
                return providers[0]
        except Exception:
            continue
    return None


def is_configured() -> bool:
    return load_b2_config() is not None


def _host_and_uri(cfg: Dict[str, Any], key: str = "") -> Tuple[str, str]:
    endpoint = str(cfg["endpoint"]).strip().removeprefix("https://").removeprefix("http://").rstrip("/")
    bucket = str(cfg["bucket"]).strip()
    style = str(cfg.get("addressing_style", "path")).strip().lower()
    encoded_key = _encode_key_path(key) if key else ""
    if style == "virtual":
        host = f"{bucket}.{endpoint}"
        uri = f"/{encoded_key}" if encoded_key else "/"
    else:
        host = endpoint
        uri = f"/{_uri_encode(bucket)}/{encoded_key}" if encoded_key else f"/{_uri_encode(bucket)}"
    return host, uri


def _sign_request(
    cfg: Dict[str, Any],
    method: str,
    key: str,
    *,
    query: Optional[Dict[str, str]] = None,
    extra_headers: Optional[Dict[str, str]] = None,
    payload_hash: str = "UNSIGNED-PAYLOAD",
) -> Tuple[str, str, Dict[str, str]]:
    host, uri = _host_and_uri(cfg, key)
    amz_date, date_stamp = _utc_stamps()
    region = str(cfg.get("region") or "us-east-1").strip()
    access_key = str(cfg["access_key_id"]).strip()
    secret_key = str(cfg["secret_access_key"]).strip()

    canonical_qs = _canonical_query(query or {})
    target = f"{uri}?{canonical_qs}" if canonical_qs else uri

    sign_headers: Dict[str, str] = {
        "host": host,
        "x-amz-content-sha256": payload_hash,
        "x-amz-date": amz_date,
    }
    req_headers: Dict[str, str] = {
        "Host": host,
        "x-amz-content-sha256": payload_hash,
        "x-amz-date": amz_date,
    }
    for k, v in (extra_headers or {}).items():
        lk = k.lower().strip()
        sv = str(v).strip()
        req_headers[k] = sv
        if lk in ("content-type", "content-md5", "cache-control") or lk.startswith("x-amz-"):
            sign_headers[lk] = sv

    sorted_keys = sorted(sign_headers.keys())
    canonical_headers = "".join(f"{k}:{re.sub(r' +', ' ', sign_headers[k].strip())}\n" for k in sorted_keys)
    signed_str = ";".join(sorted_keys)

    canonical_request = "\n".join(
        [method.upper(), uri, canonical_qs, canonical_headers, signed_str, payload_hash]
    )
    scope = f"{date_stamp}/{region}/s3/aws4_request"
    string_to_sign = "\n".join(
        [
            "AWS4-HMAC-SHA256",
            amz_date,
            scope,
            hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
        ]
    )
    k_sign = _signing_key(secret_key, date_stamp, region, "s3")
    sig = hmac.new(k_sign, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()
    req_headers["Authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={signed_str}, Signature={sig}"
    )
    return host, target, req_headers


def _strip_ns(tag: str) -> str:
    return tag.split("}", 1)[-1] if "}" in tag else tag


def list_objects(
    prefix: str = "",
    *,
    cfg: Optional[Dict[str, Any]] = None,
    max_pages: int = 50,
    timeout: int = 30,
) -> List[Dict[str, Any]]:
    conf = cfg or load_b2_config()
    if not conf:
        raise RuntimeError("No Backblaze B2 / S3 config found.")
    results: List[Dict[str, Any]] = []
    continuation = ""
    for _ in range(max_pages):
        q: Dict[str, str] = {"list-type": "2", "max-keys": "1000"}
        if prefix:
            q["prefix"] = prefix
        if continuation:
            q["continuation-token"] = continuation
        host, target, headers = _sign_request(conf, "GET", "", query=q)
        conn = http.client.HTTPSConnection(host, 443, timeout=timeout, context=_ssl_context())
        try:
            conn.request("GET", target, headers=headers)
            resp = conn.getresponse()
            body = resp.read()
            if resp.status != 200:
                raise RuntimeError(f"ListObjectsV2 HTTP {resp.status}: {body[:300].decode('utf-8', 'replace')}")
        finally:
            conn.close()

        root = ET.fromstring(body)
        truncated = False
        next_tok = ""
        for elem in root:
            name = _strip_ns(elem.tag)
            if name == "Contents":
                entry: Dict[str, Any] = {}
                for child in elem:
                    cn = _strip_ns(child.tag)
                    if cn == "Key":
                        entry["key"] = child.text or ""
                    elif cn == "Size":
                        entry["size"] = int(child.text or 0)
                    elif cn == "LastModified":
                        entry["last_modified"] = child.text or ""
                if entry.get("key"):
                    results.append(entry)
            elif name == "IsTruncated":
                truncated = (elem.text or "").lower() == "true"
            elif name == "NextContinuationToken":
                next_tok = elem.text or ""
        if not truncated or not next_tok:
            break
        continuation = next_tok
    return results


def put_file(
    local_path: Path,
    key: str,
    *,
    content_type: Optional[str] = None,
    cfg: Optional[Dict[str, Any]] = None,
    timeout: int = DEFAULT_TIMEOUT,
) -> int:
    """Stream `local_path` to B2/S3 via SigV4 PUT (zero full-file RAM buffering)."""
    conf = cfg or load_b2_config()
    if not conf:
        raise RuntimeError("No Backblaze B2 / S3 config found.")
    size_bytes = local_path.stat().st_size
    if size_bytes > 5 * 1024 * 1024 * 1024:
        raise ValueError(f"Single PUT max is 5 GB (got {size_bytes / (1024**3):.2f} GB).")
    ctype = content_type or mimetypes.guess_type(str(local_path))[0] or "application/octet-stream"
    host, target, headers = _sign_request(
        conf,
        "PUT",
        key,
        extra_headers={
            "Content-Type": ctype,
            "Content-Length": str(size_bytes),
        },
        payload_hash="UNSIGNED-PAYLOAD",
    )
    conn = http.client.HTTPSConnection(host, 443, timeout=timeout, context=_ssl_context())
    try:
        conn.putrequest("PUT", target, skip_host=True, skip_accept_encoding=True)
        for k, v in headers.items():
            conn.putheader(k, v)
        conn.endheaders()
        with local_path.open("rb") as fh:
            while True:
                chunk = fh.read(CHUNK_SIZE)
                if not chunk:
                    break
                conn.send(chunk)
        resp = conn.getresponse()
        body = resp.read()
        if resp.status not in (200, 201, 204):
            raise RuntimeError(f"PUT {key} HTTP {resp.status}: {body[:300].decode('utf-8', 'replace')}")
        return size_bytes
    finally:
        conn.close()


def put_bytes(
    data: bytes,
    key: str,
    *,
    content_type: str = "application/json",
    cfg: Optional[Dict[str, Any]] = None,
    timeout: int = 60,
) -> int:
    conf = cfg or load_b2_config()
    if not conf:
        raise RuntimeError("No Backblaze B2 / S3 config found.")
    host, target, headers = _sign_request(
        conf,
        "PUT",
        key,
        extra_headers={
            "Content-Type": content_type,
            "Content-Length": str(len(data)),
        },
        payload_hash="UNSIGNED-PAYLOAD",
    )
    conn = http.client.HTTPSConnection(host, 443, timeout=timeout, context=_ssl_context())
    try:
        conn.request("PUT", target, body=data, headers=headers)
        resp = conn.getresponse()
        body = resp.read()
        if resp.status not in (200, 201, 204):
            raise RuntimeError(f"PUT {key} HTTP {resp.status}: {body[:300].decode('utf-8', 'replace')}")
        return len(data)
    finally:
        conn.close()


def get_bytes(key: str, *, cfg: Optional[Dict[str, Any]] = None, timeout: int = 60) -> bytes:
    conf = cfg or load_b2_config()
    if not conf:
        raise RuntimeError("No Backblaze B2 / S3 config found.")
    host, target, headers = _sign_request(conf, "GET", key)
    conn = http.client.HTTPSConnection(host, 443, timeout=timeout, context=_ssl_context())
    try:
        conn.request("GET", target, headers=headers)
        resp = conn.getresponse()
        body = resp.read()
        if resp.status != 200:
            raise RuntimeError(f"GET {key} HTTP {resp.status}: {body[:300].decode('utf-8', 'replace')}")
        return body
    finally:
        conn.close()


def download_file(
    key: str,
    dest_path: Path,
    *,
    expected_size: Optional[int] = None,
    cfg: Optional[Dict[str, Any]] = None,
    timeout: int = DEFAULT_TIMEOUT,
    progress_cb: Optional[Callable[[int, int], None]] = None,
) -> int:
    """Stream an object from B2/S3 directly to `dest_path` via atomic `.part` rename."""
    conf = cfg or load_b2_config()
    if not conf:
        raise RuntimeError("No Backblaze B2 / S3 config found.")
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    part_path = dest_path.with_name(f".{dest_path.name}.{uuid.uuid4().hex[:6]}.part")
    host, target, headers = _sign_request(conf, "GET", key)
    conn = http.client.HTTPSConnection(host, 443, timeout=timeout, context=_ssl_context())
    received = 0
    try:
        conn.request("GET", target, headers=headers)
        resp = conn.getresponse()
        if resp.status != 200:
            err = resp.read()[:300].decode("utf-8", "replace")
            raise RuntimeError(f"GET {key} HTTP {resp.status}: {err}")
        total = int(resp.getheader("Content-Length") or expected_size or 0)
        with part_path.open("wb") as fh:
            while True:
                chunk = resp.read(CHUNK_SIZE)
                if not chunk:
                    break
                fh.write(chunk)
                received += len(chunk)
                if progress_cb:
                    try:
                        progress_cb(received, total)
                    except Exception:
                        pass
        if expected_size is not None and expected_size > 0 and received != expected_size:
            raise IOError(f"Size mismatch for {key}: got {received} bytes, expected {expected_size}")
        os.replace(part_path, dest_path)
        return received
    except BaseException:
        part_path.unlink(missing_ok=True)
        raise
    finally:
        conn.close()


def delete_object(key: str, *, cfg: Optional[Dict[str, Any]] = None, timeout: int = 30) -> bool:
    conf = cfg or load_b2_config()
    if not conf:
        raise RuntimeError("No Backblaze B2 / S3 config found.")
    host, target, headers = _sign_request(conf, "DELETE", key)
    conn = http.client.HTTPSConnection(host, 443, timeout=timeout, context=_ssl_context())
    try:
        conn.request("DELETE", target, headers=headers)
        resp = conn.getresponse()
        resp.read()
        if resp.status in (200, 204, 404):
            return True
        raise RuntimeError(f"DELETE {key} HTTP {resp.status}")
    finally:
        conn.close()


def delete_prefix(prefix: str, *, cfg: Optional[Dict[str, Any]] = None) -> int:
    conf = cfg or load_b2_config()
    if not conf:
        return 0
    deleted = 0
    for obj in list_objects(prefix, cfg=conf):
        if delete_object(obj["key"], cfg=conf):
            deleted += 1
    return deleted


def upload_directory(
    local_dir: Path,
    prefix: str,
    *,
    meta: Optional[Dict[str, Any]] = None,
    allowed_exts: Optional[Set[str]] = None,
    include_names: Optional[Set[str]] = None,
    cfg: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """
    Upload all matching files from `local_dir` to `prefix` using ASCII-safe keys,
    while recording exact relative paths (including Unicode/Hindi filenames & subfolders)
    inside `<prefix>/_manifest.json`.
    """
    conf = cfg or load_b2_config()
    if not conf:
        raise RuntimeError("No Backblaze B2 / S3 config found.")
    norm_prefix = prefix.strip("/") + "/"
    exts = {e.lower() for e in allowed_exts} if allowed_exts else None
    inc_names = include_names or set()

    files_to_upload: List[Path] = []
    if local_dir.is_dir():
        for p in sorted(local_dir.rglob("*")):
            if not p.is_file():
                continue
            if p.name.startswith(".") and p.name != "_cloud_meta.json":
                continue
            if p.name in inc_names or exts is None or p.suffix.lower() in exts:
                files_to_upload.append(p)

    manifest_files: List[Dict[str, Any]] = []
    total_bytes = 0
    for idx, fpath in enumerate(files_to_upload, start=1):
        rel = fpath.relative_to(local_dir).as_posix()
        safe_ext = fpath.suffix.lower() if re.match(r"^\.[a-z0-9]{1,8}$", fpath.suffix.lower()) else ".bin"
        if fpath.name == "_cloud_meta.json":
            obj_key = f"{norm_prefix}_cloud_meta.json"
        else:
            obj_key = f"{norm_prefix}f_{idx:04d}{safe_ext}"
        sz = put_file(fpath, obj_key, cfg=conf)
        total_bytes += sz
        manifest_files.append({
            "rel_path": rel,
            "key": obj_key,
            "size": sz,
        })
        print(f"[B2] Uploaded {rel} -> {obj_key} ({sz / (1024*1024):.2f} MB)", flush=True)

    manifest: Dict[str, Any] = {
        "prefix": norm_prefix,
        "created_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "file_count": len(manifest_files),
        "total_bytes": total_bytes,
        "files": manifest_files,
        "meta": dict(meta or {}),
    }
    put_bytes(
        json.dumps(manifest, indent=2, ensure_ascii=False).encode("utf-8"),
        f"{norm_prefix}{MANIFEST_NAME}",
        content_type="application/json",
        cfg=conf,
    )
    print(f"[B2] Manifest written -> {norm_prefix}{MANIFEST_NAME} ({len(manifest_files)} file(s), {total_bytes/(1024*1024):.2f} MB)", flush=True)
    return manifest


def read_manifest(prefix: str, *, cfg: Optional[Dict[str, Any]] = None) -> Optional[Dict[str, Any]]:
    conf = cfg or load_b2_config()
    if not conf:
        return None
    norm_prefix = prefix.strip("/") + "/"
    try:
        raw = get_bytes(f"{norm_prefix}{MANIFEST_NAME}", cfg=conf)
    except Exception as exc:
        msg = str(exc)
        if "HTTP 404" in msg or "NoSuchKey" in msg or "NotFound" in msg:
            return None
        if is_cap_exceeded_error(exc):
            raise B2CapExceededError(msg) from exc
        # Surface permission/other errors instead of pretending 0 files exist.
        raise
    try:
        data = json.loads(raw.decode("utf-8"))
        return data if isinstance(data, dict) else None
    except Exception:
        return None


class B2CapExceededError(RuntimeError):
    """Raised when Backblaze B2 blocks downloads due to daily bandwidth / Class B cap (HTTP 403)."""


def is_cap_exceeded_error(exc: BaseException | str) -> bool:
    msg = str(exc)
    low = msg.lower()
    return ("cap exceeded" in low) or ("accessdenied" in low and "403" in msg) or ("download bandwidth" in low)


def _safe_dest_path(dest_dir: Path, rel_path: str) -> Path:
    root = dest_dir.resolve()
    parts = [p for p in Path(rel_path).parts if p not in ("", ".", "..", "/", "\\")]
    if not parts:
        raise ValueError(f"Invalid manifest rel_path: {rel_path!r}")
    out = (root / Path(*parts)).resolve()
    if out != root and root not in out.parents:
        raise ValueError(f"Unsafe manifest path escapes destination: {rel_path!r}")
    return out


def download_prefix(
    prefix: str,
    dest_dir: Path,
    *,
    skip_names: Optional[Set[str]] = None,
    delete_after: bool = True,
    delete_per_file: bool = False,
    skip_existing: bool = True,
    progress_cb: Optional[Callable[[int, int, str], None]] = None,
    cfg: Optional[Dict[str, Any]] = None,
) -> Tuple[int, Dict[str, Any]]:
    """
    Download every file listed in `<prefix>/_manifest.json` straight into `dest_dir`,
    preserving exact Unicode filenames & relative subfolders (e.g. `thumbnails/`).
    - When `skip_existing=True`, skips files that already exist locally with the exact byte size.
    - When `delete_per_file=True`, deletes each verified file from B2 immediately (so even jobs
      larger than the 1 GB/day free cap finish cleanly across multiple days with zero wasted bytes).
    - Deletes the B2 prefix / manifest ONLY after all files pass byte-size verification.

    Returns `(extracted_count, extra_cloud_meta)`.
    """
    conf = cfg or load_b2_config()
    if not conf:
        return 0, {}
    norm_prefix = prefix.strip("/") + "/"
    manifest = read_manifest(norm_prefix, cfg=conf)
    if not manifest:
        return 0, {}

    files = manifest.get("files") or []
    skip = skip_names if skip_names is not None else {"_cloud_meta.json", MANIFEST_NAME}
    dest_dir.mkdir(parents=True, exist_ok=True)
    total_bytes = sum(int(f.get("size", 0) or 0) for f in files if Path(str(f.get("rel_path", ""))).name not in skip)
    done_before = 0
    extracted = 0
    cloud_meta: Dict[str, Any] = {}

    for entry in files:
        rel_path = str(entry.get("rel_path") or "")
        obj_key = str(entry.get("key") or "")
        expected_sz = int(entry.get("size", 0) or 0)
        if not rel_path or not obj_key:
            continue

        if Path(rel_path).name == "_cloud_meta.json":
            try:
                raw = get_bytes(obj_key, cfg=conf)
                cloud_meta.update(json.loads(raw.decode("utf-8")))
            except Exception as exc:
                if is_cap_exceeded_error(exc):
                    raise B2CapExceededError(str(exc)) from exc
            if Path(rel_path).name in skip:
                continue

        if Path(rel_path).name in skip:
            continue

        out_path = _safe_dest_path(dest_dir, rel_path)
        if skip_existing and expected_sz > 0 and out_path.exists():
            try:
                if out_path.stat().st_size == expected_sz:
                    done_before += expected_sz
                    extracted += 1
                    if delete_per_file:
                        try:
                            delete_object(obj_key, cfg=conf)
                        except Exception as del_exc:
                            print(f"[B2] Per-file delete warning ({obj_key}): {del_exc}", flush=True)
                    continue
            except OSError:
                pass

        def _on_prog(rec: int, _tot: int, _base: int = done_before, _name: str = Path(rel_path).name) -> None:
            if progress_cb:
                progress_cb(_base + rec, total_bytes, _name)

        try:
            dl_sz = download_file(
                obj_key,
                out_path,
                expected_size=expected_sz if expected_sz > 0 else None,
                cfg=conf,
                progress_cb=_on_prog,
            )
        except Exception as exc:
            if is_cap_exceeded_error(exc):
                raise B2CapExceededError(str(exc)) from exc
            raise
        done_before += dl_sz
        extracted += 1
        if delete_per_file:
            try:
                delete_object(obj_key, cfg=conf)
            except Exception as del_exc:
                print(f"[B2] Per-file delete warning ({obj_key}): {del_exc}", flush=True)

    if delete_after and extracted > 0:
        try:
            del_cnt = delete_prefix(norm_prefix, cfg=conf)
            print(f"[B2] Cleared {del_cnt} object(s) from {norm_prefix}", flush=True)
        except Exception as exc:
            print(f"[B2] Cleanup warning for {norm_prefix}: {exc}", flush=True)
    elif delete_after and not files:
        # Empty manifest; clear it cleanly
        try:
            delete_prefix(norm_prefix, cfg=conf)
        except Exception:
            pass

    return extracted, cloud_meta


def list_manifests(root_prefix: str = "clips/", *, cfg: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
    """Find every `_manifest.json` under `root_prefix` (e.g., `clips/`)."""
    conf = cfg or load_b2_config()
    if not conf:
        return []
    out: List[Dict[str, Any]] = []
    for obj in list_objects(root_prefix, cfg=conf):
        key = str(obj.get("key") or "")
        if key.endswith(f"/{MANIFEST_NAME}"):
            prefix = key[: -len(MANIFEST_NAME)]
            try:
                m = read_manifest(prefix, cfg=conf)
            except Exception as exc:
                msg = str(exc)
                if "HTTP 403" in msg or "AccessDenied" in msg or "cap exceeded" in msg.lower():
                    raise RuntimeError(f"Backblaze B2 download blocked (likely daily cap exceeded): {msg}") from exc
                print(f"[B2] Skipping unreadable manifest {prefix}: {msg}", flush=True)
                continue
            if m:
                out.append(m)
    return out


def _cli() -> int:
    parser = argparse.ArgumentParser(description="Backblaze B2 / S3 Transfer Helper")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_up = sub.add_parser("upload-dir", help="Upload a directory to a B2 prefix with _manifest.json")
    p_up.add_argument("--dir", required=True)
    p_up.add_argument("--prefix", required=True)
    p_up.add_argument("--exts", default="", help="Comma-separated extensions (e.g. .mp4,.png)")
    p_up.add_argument("--include-names", default="", help="Extra filenames to always include")
    p_up.add_argument("--meta-json", default="", help="Optional JSON string stored in manifest.meta")

    p_dl = sub.add_parser("download-prefix", help="Download a B2 prefix into a local folder")
    p_dl.add_argument("--prefix", required=True)
    p_dl.add_argument("--dest", required=True)
    p_dl.add_argument("--keep", action="store_true", help="Do not delete from B2 after download")

    sub.add_parser("status", help="Show B2 bucket usage summary")
    sub.add_parser("test", help="Run upload-dir / download-prefix / delete smoke test")

    args = parser.parse_args()
    cfg = load_b2_config()
    if not cfg:
        print("[B2] Not configured (missing B2_* env vars and .storage_config.json).", file=sys.stderr)
        return 2

    if args.cmd == "upload-dir":
        exts = {e.strip() if e.strip().startswith(".") else f".{e.strip()}" for e in args.exts.split(",") if e.strip()} or None
        inc = {n.strip() for n in args.include_names.split(",") if n.strip()}
        meta = json.loads(args.meta_json) if args.meta_json.strip() else {}
        upload_directory(Path(args.dir), args.prefix, meta=meta, allowed_exts=exts, include_names=inc, cfg=cfg)
        return 0

    if args.cmd == "download-prefix":
        cnt, cmeta = download_prefix(args.prefix, Path(args.dest), delete_after=not args.keep, cfg=cfg)
        print(json.dumps({"extracted": cnt, "cloud_meta": cmeta}))
        return 0

    if args.cmd == "status":
        objs = list_objects("", cfg=cfg)
        total_mb = sum(int(o.get("size", 0)) for o in objs) / (1024 ** 2)
        print(f"[{cfg.get('id')}] bucket={cfg['bucket']} used={total_mb:.2f} MB objects={len(objs)}")
        return 0

    if args.cmd == "test":
        import shutil
        import tempfile

        tmp_root = Path(tempfile.mkdtemp(prefix="b2_dir_test_"))
        try:
            src = tmp_root / "src"
            dst = tmp_root / "dst"
            (src / "thumbnails").mkdir(parents=True)
            hindi_name = "टेस्ट क्लिप 🔥.mp4"
            (src / hindi_name).write_bytes(b"fake-mp4-bytes-" * 100)
            (src / "thumbnails" / "टेस्ट.png").write_bytes(b"fake-png-bytes")
            prefix = f"staging/smoke_dir_{uuid.uuid4().hex[:8]}/"
            upload_directory(src, prefix, meta={"channel_id": "test", "target_folder": "fin_clips"}, cfg=cfg)
            cnt, _ = download_prefix(prefix, dst, delete_after=True, cfg=cfg)
            assert cnt == 2, f"Expected 2, got {cnt}"
            assert (dst / hindi_name).read_bytes() == (src / hindi_name).read_bytes()
            assert (dst / "thumbnails" / "टेस्ट.png").read_bytes() == (src / "thumbnails" / "टेस्ट.png").read_bytes()
            rem = list_objects(prefix, cfg=cfg)
            assert not rem, f"Leftover objects after delete: {rem}"
            print("B2 DIR SMOKE TEST OK (Unicode filename + subfolder + byte match + auto-delete)")
            return 0
        finally:
            shutil.rmtree(tmp_root, ignore_errors=True)

    return 1


if __name__ == "__main__":
    raise SystemExit(_cli())
