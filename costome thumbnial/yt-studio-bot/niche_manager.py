#!/usr/bin/env python3
"""
50-Niche Matrix & Multi-Platform Progress/Error Ledger Manager.

Each niche maps ONE clips folder to ALL enabled platform accounts:
- youtube, meta (ig + fb), telegram, bluesky, threads, dailymotion,
  linkedin, pinterest, tiktok (US Vercel relay), x, moj, sharechat,
  josh, rumble, whatsapp.

Stores:
- Config: niche_matrix.json
- Upload ledger (dedupe + error history): logs/multi_platform_ledger.json
- Live progress snapshot: logs/multi_platform_progress.json
"""

from __future__ import annotations

import fcntl
import json
import re
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, Iterator

from platform_uploaders import ALL_PLATFORM_IDS, PLATFORMS, PLATFORM_MAP
from platform_uploaders.base import VIDEO_EXTENSIONS

BASE_DIR = Path(__file__).resolve().parent
NICHE_MATRIX_PATH = BASE_DIR / "niche_matrix.json"
CHANNELS_JSON_PATH = BASE_DIR / "channels.json"
META_ACCOUNTS_JSON_PATH = BASE_DIR / "meta_accounts.json"
PROFILES_ROOT = BASE_DIR / "profiles" / "multi"
LOG_DIR = BASE_DIR / "logs"
LEDGER_PATH = LOG_DIR / "multi_platform_ledger.json"
PROGRESS_PATH = LOG_DIR / "multi_platform_progress.json"
LOCK_PATH = LOG_DIR / ".multi_platform.lock"


def _now_iso() -> str:
    return datetime.now().isoformat(timespec="seconds")


def _slugify(value: str) -> str:
    s = re.sub(r"[^a-zA-Z0-9]+", "_", (value or "").strip().lower()).strip("_")
    return s or "niche"


@contextmanager
def _file_lock() -> Iterator[None]:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    with LOCK_PATH.open("a+", encoding="utf-8") as fh:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)


def _read_json(path: Path, default: Any) -> Any:
    if not path.exists():
        return default
    try:
        with path.open("r", encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
        return default


def _write_json_atomic(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    with tmp.open("w", encoding="utf-8") as fh:
        json.dump(data, fh, indent=2, ensure_ascii=False)
    tmp.replace(path)


def default_platform_entry(niche_id: str, platform_id: str) -> dict[str, Any]:
    meta = PLATFORM_MAP[platform_id]
    entry: dict[str, Any] = {
        "enabled": platform_id in ("youtube", "meta"),
        "mode": meta["mode"],
    }
    if meta["mode"] == "browser" or meta.get("fallback_mode") == "browser":
        entry["profile_dir"] = str((PROFILES_ROOT / niche_id / platform_id).resolve())
    for field_name in meta.get("config_fields", []):
        if field_name == "profile_dir":
            continue
        if field_name == "post_to":
            entry[field_name] = "both"
        elif field_name == "private":
            entry[field_name] = False
        elif field_name == "privacy_level":
            entry[field_name] = "PUBLIC_TO_EVERYONE"
        else:
            entry[field_name] = ""
    return entry


def build_niche_dict(
    niche_id: str,
    name: str,
    video_folder: str = "",
    default_description: str = "",
    sort_order: str = "oldest_first",
    max_clips_per_run: int = 10,
    delay_between_platforms_sec: float = 4.0,
    delay_between_clips_sec: float = 8.0,
    youtube_channel_id: str = "",
    meta_account_id: str = "",
) -> dict[str, Any]:
    platforms = {pid: default_platform_entry(niche_id, pid) for pid in ALL_PLATFORM_IDS}
    if youtube_channel_id:
        platforms["youtube"]["channel_id"] = youtube_channel_id
        platforms["youtube"]["enabled"] = True
    if meta_account_id:
        platforms["meta"]["meta_account_id"] = meta_account_id
        platforms["meta"]["post_to"] = "both"
        platforms["meta"]["enabled"] = True
    return {
        "id": niche_id,
        "name": name,
        "enabled": True,
        "video_folder": video_folder,
        "default_description": default_description,
        "sort_order": sort_order,
        "max_clips_per_run": int(max_clips_per_run),
        "delay_between_platforms_sec": float(delay_between_platforms_sec),
        "delay_between_clips_sec": float(delay_between_clips_sec),
        "platforms": platforms,
    }


def seed_matrix_from_existing() -> dict[str, Any]:
    """Seed niche_matrix.json from existing channels.json + meta_accounts.json."""
    channels = _read_json(CHANNELS_JSON_PATH, {}).get("channels", {})
    meta_accounts = _read_json(META_ACCOUNTS_JSON_PATH, {}).get("accounts", {})

    # Index meta accounts by normalized video folder
    meta_by_folder: dict[str, str] = {}
    for aid, acfg in meta_accounts.items():
        vf = str(acfg.get("video_folder", "")).strip()
        if vf:
            meta_by_folder[str(Path(vf).expanduser().resolve())] = aid

    niches: dict[str, dict[str, Any]] = {}
    for cid, ccfg in channels.items():
        vf = str(ccfg.get("video_folder", "")).strip()
        norm_vf = str(Path(vf).expanduser().resolve()) if vf else ""
        nid = _slugify(str(ccfg.get("name", cid)))
        if nid in niches:
            nid = _slugify(cid)
        niches[nid] = build_niche_dict(
            niche_id=nid,
            name=str(ccfg.get("name", cid)),
            video_folder=vf,
            default_description=str(ccfg.get("default_description", "")),
            sort_order=str(ccfg.get("sort_order", "oldest_first")),
            max_clips_per_run=5,
            youtube_channel_id=cid,
            meta_account_id=meta_by_folder.get(norm_vf, ""),
        )

    return {
        "version": 1,
        "headless": True,
        "browser_channel": "chrome",
        "max_retries_per_upload": 2,
        "retry_backoff_seconds": 6,
        "niches": niches,
    }


def load_matrix() -> dict[str, Any]:
    with _file_lock():
        if not NICHE_MATRIX_PATH.exists():
            data = seed_matrix_from_existing()
            _write_json_atomic(NICHE_MATRIX_PATH, data)
            return data
        data = _read_json(NICHE_MATRIX_PATH, {})
        if not isinstance(data, dict) or "niches" not in data:
            data = seed_matrix_from_existing()
            _write_json_atomic(NICHE_MATRIX_PATH, data)
        # Ensure newly added platforms exist on every niche
        for nid, ncfg in data.get("niches", {}).items():
            plats = ncfg.setdefault("platforms", {})
            for pid in ALL_PLATFORM_IDS:
                if pid not in plats:
                    plats[pid] = default_platform_entry(nid, pid)
        return data


def save_matrix(data: dict[str, Any]) -> dict[str, Any]:
    with _file_lock():
        _write_json_atomic(NICHE_MATRIX_PATH, data)
        return data


def upsert_niche(payload: dict[str, Any]) -> dict[str, Any]:
    """Create or update a single niche inside niche_matrix.json."""
    data = load_matrix()
    niches = data.setdefault("niches", {})
    raw_id = str(payload.get("id") or payload.get("name") or "").strip()
    nid = _slugify(raw_id)
    if nid in niches:
        existing = niches[nid]
        for key in (
            "name",
            "enabled",
            "video_folder",
            "default_description",
            "sort_order",
            "max_clips_per_run",
            "delay_between_platforms_sec",
            "delay_between_clips_sec",
        ):
            if key in payload:
                existing[key] = payload[key]
        if isinstance(payload.get("platforms"), dict):
            existing_plats = existing.setdefault("platforms", {})
            for pid, pcfg in payload["platforms"].items():
                if pid in PLATFORM_MAP and isinstance(pcfg, dict):
                    merged = existing_plats.get(pid) or default_platform_entry(nid, pid)
                    merged.update(pcfg)
                    existing_plats[pid] = merged
        niches[nid] = existing
    else:
        niche = build_niche_dict(
            niche_id=nid,
            name=str(payload.get("name") or nid),
            video_folder=str(payload.get("video_folder") or ""),
            default_description=str(payload.get("default_description") or ""),
            sort_order=str(payload.get("sort_order") or "oldest_first"),
            max_clips_per_run=int(payload.get("max_clips_per_run") or 10),
            delay_between_platforms_sec=float(payload.get("delay_between_platforms_sec") or 4.0),
            delay_between_clips_sec=float(payload.get("delay_between_clips_sec") or 8.0),
        )
        if "enabled" in payload:
            niche["enabled"] = bool(payload["enabled"])
        if isinstance(payload.get("platforms"), dict):
            for pid, pcfg in payload["platforms"].items():
                if pid in PLATFORM_MAP and isinstance(pcfg, dict):
                    niche["platforms"][pid].update(pcfg)
        niches[nid] = niche
    save_matrix(data)
    return niches[nid]


def delete_niche(niche_id: str) -> bool:
    data = load_matrix()
    niches = data.get("niches", {})
    if niche_id not in niches:
        return False
    del niches[niche_id]
    save_matrix(data)
    return True


def bulk_create_niches(
    count: int = 50,
    prefix: str = "Niche",
    base_folder: str = "",
    enable_platforms: list[str] | None = None,
) -> list[str]:
    """Quickly scaffold up to 50 niche slots (skips existing IDs)."""
    count = max(1, min(int(count), 100))
    data = load_matrix()
    niches = data.setdefault("niches", {})
    created: list[str] = []
    enabled_set = set(enable_platforms) if enable_platforms else None
    for i in range(1, count + 1):
        nid = f"{_slugify(prefix)}_{i:02d}"
        if nid in niches:
            continue
        folder = str(Path(base_folder) / nid) if base_folder else ""
        niche = build_niche_dict(
            niche_id=nid,
            name=f"{prefix} {i:02d}",
            video_folder=folder,
        )
        if enabled_set is not None:
            for pid in ALL_PLATFORM_IDS:
                niche["platforms"][pid]["enabled"] = pid in enabled_set
        niches[nid] = niche
        created.append(nid)
    save_matrix(data)
    return created


# ---------------------------------------------------------------------------
# Upload Ledger (deduplication + error history per niche / clip / platform)
# ---------------------------------------------------------------------------

def _clip_key(video_path: Path | str) -> str:
    p = Path(video_path)
    return p.name


def load_ledger() -> dict[str, Any]:
    with _file_lock():
        data = _read_json(LEDGER_PATH, {})
        return data if isinstance(data, dict) else {}


def get_clip_platform_status(
    ledger: dict[str, Any], niche_id: str, clip_name: str, platform_id: str
) -> dict[str, Any] | None:
    return (
        ledger.get(niche_id, {})
        .get(clip_name, {})
        .get(platform_id)
    )


def record_upload_attempt(
    niche_id: str,
    clip_name: str,
    platform_id: str,
    ok: bool,
    method: str,
    message: str = "",
    error: str = "",
    post_url: str = "",
    remote_id: str = "",
    duration_seconds: float = 0.0,
) -> dict[str, Any]:
    with _file_lock():
        ledger = _read_json(LEDGER_PATH, {})
        if not isinstance(ledger, dict):
            ledger = {}
        niche_bucket = ledger.setdefault(niche_id, {})
        clip_bucket = niche_bucket.setdefault(clip_name, {})
        prev = clip_bucket.get(platform_id, {})
        attempts = int(prev.get("attempts", 0)) + 1
        entry = {
            "status": "uploaded" if ok else "failed",
            "method": method,
            "attempts": attempts,
            "message": message,
            "error": "" if ok else error,
            "post_url": post_url,
            "remote_id": remote_id,
            "duration_seconds": round(float(duration_seconds), 2),
            "updated_at": _now_iso(),
        }
        clip_bucket[platform_id] = entry
        _write_json_atomic(LEDGER_PATH, ledger)
        return entry


def write_progress(snapshot: dict[str, Any]) -> None:
    snapshot["updated_at"] = _now_iso()
    with _file_lock():
        _write_json_atomic(PROGRESS_PATH, snapshot)


def load_progress() -> dict[str, Any]:
    with _file_lock():
        data = _read_json(PROGRESS_PATH, {})
        return data if isinstance(data, dict) else {}


def _count_clips_safe(folder_str: str) -> tuple[bool, int]:
    s = (folder_str or "").strip()
    if not s:
        return False, 0
    try:
        p = Path(s).expanduser()
        if not p.exists() or not p.is_dir():
            return False, 0
        count = sum(
            1
            for f in p.iterdir()
            if f.is_file() and not f.name.startswith(".") and f.suffix.lower() in VIDEO_EXTENSIONS
        )
        return True, count
    except Exception:
        return False, 0


def toggle_platform(niche_id: str, platform_id: str, enabled: bool) -> dict[str, Any] | None:
    if platform_id not in PLATFORM_MAP:
        return None
    data = load_matrix()
    niche = data.get("niches", {}).get(niche_id)
    if not niche:
        return None
    plats = niche.setdefault("platforms", {})
    pentry = plats.get(platform_id) or default_platform_entry(niche_id, platform_id)
    pentry["enabled"] = bool(enabled)
    plats[platform_id] = pentry
    save_matrix(data)
    return pentry


def update_global_settings(settings: dict[str, Any]) -> dict[str, Any]:
    data = load_matrix()
    if "headless" in settings:
        data["headless"] = bool(settings["headless"])
    if "browser_channel" in settings:
        data["browser_channel"] = str(settings["browser_channel"] or "chrome").strip()
    if "max_retries_per_upload" in settings:
        data["max_retries_per_upload"] = max(0, min(int(settings["max_retries_per_upload"]), 10))
    if "retry_backoff_seconds" in settings:
        data["retry_backoff_seconds"] = max(1, min(int(settings["retry_backoff_seconds"]), 120))
    save_matrix(data)
    return {
        "headless": data.get("headless", True),
        "browser_channel": data.get("browser_channel", "chrome"),
        "max_retries_per_upload": data.get("max_retries_per_upload", 2),
        "retry_backoff_seconds": data.get("retry_backoff_seconds", 6),
    }


def bulk_apply_platform_fields(
    platform_id: str,
    fields: dict[str, Any],
    *,
    only_empty: bool = False,
    enable: bool | None = None,
    niche_ids: list[str] | None = None,
) -> int:
    if platform_id not in PLATFORM_MAP:
        return 0
    data = load_matrix()
    target_set = set(niche_ids) if niche_ids else None
    updated = 0
    for nid, ncfg in data.get("niches", {}).items():
        if target_set is not None and nid not in target_set:
            continue
        plats = ncfg.setdefault("platforms", {})
        pentry = plats.get(platform_id) or default_platform_entry(nid, platform_id)
        for k, v in fields.items():
            if k == "profile_dir":
                continue
            if only_empty and str(pentry.get(k, "")).strip():
                continue
            pentry[k] = v
        if enable is not None:
            pentry["enabled"] = bool(enable)
        plats[platform_id] = pentry
        updated += 1
    save_matrix(data)
    return updated


def list_all_errors(limit: int = 300) -> list[dict[str, Any]]:
    ledger = load_ledger()
    matrix = load_matrix()
    niches = matrix.get("niches", {})
    rows: list[dict[str, Any]] = []
    for nid, n_ledger in ledger.items():
        if not isinstance(n_ledger, dict):
            continue
        n_name = str(niches.get(nid, {}).get("name", nid))
        for clip_name, plats in n_ledger.items():
            if not isinstance(plats, dict):
                continue
            for pid, info in plats.items():
                if not isinstance(info, dict) or info.get("status") != "failed":
                    continue
                rows.append(
                    {
                        "niche_id": nid,
                        "niche_name": n_name,
                        "clip": clip_name,
                        "platform": pid,
                        "attempts": int(info.get("attempts", 1)),
                        "error": str(info.get("error", "")),
                        "updated_at": str(info.get("updated_at", "")),
                    }
                )
    rows.sort(key=lambda x: x["updated_at"], reverse=True)
    return rows[:limit]


def clear_ledger_error(niche_id: str, clip_name: str, platform_id: str) -> bool:
    with _file_lock():
        ledger = _read_json(LEDGER_PATH, {})
        if not isinstance(ledger, dict):
            return False
        clip_bucket = ledger.get(niche_id, {}).get(clip_name, {})
        if isinstance(clip_bucket, dict) and platform_id in clip_bucket:
            del clip_bucket[platform_id]
            if not clip_bucket:
                ledger.get(niche_id, {}).pop(clip_name, None)
            _write_json_atomic(LEDGER_PATH, ledger)
            return True
        return False


def build_summary() -> dict[str, Any]:
    """Return compact overview for AutoHub UI & CLI."""
    matrix = load_matrix()
    ledger = load_ledger()
    progress = load_progress()

    niche_summaries: list[dict[str, Any]] = []
    total_uploaded = 0
    total_failed = 0
    total_clips_waiting = 0
    missing_folders = 0

    for nid, ncfg in matrix.get("niches", {}).items():
        n_ledger = ledger.get(nid, {})
        uploaded = 0
        failed = 0
        platform_stats: dict[str, dict[str, int]] = {}
        recent_errors: list[dict[str, str]] = []
        for clip_name, plats in n_ledger.items():
            if not isinstance(plats, dict):
                continue
            for pid, info in plats.items():
                if not isinstance(info, dict):
                    continue
                ps = platform_stats.setdefault(pid, {"uploaded": 0, "failed": 0})
                if info.get("status") == "uploaded":
                    uploaded += 1
                    ps["uploaded"] += 1
                elif info.get("status") == "failed":
                    failed += 1
                    ps["failed"] += 1
                    recent_errors.append(
                        {
                            "clip": clip_name,
                            "platform": pid,
                            "error": str(info.get("error", ""))[:220],
                            "updated_at": str(info.get("updated_at", "")),
                        }
                    )
        recent_errors.sort(key=lambda x: x["updated_at"], reverse=True)
        total_uploaded += uploaded
        total_failed += failed
        folder_str = str(ncfg.get("video_folder", "") or "")
        folder_exists, clip_count = _count_clips_safe(folder_str)
        if not folder_exists:
            missing_folders += 1
        total_clips_waiting += clip_count
        enabled_platforms = [
            pid for pid, pcfg in ncfg.get("platforms", {}).items() if pcfg.get("enabled")
        ]
        niche_summaries.append(
            {
                "id": nid,
                "name": ncfg.get("name", nid),
                "enabled": bool(ncfg.get("enabled", True)),
                "video_folder": folder_str,
                "folder_exists": folder_exists,
                "clip_count": clip_count,
                "enabled_platforms": enabled_platforms,
                "enabled_count": len(enabled_platforms),
                "uploaded_count": uploaded,
                "failed_count": failed,
                "platform_stats": platform_stats,
                "recent_errors": recent_errors[:8],
            }
        )

    return {
        "platforms": PLATFORMS,
        "niche_count": len(niche_summaries),
        "total_uploaded": total_uploaded,
        "total_failed": total_failed,
        "total_clips_waiting": total_clips_waiting,
        "missing_folders": missing_folders,
        "settings": {
            "headless": bool(matrix.get("headless", True)),
            "browser_channel": str(matrix.get("browser_channel", "chrome") or "chrome"),
            "max_retries_per_upload": int(matrix.get("max_retries_per_upload", 2)),
            "retry_backoff_seconds": int(matrix.get("retry_backoff_seconds", 6)),
        },
        "niches": niche_summaries,
        "progress": progress,
    }
