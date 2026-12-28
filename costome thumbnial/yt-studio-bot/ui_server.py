#!/usr/bin/env python3
"""
Local Web UI Server for Social Automation Hub (YouTube Studio + Meta Business Suite).

Run: python3 ui_server.py
Opens http://127.0.0.1:8765 in your browser.
"""

from __future__ import annotations

import concurrent.futures
import gzip
import hashlib
import json
import os
import re
import shlex
import signal
import subprocess
import sys
import threading
import time
import webbrowser
from collections import deque
from datetime import datetime, timedelta
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from gemini_timestamps import (
    _default_output_folder,
    _update_idea_item_timestamps,
    build_gemini_payload,
    clear_channel_queue,
    clear_gemini_profile_cooldown,
    delete_channel_queue,
    delete_channel_queue_item,
    extract_clean_timestamp_lines,
    get_default_ai_provider,
    is_profile_on_cooldown,
    load_channel_queues,
    load_gemini_config,
    normalize_ai_provider,
    provider_default_url,
    provider_display_name,
    push_channel_queue_to_mycliper,
    save_gemini_config,
    set_default_ai_provider,
    sync_queues_with_idea_profiles,
    update_channel_queue_settings,
    upsert_channel_queue_item,
)
from idea_scraper import (
    TIER_ORDER,
    clear_profile_items,
    extract_and_approve_url,
    extract_video_id,
    get_item_transcript,
    load_idea_config,
    load_profile_data,
    save_idea_config,
    search_youtube_videos,
    set_item_status,
)
from image_to_reel import convert_images_in_folder, get_pending_images
from live_preview import (
    allocate_free_port,
    check_and_clear_profile_lock,
    cleanup_profile_chrome_processes,
    clear_manual_preview_meta,
    clear_preview,
    focus_chrome_pid,
    get_clean_chrome_user_agent,
    get_preview_image_path,
    is_cdp_port_open,
    list_live_previews,
    notify_macos,
    set_preview_headless_meta,
    terminate_chrome_pid,
    write_live_cdp_login_meta,
    write_manual_preview_meta,
)
from meta_uploader import (
    DEFAULT_META_URL,
    compute_buffer_status,
    get_pending_videos as get_meta_pending_videos,
    install_schedules as install_meta_schedules,
    load_meta_config,
    plist_path_for as meta_plist_path_for,
    save_meta_config,
    uninstall_schedules as uninstall_meta_schedules,
)
from news_scraper import (
    clear_news_items,
    install_news_schedules,
    load_news_config,
    load_news_data,
    plist_path_for_news,
    save_news_config,
    send_free_email,
    set_news_item_status,
    setup_news_logging,
    uninstall_news_schedules,
)
from pipeline_runner import launch_mycliper_ui, resolve_channel_upload_targets
from schedule_sync import auto_adjust_schedule_from_last_upload
from shared_ledger import (
    get_folder_ledger,
    get_profiles_for_folder,
    normalize_folder,
)
from studio_uploader import (
    LOG_DIR,
    compute_publish_datetime,
    get_pending_videos,
    get_thumbnails_in_folder,
    install_schedules,
    load_config,
    plist_path_for,
    save_config,
    setup_logging,
    uninstall_schedules,
)

BASE_DIR = Path(__file__).resolve().parent
UI_DIR = BASE_DIR / "ui"
AUTO_UPLOAD_CONFIG_PATH = BASE_DIR / "auto_uploader.json"
MULTI_LAUNCH_PATH = BASE_DIR / "multi_launch_presets.json"
HOST = "127.0.0.1"
PORT = 8765

LOGGER = setup_logging()
ACTIVE_JOBS: dict[str, str] = {}
LAST_STATUS: dict[str, dict[str, str]] = {}
JOBS_LOCK = threading.Lock()
SCRAPER_QUEUE_CONCURRENCY = 1
SCRAPER_QUEUE: deque[dict[str, Any]] = deque()
SCRAPER_QUEUE_COND = threading.Condition(JOBS_LOCK)
SCRAPER_WORKERS_STARTED = 0
AUTO_UPLOAD_LOCK = threading.Lock()
AUTO_UPLOAD_SCAN_LOCK = threading.Lock()
AUTO_UPLOAD_COOLDOWNS: dict[str, dict[str, Any]] = {}
AUTO_UPLOAD_STATE: dict[str, Any] = {
    "last_scan_at": None,
    "last_triggered": [],
    "skipped": [],
    "scanning": False,
}

DEFAULT_AUTO_UPLOAD_CFG: dict[str, Any] = {
    "enabled": True,
    "min_files": 3,
    "poll_interval_seconds": 20,
    "settle_seconds": 8,
    "cooldown_seconds": 300,
    "youtube_enabled": True,
    "instagram_enabled": True,
}


def read_json_file(path: Path, default: Any) -> Any:
    if not path.exists():
        return default
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)


def load_multi_launch_presets(yt_cfg: dict[str, Any], meta_cfg: dict[str, Any]) -> list[dict[str, Any]]:
    """Load saved path-based multi-launch presets, seeding from configured channels/accounts on first use."""
    if MULTI_LAUNCH_PATH.exists():
        data = read_json_file(MULTI_LAUNCH_PATH, [])
        if isinstance(data, list):
            return data

    by_folder: dict[str, dict[str, Any]] = {}
    for cid, ch in (yt_cfg.get("channels") or {}).items():
        folder = str(ch.get("video_folder") or "").strip()
        if not folder:
            continue
        norm = normalize_folder(folder)
        entry = by_folder.setdefault(
            norm,
            {
                "name": ch.get("name") or Path(folder).name or cid,
                "path": folder,
                "launch_clipper": True,
                "youtube_channel_id": cid,
                "instagram_account_id": "",
            },
        )
        if not entry.get("youtube_channel_id"):
            entry["youtube_channel_id"] = cid

    for aid, acc in (meta_cfg.get("accounts") or {}).items():
        folder = str(acc.get("video_folder") or "").strip()
        if not folder:
            continue
        norm = normalize_folder(folder)
        entry = by_folder.setdefault(
            norm,
            {
                "name": acc.get("name") or Path(folder).name or aid,
                "path": folder,
                "launch_clipper": True,
                "youtube_channel_id": "",
                "instagram_account_id": aid,
            },
        )
        if not entry.get("instagram_account_id"):
            entry["instagram_account_id"] = aid

    return list(by_folder.values())


def save_multi_launch_presets(presets: list[dict[str, Any]]) -> None:
    cleaned: list[dict[str, Any]] = []
    for item in presets:
        if not isinstance(item, dict):
            continue
        path_val = str(item.get("path") or "").strip()
        if not path_val:
            continue
        cleaned.append(
            {
                "name": str(item.get("name") or Path(path_val).name or "Target").strip(),
                "path": path_val,
                "launch_clipper": bool(item.get("launch_clipper", True)),
                "youtube_channel_id": str(item.get("youtube_channel_id") or "").strip(),
                "instagram_account_id": str(item.get("instagram_account_id") or "").strip(),
            }
        )
    tmp = MULTI_LAUNCH_PATH.with_suffix(".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(cleaned, f, indent=2, ensure_ascii=False)
    os.replace(tmp, MULTI_LAUNCH_PATH)


def load_auto_upload_config() -> dict[str, Any]:
    cfg = dict(DEFAULT_AUTO_UPLOAD_CFG)
    if AUTO_UPLOAD_CONFIG_PATH.exists():
        try:
            raw = read_json_file(AUTO_UPLOAD_CONFIG_PATH, {})
            if isinstance(raw, dict):
                cfg.update(raw)
        except Exception:
            pass
    cfg["enabled"] = bool(cfg.get("enabled", True))
    cfg["min_files"] = max(1, int(cfg.get("min_files", 3)))
    cfg["poll_interval_seconds"] = max(5, min(300, int(cfg.get("poll_interval_seconds", 20))))
    cfg["settle_seconds"] = max(0, int(cfg.get("settle_seconds", 8)))
    cfg["cooldown_seconds"] = max(30, int(cfg.get("cooldown_seconds", 300)))
    cfg["youtube_enabled"] = bool(cfg.get("youtube_enabled", True))
    cfg["instagram_enabled"] = bool(cfg.get("instagram_enabled", True))
    return cfg


def save_auto_upload_config(cfg: dict[str, Any]) -> dict[str, Any]:
    merged = load_auto_upload_config()
    merged.update(cfg)
    merged["enabled"] = bool(merged.get("enabled", True))
    merged["min_files"] = max(1, int(merged.get("min_files", 3)))
    merged["poll_interval_seconds"] = max(5, min(300, int(merged.get("poll_interval_seconds", 20))))
    merged["settle_seconds"] = max(0, int(merged.get("settle_seconds", 8)))
    merged["cooldown_seconds"] = max(30, int(merged.get("cooldown_seconds", 300)))
    merged["youtube_enabled"] = bool(merged.get("youtube_enabled", True))
    merged["instagram_enabled"] = bool(merged.get("instagram_enabled", True))
    tmp_path = AUTO_UPLOAD_CONFIG_PATH.with_suffix(".tmp")
    with tmp_path.open("w", encoding="utf-8") as f:
        json.dump(merged, f, indent=2)
    tmp_path.replace(AUTO_UPLOAD_CONFIG_PATH)
    return merged


def get_auto_uploader_status() -> dict[str, Any]:
    cfg = load_auto_upload_config()
    with AUTO_UPLOAD_LOCK:
        state_copy = {
            "last_scan_at": AUTO_UPLOAD_STATE.get("last_scan_at"),
            "last_triggered": list(AUTO_UPLOAD_STATE.get("last_triggered", [])),
            "skipped": list(AUTO_UPLOAD_STATE.get("skipped", [])),
            "scanning": bool(AUTO_UPLOAD_STATE.get("scanning", False)),
        }
    return {**cfg, **state_copy}


def _pending_signature(files: list[Path]) -> tuple[tuple[str, int], ...]:
    sig: list[tuple[str, int]] = []
    for p in files:
        try:
            sig.append((p.name, p.stat().st_size))
        except OSError:
            sig.append((p.name, -1))
    return tuple(sig)


def _should_skip_cooldown(job_key: str, sig: tuple[tuple[str, int], ...], cooldown_sec: int, force: bool) -> str | None:
    if force:
        return None
    now = time.time()
    with JOBS_LOCK:
        last = LAST_STATUS.get(job_key)
    prev = AUTO_UPLOAD_COOLDOWNS.get(job_key)
    if not prev:
        return None
    elapsed = now - float(prev.get("launched_at", 0.0))
    if elapsed >= cooldown_sec:
        return None
    prev_names = {name for name, _ in prev.get("signature", ())}
    curr_names = {name for name, _ in sig}
    # If new files arrived since last launch and last run didn't error, allow immediate re-trigger.
    if last and last.get("status") == "error":
        if curr_names - prev_names:
            return None
        return f"Cooldown ({int(cooldown_sec - elapsed)}s left after error)"
    if sig == prev.get("signature"):
        return f"Cooldown ({int(cooldown_sec - elapsed)}s left; same files)"
    return None


def scan_and_trigger_auto_uploads(force: bool = False) -> dict[str, Any]:
    """Scan all YouTube & Meta video folders and launch uploaders when >= min_files settled clips exist."""
    if not AUTO_UPLOAD_SCAN_LOCK.acquire(blocking=False):
        return {"ok": True, "busy": True, "triggered": [], "skipped": [], "message": "Auto-upload scan already in progress."}
    try:
        cfg = load_auto_upload_config()
        if not cfg["enabled"] and not force:
            return {"ok": True, "triggered": [], "skipped": [], "message": "Auto-uploader is paused."}

        with AUTO_UPLOAD_LOCK:
            AUTO_UPLOAD_STATE["scanning"] = True

        min_files = cfg["min_files"]
        settle_sec = float(cfg["settle_seconds"])
        cooldown_sec = int(cfg["cooldown_seconds"])
        triggered: list[dict[str, Any]] = []
        skipped: list[dict[str, Any]] = []

        if cfg["youtube_enabled"]:
            yt_cfg = load_config()
            yt_exts = {e.lower() for e in yt_cfg.get("supported_extensions", [".mp4", ".mov"])}
            for cid, ccfg in yt_cfg.get("channels", {}).items():
                job_key = f"youtube:{cid}"
                name = str(ccfg.get("name", cid))
                profile_dir = Path(ccfg["profile_dir"]).expanduser()
                if not (profile_dir.exists() and any(profile_dir.iterdir())):
                    continue
                pending = get_pending_videos(ccfg, yt_exts, channel_id=cid, min_age_seconds=settle_sec)
                if len(pending) < min_files:
                    continue
                with JOBS_LOCK:
                    if job_key in ACTIVE_JOBS:
                        skipped.append({"job": job_key, "name": name, "count": len(pending), "reason": "Already uploading"})
                        continue
                sig = _pending_signature(pending)
                cd_reason = _should_skip_cooldown(job_key, sig, cooldown_sec, force=force)
                if cd_reason:
                    skipped.append({"job": job_key, "name": name, "count": len(pending), "reason": cd_reason})
                    continue
                ok, existing = run_background_subprocess(
                    job_key,
                    f"Auto-uploading ({len(pending)} files)...",
                    "studio_uploader.py",
                    ["--run-now", "--channel", cid],
                    done_message=f"Auto-upload finished ({name}).",
                )
                if ok:
                    AUTO_UPLOAD_COOLDOWNS[job_key] = {"signature": sig, "launched_at": time.time()}
                    triggered.append({"job": job_key, "name": name, "count": len(pending)})
                    LOGGER.info("[auto-uploader] Triggered %s (%s) — %d settled pending file(s) >= %d.", job_key, name, len(pending), min_files)
                else:
                    skipped.append({"job": job_key, "name": name, "count": len(pending), "reason": existing or "Busy"})

        if cfg["instagram_enabled"]:
            meta_cfg = load_meta_config()
            meta_exts = {e.lower() for e in meta_cfg.get("supported_extensions", [".mp4", ".mov"])}
            for aid, acfg in meta_cfg.get("accounts", {}).items():
                job_key = f"instagram:{aid}"
                name = str(acfg.get("name", aid))
                profile_dir = Path(acfg["profile_dir"]).expanduser()
                if not (profile_dir.exists() and any(profile_dir.iterdir())):
                    continue
                pending = get_meta_pending_videos(acfg, meta_exts, account_id=aid, min_age_seconds=settle_sec)
                if len(pending) < min_files:
                    continue
                with JOBS_LOCK:
                    if job_key in ACTIVE_JOBS:
                        skipped.append({"job": job_key, "name": name, "count": len(pending), "reason": "Already uploading"})
                        continue
                sig = _pending_signature(pending)
                cd_reason = _should_skip_cooldown(job_key, sig, cooldown_sec, force=force)
                if cd_reason:
                    skipped.append({"job": job_key, "name": name, "count": len(pending), "reason": cd_reason})
                    continue
                ok, existing = run_background_subprocess(
                    job_key,
                    f"Auto-uploading ({len(pending)} Reels)...",
                    "meta_uploader.py",
                    ["--run-now", "--account", aid],
                    done_message=f"Auto-upload Reels finished ({name}).",
                    log_filename="meta_uploader.log",
                )
                if ok:
                    AUTO_UPLOAD_COOLDOWNS[job_key] = {"signature": sig, "launched_at": time.time()}
                    triggered.append({"job": job_key, "name": name, "count": len(pending)})
                    LOGGER.info("[auto-uploader] Triggered %s (%s) — %d settled pending file(s) >= %d.", job_key, name, len(pending), min_files)
                else:
                    skipped.append({"job": job_key, "name": name, "count": len(pending), "reason": existing or "Busy"})

        now_iso = time.strftime("%Y-%m-%d %H:%M:%S")
        with AUTO_UPLOAD_LOCK:
            AUTO_UPLOAD_STATE["last_scan_at"] = now_iso
            if triggered:
                AUTO_UPLOAD_STATE["last_triggered"] = triggered
            AUTO_UPLOAD_STATE["skipped"] = skipped
            AUTO_UPLOAD_STATE["scanning"] = False

        if triggered:
            names = ", ".join(f"{t['name']} ({t['count']})" for t in triggered)
            msg = f"Auto-uploader launched: {names}"
        else:
            msg = f"Scanned folders (threshold: {min_files}+ settled files). Nothing new to launch."
        return {"ok": True, "triggered": triggered, "skipped": skipped, "message": msg}
    except Exception as exc:
        LOGGER.error("[auto-uploader] Scan failed: %s", exc)
        with AUTO_UPLOAD_LOCK:
            AUTO_UPLOAD_STATE["scanning"] = False
        return {"ok": False, "triggered": [], "skipped": [], "error": str(exc), "message": str(exc)}
    finally:
        AUTO_UPLOAD_SCAN_LOCK.release()


_JSON_FILE_CACHE: dict[str, tuple[int, int, Any]] = {}
_JSON_CACHE_LOCK = threading.Lock()
_IDEA_SLICE_CACHE: dict[str, tuple[int, int, list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]] = {}
_GH_CACHE_LOCK = threading.Lock()
_AUTO_ADJUST_LOCK = threading.Lock()
_LAST_AUTO_ADJUST_TS = 0.0
_LAST_LOG_PRUNE_TS = 0.0
_MAX_JSON_BODY_BYTES = 10 * 1024 * 1024


def _read_json_cached(path: Path, default: Any) -> Any:
    """Read & parse JSON with (st_mtime_ns, st_size) caching to eliminate idle re-parsing."""
    key = str(path)
    try:
        st = path.stat()
    except OSError:
        return default
    with _JSON_CACHE_LOCK:
        cached = _JSON_FILE_CACHE.get(key)
        if cached and cached[0] == st.st_mtime_ns and cached[1] == st.st_size:
            return cached[2]
    data = read_json_file(path, default)
    with _JSON_CACHE_LOCK:
        _JSON_FILE_CACHE[key] = (st.st_mtime_ns, st.st_size, data)
    return data


def _prune_stale_logs(max_png_age_days: float = 7.0, max_term_age_days: float = 1.0) -> None:
    """Safely prune old error/debug screenshots and stale terminal helper files."""
    if not LOG_DIR.exists():
        return
    now = time.time()
    png_cutoff = now - (max_png_age_days * 86400.0)
    term_cutoff = now - (max_term_age_days * 86400.0)
    try:
        for p in LOG_DIR.iterdir():
            if not p.is_file():
                continue
            name = p.name
            try:
                if name.endswith(".png") and (name.startswith("error_") or name.startswith("debug_")):
                    if p.stat().st_mtime < png_cutoff:
                        p.unlink(missing_ok=True)
                elif name.startswith("term_") and (name.endswith(".rc") or name.endswith(".sh")):
                    if p.stat().st_mtime < term_cutoff:
                        p.unlink(missing_ok=True)
            except OSError:
                continue
    except OSError:
        pass


def _maybe_auto_adjust_schedules() -> None:
    """Run schedule auto-adjustment outside GET /api/state to avoid write churn."""
    global _LAST_AUTO_ADJUST_TS
    if not _AUTO_ADJUST_LOCK.acquire(blocking=False):
        return
    try:
        now = time.monotonic()
        if (now - _LAST_AUTO_ADJUST_TS) < 60.0:
            return
        _LAST_AUTO_ADJUST_TS = now
        with JOBS_LOCK:
            yt_running = any(k.startswith("youtube:") for k in ACTIVE_JOBS)
            meta_running = any(k.startswith("instagram:") for k in ACTIVE_JOBS)
        if not yt_running:
            config = load_config()
            yt_changed = False
            for cid, cfg in config.get("channels", {}).items():
                if auto_adjust_schedule_from_last_upload(cfg, LOG_DIR / f"{cid}_uploaded.json", min_lead_minutes=15):
                    yt_changed = True
            if yt_changed:
                save_config(config)
        if not meta_running:
            meta_config = load_meta_config()
            meta_changed = False
            for aid, cfg in meta_config.get("accounts", {}).items():
                if auto_adjust_schedule_from_last_upload(cfg, LOG_DIR / f"meta_{aid}_uploaded.json", min_lead_minutes=25):
                    meta_changed = True
            if meta_changed:
                save_meta_config(meta_config)
    except Exception as exc:
        LOGGER.warning("[schedule-adjust] Error: %s", exc)
    finally:
        _AUTO_ADJUST_LOCK.release()


def _auto_upload_watcher_loop() -> None:
    global _LAST_LOG_PRUNE_TS
    time.sleep(1.5)
    while True:
        try:
            _maybe_auto_adjust_schedules()
            now = time.monotonic()
            if (now - _LAST_LOG_PRUNE_TS) > 86400.0:
                _LAST_LOG_PRUNE_TS = now
                _prune_stale_logs()
            cfg = load_auto_upload_config()
            if cfg["enabled"]:
                scan_and_trigger_auto_uploads(force=False)
            interval = max(5, min(300, int(cfg.get("poll_interval_seconds", 20))))
        except Exception as exc:
            LOGGER.error("[auto-uploader] Watcher loop error: %s", exc)
            interval = 20
        time.sleep(interval)


def _tail_file_lines(path: Path, limit: int = 90) -> list[str]:
    """Read only the last `limit` lines by seeking backwards from EOF."""
    if limit <= 0:
        return []
    try:
        file_size = path.stat().st_size
    except OSError:
        return []
    if file_size == 0:
        return []
    chunk_size = 65536
    buf = b""
    pos = file_size
    try:
        with path.open("rb") as f:
            while pos > 0 and buf.count(b"\n") <= limit:
                read_len = min(chunk_size, pos)
                pos -= read_len
                f.seek(pos)
                buf = f.read(read_len) + buf
                if len(buf) >= 2 * 1024 * 1024:
                    break
    except OSError:
        return []
    text = buf.decode("utf-8", errors="replace")
    lines = text.splitlines()
    return lines[-limit:]


def get_tail_logs(limit: int = 90, filename: str = "studio_uploader.log") -> list[str]:
    log_file = LOG_DIR / filename
    if not log_file.exists():
        return []
    return _tail_file_lines(log_file, limit=limit)


def _lightweight_idea_item(item: dict[str, Any]) -> dict[str, Any]:
    """Strip full multi-hundred-KB transcript body from polling state payload."""
    txt = str(item.get("transcript_text") or "")
    out = {k: v for k, v in item.items() if k != "transcript_text"}
    out["has_transcript"] = bool(txt or item.get("has_transcript"))
    out["transcript_preview"] = txt[:240]
    return out


def _parse_keywords(raw_keywords: Any) -> list[str]:
    if isinstance(raw_keywords, list):
        return [str(k).strip() for k in raw_keywords if str(k).strip()]
    if isinstance(raw_keywords, str):
        parts = [p.strip() for line in raw_keywords.splitlines() for p in line.split(",")]
        return [p for p in parts if p]
    return []


def _parse_news_websites(raw_websites: Any) -> list[dict[str, str]]:
    if isinstance(raw_websites, list):
        out: list[dict[str, str]] = []
        for row in raw_websites:
            if isinstance(row, dict) and str(row.get("url") or "").strip():
                out.append(
                    {
                        "name": str(row.get("name") or row.get("url")).strip(),
                        "url": str(row["url"]).strip(),
                    }
                )
        return out
    if isinstance(raw_websites, str):
        out = []
        for line in raw_websites.splitlines():
            s = line.strip()
            if not s:
                continue
            if "|" in s:
                name, url = s.split("|", 1)
                if url.strip():
                    out.append({"name": name.strip() or url.strip(), "url": url.strip()})
            else:
                out.append({"name": s, "url": s})
        return out
    return []


def _parse_line_urls(raw_urls: Any) -> list[str]:
    if isinstance(raw_urls, list):
        return [str(u).strip() for u in raw_urls if str(u).strip()]
    if isinstance(raw_urls, str):
        return [u.strip() for u in raw_urls.splitlines() if u.strip()]
    return []


def _build_shared_folder_info(folder: str, current_key: str) -> dict[str, Any]:
    if not folder.strip():
        return {"is_shared": False, "peers": [], "needs_shared_delete": False}
    profiles = get_profiles_for_folder(folder)
    peers = [p for p in profiles if p["key"] != current_key]
    needs_shared_delete = bool(peers) and any(p["after_upload"] == "delete" for p in profiles)
    return {
        "is_shared": bool(peers),
        "normalized_folder": normalize_folder(folder),
        "peers": peers,
        "all_profiles": profiles,
        "needs_shared_delete": needs_shared_delete,
    }


def _annotate_pending_files(pending: list[Path], folder: str) -> list[dict[str, Any]]:
    ledger = get_folder_ledger(folder)
    out: list[dict[str, Any]] = []
    for p in pending[:60]:
        entry = ledger.get(p.name, {})
        out.append(
            {
                "name": p.name,
                "uploaded_by": list(entry.get("uploaded_by", [])),
            }
        )
    return out


def _get_cached_idea_slices(pid: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]:
    """Cache lightweight sorted idea lists & summary metadata keyed by idea_data/<pid>.json (mtime_ns, size)."""
    data_path = BASE_DIR / "idea_data" / f"{pid}.json"
    empty_meta = {"dismissed_count": 0, "last_scraped_at": None, "last_scrape_summary": ""}
    try:
        st = data_path.stat()
    except OSError:
        return [], [], empty_meta
    with _JSON_CACHE_LOCK:
        cached = _IDEA_SLICE_CACHE.get(pid)
        if cached and cached[0] == st.st_mtime_ns and cached[1] == st.st_size:
            return cached[2], cached[3], cached[4]
    pdata = load_profile_data(pid)
    raw_items = list(pdata.get("items", {}).values())
    unattended = [
        _lightweight_idea_item(it)
        for it in raw_items
        if it.get("status") != "approved"
    ]
    approved = [
        _lightweight_idea_item(it)
        for it in raw_items
        if it.get("status") == "approved"
    ]
    unattended.sort(
        key=lambda x: (
            TIER_ORDER.get(x.get("tier", "decent"), 9),
            -int(x.get("virality_score", 0)),
            -int(x.get("duration_seconds", 0)),
        )
    )
    approved.sort(
        key=lambda x: (
            str(x.get("approved_at") or ""),
            -TIER_ORDER.get(x.get("tier", "decent"), 9),
        ),
        reverse=True,
    )
    meta = {
        "dismissed_count": len(pdata.get("dismissed_ids", [])),
        "last_scraped_at": pdata.get("last_scraped_at"),
        "last_scrape_summary": pdata.get("last_scrape_summary", ""),
    }
    with _JSON_CACHE_LOCK:
        _IDEA_SLICE_CACHE[pid] = (st.st_mtime_ns, st.st_size, unattended, approved, meta)
    return unattended, approved, meta


def build_state() -> dict[str, Any]:
    config = load_config()
    extensions = {e.lower() for e in config.get("supported_extensions", [".mp4", ".mov"])}
    channels_out: dict[str, Any] = {}

    for cid, cfg in config.get("channels", {}).items():
        pending = get_pending_videos(cfg, extensions, channel_id=cid)
        thumbs = get_thumbnails_in_folder(cfg.get("thumbnail_folder", ""))
        uploads_data = _read_json_cached(LOG_DIR / f"{cid}_uploaded.json", {"uploads": []})
        profile_dir = Path(cfg["profile_dir"]).expanduser()
        job_key = f"youtube:{cid}"
        with JOBS_LOCK:
            running_job = ACTIVE_JOBS.get(job_key)
            last_status = LAST_STATUS.get(job_key)

        try:
            next_dt = compute_publish_datetime(cfg, int(cfg.get("schedule_slot_index", 0)))
            next_publish_preview = next_dt.strftime("%Y-%m-%d %I:%M %p") if next_dt else ""
        except Exception:
            next_publish_preview = "Invalid date/slots"

        channels_out[cid] = {
            **cfg,
            "pending_count": len(pending),
            "pending_files": [p.name for p in pending[:60]],
            "pending_items": _annotate_pending_files(pending, cfg.get("video_folder", "")),
            "thumbnail_count": len(thumbs),
            "uploaded_count": len(uploads_data.get("uploads", [])),
            "recent_uploads": list(reversed(uploads_data.get("uploads", [])))[:20],
            "profile_initialized": profile_dir.exists() and any(profile_dir.iterdir()) if profile_dir.exists() else False,
            "schedule_installed": plist_path_for(cid).exists(),
            "running_job": running_job,
            "last_status": last_status,
            "next_publish_preview": next_publish_preview,
            "shared_info": _build_shared_folder_info(cfg.get("video_folder", ""), job_key),
        }

    meta_config = load_meta_config()
    meta_extensions = {e.lower() for e in meta_config.get("supported_extensions", [".mp4", ".mov"])}
    meta_out: dict[str, Any] = {}

    for aid, cfg in meta_config.get("accounts", {}).items():
        pending = get_meta_pending_videos(cfg, meta_extensions, account_id=aid)
        thumbs = get_thumbnails_in_folder(cfg.get("thumbnail_folder", ""))
        uploads_data = _read_json_cached(LOG_DIR / f"meta_{aid}_uploaded.json", {"uploads": []})
        profile_dir = Path(cfg["profile_dir"]).expanduser()
        job_key = f"instagram:{aid}"
        with JOBS_LOCK:
            running_job = ACTIVE_JOBS.get(job_key)
            last_status = LAST_STATUS.get(job_key)

        buffer_info = compute_buffer_status(cfg)
        pending_imgs = get_pending_images(cfg.get("image_watch_folder", ""))

        meta_out[aid] = {
            **cfg,
            "pending_count": len(pending),
            "pending_files": [p.name for p in pending[:60]],
            "pending_items": _annotate_pending_files(pending, cfg.get("video_folder", "")),
            "pending_image_count": len(pending_imgs),
            "pending_images": [p.name for p in pending_imgs[:60]],
            "thumbnail_count": len(thumbs),
            "uploaded_count": len(uploads_data.get("uploads", [])),
            "recent_uploads": list(reversed(uploads_data.get("uploads", [])))[:20],
            "profile_initialized": profile_dir.exists() and any(profile_dir.iterdir()) if profile_dir.exists() else False,
            "schedule_installed": meta_plist_path_for(aid).exists(),
            "running_job": running_job,
            "last_status": last_status,
            "next_publish_preview": buffer_info.get("next_slot_preview", ""),
            "buffer": buffer_info,
            "shared_info": _build_shared_folder_info(cfg.get("video_folder", ""), job_key),
        }

    idea_cfg = load_idea_config()
    channel_queues_doc = load_channel_queues()
    channel_queues_map = channel_queues_doc.get("queues", {})
    idea_out: dict[str, Any] = {}
    for pid, cfg in idea_cfg.get("profiles", {}).items():
        unattended, approved, pmeta = _get_cached_idea_slices(pid)
        profile_dir = Path(cfg["profile_dir"]).expanduser()
        job_key = f"extract_youtube:{pid}"
        gem_job_key = f"gemini:{pid}"
        pipe_job_key = f"pipeline:{pid}"
        with JOBS_LOCK:
            running_job = ACTIVE_JOBS.get(job_key)
            last_status = LAST_STATUS.get(job_key)
            gem_running_job = ACTIVE_JOBS.get(gem_job_key)
            gem_last_status = LAST_STATUS.get(gem_job_key)
            pipe_running_job = ACTIVE_JOBS.get(pipe_job_key)
            pipe_last_status = LAST_STATUS.get(pipe_job_key)
        if not pipe_running_job and _is_pid_file_alive(LOG_DIR / f"term_{_safe_job_slug(pipe_job_key)}.pid"):
            pipe_running_job = "Running in local Terminal..."

        ch_queue = channel_queues_map.get(
            pid,
            {
                "profile_id": pid,
                "name": cfg.get("name", pid),
                "output_folder": cfg.get("output_folder") or _default_output_folder(pid, cfg.get("name", pid)),
                "subfolder_per_video": False,
                "items": [],
            },
        )
        resolved_targets = resolve_channel_upload_targets(pid, cfg)

        idea_out[pid] = {
            **cfg,
            "output_folder": cfg.get("output_folder") or ch_queue.get("output_folder", ""),
            "custom_prompt": cfg.get("custom_prompt", ""),
            "gem_url": cfg.get("gem_url", ""),
            "resolved_targets": resolved_targets,
            "profile_initialized": profile_dir.exists() and any(profile_dir.iterdir()) if profile_dir.exists() else False,
            "running_job": running_job,
            "last_status": last_status,
            "gemini_running_job": gem_running_job,
            "gemini_last_status": gem_last_status,
            "pipeline_running_job": pipe_running_job,
            "pipeline_last_status": pipe_last_status,
            "queue": ch_queue,
            "queue_count": len(ch_queue.get("items", [])),
            "unattended_items": unattended,
            "approved_items": approved,
            "unattended_count": len(unattended),
            "approved_count": len(approved),
            "dismissed_count": pmeta["dismissed_count"],
            "top_notch_count": sum(1 for x in unattended if x.get("tier") == "top_notch"),
            "premium_count": sum(1 for x in unattended if x.get("tier") == "premium"),
            "last_scraped_at": pmeta["last_scraped_at"],
            "last_scrape_summary": pmeta["last_scrape_summary"],
        }

    gemini_cfg = load_gemini_config()
    gemini_out: dict[str, Any] = {}
    for gid, gcfg in gemini_cfg.get("profiles", {}).items():
        pdir = Path(gcfg["profile_dir"]).expanduser()
        g_job_key = f"gemini_login:{gid}"
        with JOBS_LOCK:
            g_running = ACTIVE_JOBS.get(g_job_key)
            g_status = LAST_STATUS.get(g_job_key)
        gemini_out[gid] = {
            **gcfg,
            "profile_initialized": pdir.exists() and any(pdir.iterdir()) if pdir.exists() else False,
            "on_cooldown": is_profile_on_cooldown(gcfg),
            "running_job": g_running,
            "last_status": g_status,
        }

    news_cfg = load_news_config()
    news_out: dict[str, Any] = {}
    for pid, cfg in news_cfg.get("profiles", {}).items():
        ndata = load_news_data(pid)
        raw_items = list(ndata.get("items", {}).values())
        unattended = [it for it in raw_items if it.get("status") != "approved"]
        approved = [it for it in raw_items if it.get("status") == "approved"]
        unattended.sort(key=lambda x: (int(x.get("psychology_score", 0)), int(x.get("coverage_count", 1))), reverse=True)
        approved.sort(key=lambda x: str(x.get("approved_at") or ""), reverse=True)
        profile_dir = Path(cfg["profile_dir"]).expanduser()
        job_key = f"extract_news:{pid}"
        with JOBS_LOCK:
            running_job = ACTIVE_JOBS.get(job_key)
            last_status = LAST_STATUS.get(job_key)

        news_out[pid] = {
            **{k: v for k, v in cfg.items() if k != "gmail_app_password"},
            "gmail_app_password_set": bool(str(cfg.get("gmail_app_password") or "").strip()),
            "profile_initialized": profile_dir.exists() and any(profile_dir.iterdir()) if profile_dir.exists() else False,
            "schedule_installed": plist_path_for_news(pid).exists(),
            "running_job": running_job,
            "last_status": last_status,
            "unattended_items": unattended,
            "approved_items": approved,
            "unattended_count": len(unattended),
            "approved_count": len(approved),
            "dismissed_count": len(ndata.get("dismissed_ids", [])),
            "last_scraped_at": ndata.get("last_scraped_at"),
            "last_scrape_summary": ndata.get("last_scrape_summary", ""),
            "last_export_path": ndata.get("last_export_path", ""),
            "has_pack": bool(ndata.get("last_pack_text")),
        }

    return {
        "batch_size": config.get("batch_size", 15),
        "meta_batch_size": meta_config.get("batch_size", 10),
        "headless": config.get("headless", False),
        "channels": channels_out,
        "meta_accounts": meta_out,
        "idea_profiles": idea_out,
        "news_profiles": news_out,
        "gemini_profiles": gemini_out,
        "ai_provider": get_default_ai_provider(gemini_cfg),
        "gemini_delay_sec": gemini_cfg.get("delay_between_videos_sec", 18),
        "channel_queues": channel_queues_map,
        "active_mycliper_channel": channel_queues_doc.get("active_channel_id", ""),
        "multi_launch_presets": load_multi_launch_presets(config, meta_config),
        "viral_pairs": build_viral_pairs(config, meta_config),
        "logs": get_tail_logs(),
        "idea_logs": get_tail_logs(filename="idea_scraper.log"),
        "news_logs": get_tail_logs(filename="news_scraper.log"),
        "gemini_logs": get_tail_logs(filename="gemini_timestamps.log"),
        "pipeline_logs": get_tail_logs(filename="pipeline_runner.log"),
        "auto_uploader": get_auto_uploader_status(),
    }


def pick_folder_dialog(initial_path: str = "", prompt: str = "Select Folder") -> str | None:
    """Open native macOS folder picker via osascript and return POSIX path or None if cancelled."""
    escaped_prompt = prompt.replace("\\", "\\\\").replace('"', '\\"')
    script = f'POSIX path of (choose folder with prompt "{escaped_prompt}")'
    if initial_path:
        p = Path(initial_path).expanduser()
        if p.exists() and p.is_dir():
            escaped_dir = str(p).replace("\\", "\\\\").replace('"', '\\"')
            script = (
                f'POSIX path of (choose folder with prompt "{escaped_prompt}" '
                f'default location (POSIX file "{escaped_dir}"))'
            )
    res = subprocess.run(
        ["osascript", "-e", script],
        capture_output=True,
        text=True,
        check=False,
        timeout=180,
    )
    if res.returncode != 0:
        return None
    chosen = res.stdout.strip().rstrip("/")
    return chosen or None


def pick_files_dialog(initial_path: str = "", prompt: str = "Select Viral Video Clips") -> list[str]:
    """Open native macOS multi-file picker via osascript and return selected POSIX file paths."""
    escaped_prompt = prompt.replace("\\", "\\\\").replace('"', '\\"')
    default_clause = ""
    if initial_path:
        p = Path(initial_path).expanduser()
        if p.exists() and p.is_dir():
            escaped_dir = str(p).replace("\\", "\\\\").replace('"', '\\"')
            default_clause = f' default location (POSIX file "{escaped_dir}")'
    script = (
        f'set chosenFiles to choose file with prompt "{escaped_prompt}" '
        f'of type {{"public.movie"}}{default_clause} with multiple selections allowed\n'
        'set outPaths to {}\n'
        'repeat with f in chosenFiles\n'
        '  set end of outPaths to POSIX path of f\n'
        'end repeat\n'
        'set AppleScript\'s text item delimiters to linefeed\n'
        'return outPaths as text'
    )
    res = subprocess.run(
        ["osascript", "-e", script],
        capture_output=True,
        text=True,
        check=False,
        timeout=180,
    )
    if res.returncode != 0:
        return []
    return [line.strip() for line in res.stdout.splitlines() if line.strip()]


def build_viral_pairs(yt_cfg: dict[str, Any], meta_cfg: dict[str, Any]) -> dict[str, Any]:
    """Return connected YouTube <-> Instagram mappings (shared video_folder or multi_launch preset)."""
    yt_to_ig: dict[str, list[str]] = {}
    ig_to_yt: dict[str, list[str]] = {}

    yt_channels = yt_cfg.get("channels", {})
    ig_accounts = meta_cfg.get("accounts", {})

    def _link(cid: str, aid: str) -> None:
        if cid in yt_channels and aid in ig_accounts:
            yt_to_ig.setdefault(cid, [])
            if aid not in yt_to_ig[cid]:
                yt_to_ig[cid].append(aid)
            ig_to_yt.setdefault(aid, [])
            if cid not in ig_to_yt[aid]:
                ig_to_yt[aid].append(cid)

    for cid, c_cfg in yt_channels.items():
        c_folder = str(c_cfg.get("video_folder", "")).strip()
        if not c_folder:
            continue
        c_norm = normalize_folder(c_folder)
        for aid, a_cfg in ig_accounts.items():
            a_folder = str(a_cfg.get("video_folder", "")).strip()
            if a_folder and normalize_folder(a_folder) == c_norm:
                _link(cid, aid)

    for preset in load_multi_launch_presets(yt_cfg, meta_cfg):
        cid = str(preset.get("youtube_channel_id") or "").strip()
        aid = str(preset.get("instagram_account_id") or "").strip()
        if cid and aid:
            _link(cid, aid)

    return {"yt_to_ig": yt_to_ig, "ig_to_yt": ig_to_yt}


def compute_viral_schedule(
    file_paths: list[str],
    first_publish_now: bool = True,
    clips_per_day: int = 2,
    slot_times: list[str] | None = None,
    min_lead_minutes: int = 20,
    now: datetime | None = None,
) -> list[dict[str, Any]]:
    """Build a viral upload schedule (optional 1st clip Publish Now, then N clips/day from Today)."""
    parsed_slots: list[tuple[int, int]] = []
    for raw in slot_times or ["11:30", "21:30"]:
        s = str(raw).strip()
        if not s:
            continue
        try:
            h_s, m_s = s.split(":", 1)
            h, m = int(h_s), int(m_s)
            if 0 <= h <= 23 and 0 <= m <= 59:
                parsed_slots.append((h, m))
        except ValueError:
            continue
    if not parsed_slots:
        parsed_slots = [(11, 30), (21, 30)]
    parsed_slots = sorted(set(parsed_slots))

    per_day = max(1, int(clips_per_day or 2))
    daily_slots = parsed_slots[:per_day]
    # If user requested more clips_per_day than slot_times provided, space extra slots every 2h after last slot
    while len(daily_slots) < per_day:
        last_h, last_m = daily_slots[-1]
        next_h = (last_h + 2) % 24
        cand = (next_h, last_m)
        if cand not in daily_slots:
            daily_slots.append(cand)
        else:
            daily_slots.append(((last_h + 1) % 24, (last_m + 30) % 60))
    daily_slots = sorted(daily_slots)

    now_dt = now or datetime.now()
    min_dt = now_dt + timedelta(minutes=min_lead_minutes)
    today_date = now_dt.date()

    items: list[dict[str, Any]] = []
    remaining = [str(p).strip() for p in file_paths if str(p).strip()]
    if not remaining:
        return items

    if first_publish_now:
        first_path = remaining.pop(0)
        items.append(
            {
                "path": first_path,
                "filename": Path(first_path).name,
                "mode": "publish_now",
                "publish_at": None,
                "display_label": "Publish Now (Public / Share)",
            }
        )

    day_offset = 0
    slot_cursor = 0
    for path_str in remaining:
        assigned_dt: datetime | None = None
        while assigned_dt is None and day_offset < 365:
            target_date = today_date + timedelta(days=day_offset)
            while slot_cursor < len(daily_slots):
                h, m = daily_slots[slot_cursor]
                slot_cursor += 1
                cand = datetime(target_date.year, target_date.month, target_date.day, h, m)
                if cand >= min_dt:
                    assigned_dt = cand
                    break
            if assigned_dt is None:
                day_offset += 1
                slot_cursor = 0

        if assigned_dt is None:
            assigned_dt = min_dt
        day_diff = (assigned_dt.date() - today_date).days
        if day_diff == 0:
            day_tag = "Today"
        elif day_diff == 1:
            day_tag = "Tomorrow"
        else:
            day_tag = assigned_dt.strftime("%a %b %d")

        items.append(
            {
                "path": path_str,
                "filename": Path(path_str).name,
                "mode": "schedule",
                "publish_at": assigned_dt.strftime("%Y-%m-%d %H:%M"),
                "display_label": f"{day_tag} at {assigned_dt.strftime('%I:%M %p')}",
            }
        )
    return items


def _caffeinate_cmd(cmd: list[str]) -> list[str]:
    """Wrap a command with macOS caffeinate -dims so idle sleep/App Nap never throttles it."""
    if sys.platform == "darwin" and Path("/usr/bin/caffeinate").exists():
        return ["/usr/bin/caffeinate", "-dims", *cmd]
    return cmd


def _safe_job_slug(job_key: str) -> str:
    return re.sub(r"[^a-zA-Z0-9_-]+", "_", job_key).strip("_") or "job"


def _is_pid_file_alive(pid_file: Path) -> bool:
    if not pid_file.exists():
        return False
    try:
        pid = int(pid_file.read_text(encoding="utf-8").strip())
        if pid <= 0:
            return False
        os.kill(pid, 0)
        return True
    except PermissionError:
        return True
    except (ValueError, ProcessLookupError, OSError):
        return False


def run_background_subprocess(
    job_key: str,
    label: str,
    script_name: str,
    args: list[str],
    done_message: str = "Upload finished.",
    log_filename: str = "studio_uploader.log",
) -> tuple[bool, str | None]:
    with JOBS_LOCK:
        if job_key in ACTIVE_JOBS:
            return False, ACTIVE_JOBS[job_key]
        ACTIVE_JOBS[job_key] = label
        LAST_STATUS.pop(job_key, None)

    def _worker() -> None:
        try:
            cmd = _caffeinate_cmd([sys.executable, str(BASE_DIR / script_name), *args])
            proc = subprocess.run(
                cmd,
                cwd=str(BASE_DIR),
                stdin=subprocess.DEVNULL,
                start_new_session=True,
                check=False,
            )
            with JOBS_LOCK:
                if proc.returncode == 0:
                    LAST_STATUS[job_key] = {"status": "ok", "message": done_message}
                else:
                    tail = [line for line in get_tail_logs(15, filename=log_filename) if "[ERROR]" in line]
                    msg = tail[-1] if tail else f"Task exited with code {proc.returncode}. Check Activity Log."
                    LAST_STATUS[job_key] = {"status": "error", "message": msg}
        except Exception as exc:
            with JOBS_LOCK:
                LAST_STATUS[job_key] = {"status": "error", "message": str(exc)}
        finally:
            with JOBS_LOCK:
                ACTIVE_JOBS.pop(job_key, None)

    threading.Thread(target=_worker, daemon=True).start()
    return True, None


def _refresh_scraper_queue_labels_locked() -> None:
    """Update ACTIVE_JOBS labels for queued scrapers (caller must hold JOBS_LOCK)."""
    for idx, item in enumerate(SCRAPER_QUEUE, start=1):
        jk = item["job_key"]
        if jk in ACTIVE_JOBS:
            ACTIVE_JOBS[jk] = f"Queued (#{idx}) — {item['label']}"


def _scraper_queue_worker() -> None:
    """Drain SCRAPER_QUEUE sequentially so launching all scrapers never spikes CPU/RAM."""
    while True:
        with SCRAPER_QUEUE_COND:
            while not SCRAPER_QUEUE:
                SCRAPER_QUEUE_COND.wait()
            item = SCRAPER_QUEUE.popleft()
            job_key = item["job_key"]
            label = item["label"]
            ACTIVE_JOBS[job_key] = label
            _refresh_scraper_queue_labels_locked()
            remaining = len(SCRAPER_QUEUE)

        LOGGER.info("[scraper-queue] Starting %s (%d remaining in queue).", job_key, remaining)
        script_name = item["script_name"]
        args = item["args"]
        done_message = item["done_message"]
        log_filename = item["log_filename"]
        try:
            cmd = _caffeinate_cmd([sys.executable, str(BASE_DIR / script_name), *args])
            proc = subprocess.run(
                cmd,
                cwd=str(BASE_DIR),
                stdin=subprocess.DEVNULL,
                start_new_session=True,
                check=False,
            )
            with JOBS_LOCK:
                if proc.returncode == 0:
                    LAST_STATUS[job_key] = {"status": "ok", "message": done_message}
                else:
                    tail = [line for line in get_tail_logs(15, filename=log_filename) if "[ERROR]" in line]
                    msg = tail[-1] if tail else f"Task exited with code {proc.returncode}. Check Activity Log."
                    LAST_STATUS[job_key] = {"status": "error", "message": msg}
        except Exception as exc:
            LOGGER.error("[scraper-queue] %s raised exception: %s", job_key, exc)
            with JOBS_LOCK:
                LAST_STATUS[job_key] = {"status": "error", "message": str(exc)}
        finally:
            with JOBS_LOCK:
                ACTIVE_JOBS.pop(job_key, None)


def enqueue_scraper_subprocess(
    job_key: str,
    label: str,
    script_name: str,
    args: list[str],
    done_message: str = "Scrape finished.",
    log_filename: str = "idea_scraper.log",
) -> tuple[bool, str | None, int]:
    """Queue a scraper subprocess for ordered execution (returns ok, existing_label, queue_pos)."""
    global SCRAPER_WORKERS_STARTED
    with SCRAPER_QUEUE_COND:
        if job_key in ACTIVE_JOBS:
            return False, ACTIVE_JOBS[job_key], 0
        SCRAPER_QUEUE.append(
            {
                "job_key": job_key,
                "label": label,
                "script_name": script_name,
                "args": list(args),
                "done_message": done_message,
                "log_filename": log_filename,
            }
        )
        pos = len(SCRAPER_QUEUE)
        ACTIVE_JOBS[job_key] = f"Queued (#{pos}) — {label}"
        LAST_STATUS.pop(job_key, None)
        while SCRAPER_WORKERS_STARTED < SCRAPER_QUEUE_CONCURRENCY:
            SCRAPER_WORKERS_STARTED += 1
            threading.Thread(
                target=_scraper_queue_worker,
                name=f"scraper-queue-worker-{SCRAPER_WORKERS_STARTED}",
                daemon=True,
            ).start()
        SCRAPER_QUEUE_COND.notify()
    return True, None, pos


def run_in_local_terminal(
    job_key: str,
    label: str,
    script_name: str,
    args: list[str],
    done_message: str = "Pipeline finished.",
    log_filename: str = "pipeline_runner.log",
) -> tuple[bool, str | None]:
    """Launch a job in a real local Terminal.app window (with caffeinate) so leaving the webpage never slows or stops it."""
    if sys.platform != "darwin":
        return run_background_subprocess(job_key, label, script_name, args, done_message=done_message, log_filename=log_filename)

    slug = _safe_job_slug(job_key)
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    pid_file = LOG_DIR / f"term_{slug}.pid"
    rc_file = LOG_DIR / f"term_{slug}.rc"
    runner_sh = LOG_DIR / f"term_{slug}.sh"

    with JOBS_LOCK:
        if job_key in ACTIVE_JOBS:
            return False, ACTIVE_JOBS[job_key]
        if _is_pid_file_alive(pid_file):
            return False, "Already running in local Terminal"
        ACTIVE_JOBS[job_key] = label
        LAST_STATUS.pop(job_key, None)

    rc_file.unlink(missing_ok=True)
    pid_file.unlink(missing_ok=True)

    full_cmd = _caffeinate_cmd([sys.executable, str(BASE_DIR / script_name), *args])
    cmd_str = " ".join(shlex.quote(part) for part in full_cmd)
    script_body = f"""#!/bin/bash
cd {shlex.quote(str(BASE_DIR))}
echo $$ > {shlex.quote(str(pid_file))}
cleanup() {{
  rc=$?
  echo "$rc" > {shlex.quote(str(rc_file))}
  rm -f {shlex.quote(str(pid_file))}
}}
trap cleanup EXIT
echo "=================================================="
echo "AutoHub Queue Runner: {job_key}"
echo "Safe to leave or close the webpage — running at full speed in Terminal."
echo "=================================================="
{cmd_str}
rc=$?
echo ""
echo "=================================================="
echo "Finished with exit code $rc."
echo "=================================================="
exit $rc
"""
    runner_sh.write_text(script_body, encoding="utf-8")
    runner_sh.chmod(0o755)

    apple_cmd = f"bash {shlex.quote(str(runner_sh))}"
    escaped_apple_cmd = apple_cmd.replace("\\", "\\\\").replace('"', '\\"')
    osa = subprocess.run(
        [
            "osascript",
            "-e", 'tell application "Terminal"',
            "-e", "activate",
            "-e", f'do script "{escaped_apple_cmd}"',
            "-e", "end tell",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if osa.returncode != 0:
        LOGGER.warning("Could not open Terminal.app (%s); falling back to detached caffeinate runner.", osa.stderr.strip())
        with JOBS_LOCK:
            ACTIVE_JOBS.pop(job_key, None)
        return run_background_subprocess(job_key, label, script_name, args, done_message=done_message, log_filename=log_filename)

    def _watch_terminal_job() -> None:
        try:
            # Wait briefly for Terminal to write the PID file
            deadline = time.time() + 15.0
            while time.time() < deadline and not pid_file.exists() and not rc_file.exists():
                time.sleep(0.3)

            while _is_pid_file_alive(pid_file):
                time.sleep(1.5)

            rc = 0
            if rc_file.exists():
                try:
                    rc = int(rc_file.read_text(encoding="utf-8").strip())
                except ValueError:
                    rc = 1

            with JOBS_LOCK:
                if rc == 0:
                    LAST_STATUS[job_key] = {"status": "ok", "message": done_message}
                else:
                    tail = [line for line in get_tail_logs(15, filename=log_filename) if "[ERROR]" in line]
                    msg = tail[-1] if tail else f"Terminal task exited with code {rc}. Check Terminal or Activity Log."
                    LAST_STATUS[job_key] = {"status": "error", "message": msg}
        except Exception as exc:
            with JOBS_LOCK:
                LAST_STATUS[job_key] = {"status": "error", "message": str(exc)}
        finally:
            with JOBS_LOCK:
                ACTIVE_JOBS.pop(job_key, None)

    threading.Thread(target=_watch_terminal_job, daemon=True).start()
    return True, None


def _find_native_chrome_bin() -> str | None:
    """Return path to the user's native Google Chrome binary, if installed."""
    candidates: list[str] = []
    if sys.platform == "darwin":
        candidates.extend([
            "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
            str(Path.home() / "Applications/Google Chrome.app/Contents/MacOS/Google Chrome"),
        ])
    elif sys.platform == "win32":
        candidates.extend([
            r"C:\Program Files\Google\Chrome\Application\chrome.exe",
            r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
        ])
    else:
        candidates.extend(["/usr/bin/google-chrome", "/usr/bin/chromium", "/usr/bin/chromium-browser"])
    for cand in candidates:
        if Path(cand).exists():
            return cand
    return None


IDLE_CHROME_TIMEOUT_SEC = int(os.environ.get("AUTOHUB_IDLE_CHROME_SEC", "120"))
MAX_MANUAL_CHROME_OPEN_SEC = int(os.environ.get("AUTOHUB_MAX_CHROME_SEC", "300"))
MANUAL_CHROME_LOCK = threading.Lock()
MANUAL_CHROME_PROCS: dict[str, dict[str, Any]] = {}


def _profile_activity_mtime(profile_dir: Path) -> float:
    """Return latest mtime of user-activity Chrome files (excludes background-churned Cookies/Local State)."""
    latest = 0.0
    candidates = [
        profile_dir / "Default" / "History",
        profile_dir / "Default" / "Current Session",
        profile_dir / "Default" / "Sessions",
    ]
    for path in candidates:
        try:
            if path.exists():
                mt = path.stat().st_mtime
                if mt > latest:
                    latest = mt
        except OSError:
            continue
    return latest


def _is_pid_frontmost_macos(pid: int) -> bool:
    if sys.platform != "darwin" or pid <= 0:
        return False
    try:
        out = subprocess.check_output(
            [
                "osascript",
                "-e",
                'tell application "System Events" to get unix id of first application process whose frontmost is true',
            ],
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=2,
        ).strip()
        return out.isdigit() and int(out) == int(pid)
    except Exception:
        return False


def _manual_chrome_watchdog_loop() -> None:
    """Low-CPU daemon that auto-closes idle manual Chrome windows to save RAM & battery."""
    while True:
        time.sleep(10)
        now = time.time()
        to_close: list[tuple[str, dict[str, Any]]] = []
        with MANUAL_CHROME_LOCK:
            for job_key, info in list(MANUAL_CHROME_PROCS.items()):
                proc = info.get("proc")
                pid = int(info.get("pid") or 0)
                if proc is not None and proc.poll() is not None:
                    MANUAL_CHROME_PROCS.pop(job_key, None)
                    continue
                if pid <= 0:
                    MANUAL_CHROME_PROCS.pop(job_key, None)
                    continue
                pdir = Path(info["profile_dir"])
                opened_ts = float(info.setdefault("opened_ts", info.get("last_active_ts") or now))
                cur_mt = _profile_activity_mtime(pdir)
                if cur_mt > float(info.get("last_mtime") or 0.0):
                    info["last_mtime"] = cur_mt
                    info["last_active_ts"] = now
                idle_sec = now - float(info.get("last_active_ts") or now)
                open_sec = now - opened_ts
                if idle_sec >= IDLE_CHROME_TIMEOUT_SEC or open_sec >= MAX_MANUAL_CHROME_OPEN_SEC:
                    if _is_pid_frontmost_macos(pid):
                        info["last_active_ts"] = now
                        continue
                    to_close.append((job_key, dict(info)))
        for job_key, info in to_close:
            pid = int(info.get("pid") or 0)
            pdir = Path(info["profile_dir"])
            bot = str(info.get("bot") or "")
            profile_id = str(info.get("profile_id") or "")
            LOGGER.info(
                "[%s] Auto-closing idle Chrome window (PID %d) after %ds inactivity to save energy.",
                job_key,
                pid,
                IDLE_CHROME_TIMEOUT_SEC,
            )
            cleanup_profile_chrome_processes(pdir, timeout=3.5)
            with MANUAL_CHROME_LOCK:
                MANUAL_CHROME_PROCS.pop(job_key, None)
            if bot and profile_id:
                clear_manual_preview_meta(
                    bot,
                    profile_id,
                    status="done",
                    message=f"Auto-closed after {IDLE_CHROME_TIMEOUT_SEC // 60}m idle to save RAM & battery.",
                )


def _resolve_profile_meta(bot: str, profile_id: str, preferred_url: str = "") -> dict[str, Any] | None:
    """Resolve config metadata (job_key, profile_dir, browser_channel, label, start_url)."""
    bot_l = str(bot or "").strip().lower()
    pid = str(profile_id or "").strip()
    pref = preferred_url if preferred_url.startswith(("http://", "https://")) else ""
    if bot_l == "yt":
        cfg = load_config()
        pcfg = cfg.get("channels", {}).get(pid)
        if not pcfg:
            return None
        return {
            "bot": "yt",
            "profile_id": pid,
            "job_key": f"youtube:{pid}",
            "label": str(pcfg.get("name") or pid),
            "profile_dir": str(pcfg["profile_dir"]),
            "browser_channel": str(cfg.get("browser_channel", "chrome")),
            "start_url": pref or "https://studio.youtube.com",
        }
    if bot_l == "meta":
        cfg = load_meta_config()
        pcfg = cfg.get("accounts", {}).get(pid)
        if not pcfg:
            return None
        return {
            "bot": "meta",
            "profile_id": pid,
            "job_key": f"instagram:{pid}",
            "label": str(pcfg.get("name") or pid),
            "profile_dir": str(pcfg["profile_dir"]),
            "browser_channel": str(cfg.get("browser_channel", "chrome")),
            "start_url": pref or str(pcfg.get("meta_business_url") or DEFAULT_META_URL),
        }
    if bot_l == "gemini":
        cfg = load_gemini_config()
        pcfg = cfg.get("profiles", {}).get(pid)
        if not pcfg:
            return None
        active_prov = get_default_ai_provider(cfg)
        from gemini_timestamps import _resolve_target_url
        return {
            "bot": "gemini",
            "profile_id": pid,
            "job_key": f"gemini_login:{pid}",
            "label": str(pcfg.get("name") or pid),
            "profile_dir": str(pcfg["profile_dir"]),
            "browser_channel": str(cfg.get("browser_channel", "chrome")),
            "start_url": pref or _resolve_target_url(active_prov, None, pcfg),
        }
    if bot_l == "multi" and "__" in pid:
        import niche_manager
        from platform_uploaders.browser_uploaders import PLATFORM_URLS
        nid, plat_id = pid.split("__", 1)
        matrix = niche_manager.load_matrix()
        ncfg = (matrix.get("niches") or {}).get(nid) or {}
        pcfg = (ncfg.get("platforms") or {}).get(plat_id) or {}
        prof_dir = str(pcfg.get("profile_dir") or "").strip()
        if not prof_dir:
            return None
        return {
            "bot": "multi",
            "profile_id": pid,
            "job_key": f"multi:{pid}",
            "label": f"{ncfg.get('name') or nid} · {plat_id}",
            "profile_dir": prof_dir,
            "browser_channel": str(matrix.get("browser_channel", "chrome")),
            "start_url": pref or PLATFORM_URLS.get(plat_id, "https://www.google.com"),
        }
    return None


def _resolve_multi_target(niche_id: str, platform_id: str, account_id: str = "") -> tuple[dict[str, Any] | None, str | None]:
    """Resolve (profile_meta, error) for any niche+platform in the 50-Niche Hub."""
    import niche_manager
    from platform_uploaders.browser_uploaders import PLATFORM_URLS

    nid = str(niche_id or "").strip()
    plat_id = str(platform_id or "").strip().lower()
    acct_id = str(account_id or "").strip()
    matrix = niche_manager.load_matrix()
    ncfg = (matrix.get("niches") or {}).get(nid)
    if not ncfg:
        return None, f"Niche '{nid}' not found."
    pcfg = (ncfg.get("platforms") or {}).get(plat_id) or {}

    if plat_id == "youtube":
        cid = acct_id or str(pcfg.get("channel_id") or "").strip()
        if not cid:
            return None, "No YouTube account linked yet. Pick one or click '+ New Account'."
        meta = _resolve_profile_meta("yt", cid)
        if not meta:
            return None, f"YouTube account '{cid}' not found in channels.json."
        return meta, None

    if plat_id == "meta":
        aid = acct_id or str(pcfg.get("meta_account_id") or "").strip()
        if not aid:
            return None, "No Instagram/Meta account linked yet. Pick one or click '+ New Account'."
        meta = _resolve_profile_meta("meta", aid)
        if not meta:
            return None, f"Meta account '{aid}' not found in meta_accounts.json."
        return meta, None

    prof_dir = str(pcfg.get("profile_dir") or "").strip()
    if not prof_dir:
        return None, f"No browser profile_dir configured for {nid}/{plat_id}."
    url = PLATFORM_URLS.get(plat_id, "https://www.google.com")
    return {
        "bot": "multi",
        "profile_id": f"{nid}__{plat_id}",
        "job_key": f"multi:{nid}__{plat_id}",
        "label": f"{ncfg.get('name') or nid} · {plat_id}",
        "profile_dir": prof_dir,
        "browser_channel": str(matrix.get("browser_channel", "chrome")),
        "start_url": url,
    }, None


def open_live_cdp_login_browser(
    job_key: str,
    profile_dir_str: str,
    start_url: str,
    bot: str,
    profile_id: str,
    label: str,
    replace: bool = False,
) -> tuple[bool, dict[str, Any]]:
    """Launch an isolated headless Chrome with loopback CDP so the user can log in inside a live UI box."""
    # Reuse an already-running live CDP session for this exact profile.
    existing = _get_live_cdp_item(bot, profile_id)
    if existing is not None:
        return True, {
            "ok": True,
            "reused": True,
            "bot": bot,
            "profile_id": profile_id,
            "label": label,
            "url": str(existing.get("url") or start_url),
            "message": f"Reconnected to live box for {label}.",
        }

    native_chrome = _find_native_chrome_bin()
    if not native_chrome:
        return False, {"ok": False, "error": "Google Chrome binary not found on this Mac."}

    profile_dir = Path(profile_dir_str).expanduser().resolve()
    profile_dir.mkdir(parents=True, exist_ok=True)
    locked, lock_pid = check_and_clear_profile_lock(profile_dir)
    if locked and lock_pid:
        if not replace:
            return False, {
                "ok": False,
                "locked": True,
                "chrome_pid": lock_pid,
                "error": f"Profile '{profile_id}' is already open in Chrome (PID {lock_pid}). Close it first or focus that window.",
            }
        try:
            terminate_chrome_pid(lock_pid, timeout=4.0)
        except Exception:
            pass
        cleanup_profile_chrome_processes(profile_dir, timeout=2.5)
        with MANUAL_CHROME_LOCK:
            MANUAL_CHROME_PROCS.pop(job_key, None)

    cdp_port = allocate_free_port()
    ua = get_clean_chrome_user_agent()
    cmd = [
        native_chrome,
        "--headless=new",
        f"--user-data-dir={profile_dir}",
        "--remote-debugging-address=127.0.0.1",
        f"--remote-debugging-port={cdp_port}",
        "--disable-blink-features=AutomationControlled",
        "--disable-dev-shm-usage",
        "--window-size=1280,860",
        "--mute-audio",
        "--no-first-run",
        "--no-default-browser-check",
        f"--user-agent={ua}",
    ]
    if sys.platform == "darwin":
        cmd.append("--use-mock-keychain")
    cmd.append(start_url)

    proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    # Wait briefly for the loopback CDP port to come up.
    ready = False
    for _ in range(30):
        if is_cdp_port_open(cdp_port, timeout=0.2):
            ready = True
            break
        if proc.poll() is not None:
            break
        time.sleep(0.15)

    if not ready:
        try:
            terminate_chrome_pid(proc.pid, timeout=2.0)
        except Exception:
            pass
        return False, {"ok": False, "error": "Could not start live Chrome box (CDP port did not open). Try 'Chrome Window' instead."}

    now_ts = time.time()
    with MANUAL_CHROME_LOCK:
        MANUAL_CHROME_PROCS[job_key] = {
            "proc": proc,
            "pid": proc.pid,
            "profile_dir": str(profile_dir),
            "bot": bot,
            "profile_id": profile_id,
            "label": label,
            "opened_at": now_ts,
            "last_active_ts": now_ts,
            "last_mtime": _profile_activity_mtime(profile_dir),
        }
    write_live_cdp_login_meta(
        bot=bot,
        profile_id=profile_id,
        label=label,
        url=start_url,
        chrome_pid=proc.pid,
        cdp_port=cdp_port,
        status="needs_login",
        message="Live Login Box active — sign in directly inside the box.",
    )
    return True, {
        "ok": True,
        "bot": bot,
        "profile_id": profile_id,
        "label": label,
        "url": start_url,
        "cdp_port": cdp_port,
        "chrome_pid": proc.pid,
        "message": f"Live box started for {label}. Sign in and click Close & Save when done.",
    }


def _cdp_find_page_ws(cdp_port: int) -> dict[str, Any] | None:
    """Return the active page target dict from a local loopback CDP port."""
    import urllib.request

    if not is_cdp_port_open(cdp_port):
        return None
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{cdp_port}/json", timeout=1.5) as resp:
            targets = json.loads(resp.read().decode("utf-8"))
    except Exception:
        return None
    if not isinstance(targets, list):
        return None
    pages = [t for t in targets if isinstance(t, dict) and t.get("type") == "page" and t.get("webSocketDebuggerUrl")]
    if not pages:
        return None
    non_blank = [p for p in pages if not str(p.get("url") or "").startswith(("about:blank", "chrome://"))]
    return non_blank[0] if non_blank else pages[0]


def _cdp_batch(ws_url: str, commands: list[tuple[str, dict[str, Any]]]) -> list[dict[str, Any]]:
    """Run one or more CDP commands on ws_url with short timeouts (zero idle overhead)."""
    import asyncio
    import websockets

    async def _run() -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        async with websockets.connect(
            ws_url,
            open_timeout=1.5,
            close_timeout=0.5,
            max_size=12 * 1024 * 1024,
        ) as ws:
            for idx, (method, params) in enumerate(commands, start=1):
                await ws.send(json.dumps({"id": idx, "method": method, "params": params}))
                while True:
                    raw = await asyncio.wait_for(ws.recv(), timeout=3.0)
                    msg = json.loads(raw)
                    if msg.get("id") == idx:
                        results.append(msg)
                        break
        return results

    return asyncio.run(_run())


def _get_live_cdp_item(bot: str, profile_id: str) -> dict[str, Any] | None:
    bot_l = str(bot or "").strip().lower()
    pid = str(profile_id or "").strip()
    return next(
        (
            item
            for item in list_live_previews()
            if item.get("bot") == bot_l
            and item.get("profile_id") == pid
            and item.get("live_cdp")
            and item.get("cdp_port")
        ),
        None,
    )


def open_login_browser(
    job_key: str,
    profile_dir_str: str,
    browser_channel: str,
    start_url: str,
    bot: str = "",
    profile_id: str = "",
    label: str = "",
) -> tuple[bool, str | None, int | None]:
    """Open Chrome with a persistent profile until the user closes it (or it goes idle).

    If this profile already has a live native Chrome window open, focuses it
    instead of spawning a conflicting duplicate process.
    """
    profile_dir = Path(profile_dir_str).expanduser().resolve()
    profile_dir.mkdir(parents=True, exist_ok=True)
    locked, lock_pid = check_and_clear_profile_lock(profile_dir)
    if locked and lock_pid:
        focused = focus_chrome_pid(lock_pid)
        with MANUAL_CHROME_LOCK:
            if job_key in MANUAL_CHROME_PROCS:
                MANUAL_CHROME_PROCS[job_key]["last_active_ts"] = time.time()
        return False, ("focused" if focused else "already_open"), lock_pid

    with JOBS_LOCK:
        if job_key in ACTIVE_JOBS:
            return False, ACTIVE_JOBS[job_key], None
        ACTIVE_JOBS[job_key] = "Logging in (auto-closes when idle)"
        LAST_STATUS.pop(job_key, None)

    ready_evt = threading.Event()
    launch_info: dict[str, Any] = {"pid": None}

    def _worker() -> None:
        try:
            native_chrome = _find_native_chrome_bin()
            if native_chrome:
                LOGGER.info("[%s] Opening native Chrome with profile: %s", job_key, profile_dir)
                cmd = [
                    native_chrome,
                    f"--user-data-dir={profile_dir}",
                    "--no-first-run",
                    "--no-default-browser-check",
                ]
                if sys.platform == "darwin":
                    # Match Playwright's default macOS keychain flag so cookies saved
                    # during manual login are readable by the bot (and existing bot
                    # logins remain readable in this manual Chrome window).
                    cmd.append("--use-mock-keychain")
                cmd.append(start_url)
                proc = subprocess.Popen(
                    cmd,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
                launch_info["pid"] = proc.pid
                now_ts = time.time()
                with MANUAL_CHROME_LOCK:
                    MANUAL_CHROME_PROCS[job_key] = {
                        "proc": proc,
                        "pid": proc.pid,
                        "profile_dir": str(profile_dir),
                        "bot": bot,
                        "profile_id": profile_id,
                        "label": label or profile_id,
                        "opened_at": now_ts,
                        "last_active_ts": now_ts,
                        "last_mtime": _profile_activity_mtime(profile_dir),
                    }
                if bot and profile_id:
                    write_manual_preview_meta(
                        bot=bot,
                        profile_id=profile_id,
                        label=label or profile_id,
                        url=start_url,
                        chrome_pid=proc.pid,
                        status="open",
                        message=f"Interactive Chrome open (auto-closes after {IDLE_CHROME_TIMEOUT_SEC // 60}m idle).",
                    )
                ready_evt.set()
                proc.wait()
                LOGGER.info("[%s] Native Chrome window closed; session saved.", job_key)
                return

            from playwright.sync_api import sync_playwright

            ready_evt.set()
            with sync_playwright() as p:
                context = p.chromium.launch_persistent_context(
                    user_data_dir=str(profile_dir),
                    channel=browser_channel,
                    headless=False,
                    args=["--disable-blink-features=AutomationControlled"],
                    viewport={"width": 1320, "height": 880},
                )
                page = context.pages[0] if context.pages else context.new_page()
                page.goto(start_url, wait_until="domcontentloaded")
                while context.pages:
                    try:
                        context.pages[0].wait_for_timeout(500)
                    except Exception:
                        break
                context.close()
            LOGGER.info("[%s] Login browser closed; session saved.", job_key)
        except Exception as exc:
            LOGGER.error("[%s] Login browser error: %s", job_key, exc)
            ready_evt.set()
        finally:
            with MANUAL_CHROME_LOCK:
                MANUAL_CHROME_PROCS.pop(job_key, None)
            if bot and profile_id:
                clear_manual_preview_meta(bot, profile_id)
            with JOBS_LOCK:
                ACTIVE_JOBS.pop(job_key, None)

    threading.Thread(target=_worker, daemon=True).start()
    ready_evt.wait(timeout=1.5)
    return True, None, launch_info.get("pid")


def _parse_slots(raw_slots: Any) -> list[str]:
    if isinstance(raw_slots, str):
        return [s.strip() for s in raw_slots.split(",") if s.strip()]
    if isinstance(raw_slots, list):
        return [str(s).strip() for s in raw_slots if str(s).strip()]
    return []


class DashboardHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: Any) -> None:
        return  # Keep console clean

    def _accepts_gzip(self) -> bool:
        return "gzip" in (self.headers.get("Accept-Encoding") or "").lower()

    def _send_json(self, status: int, payload: dict[str, Any], enable_etag: bool = False) -> None:
        raw_body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        etag = ""
        if enable_etag and status == HTTPStatus.OK:
            etag = f'"{hashlib.md5(raw_body, usedforsecurity=False).hexdigest()}"'
            inm = (self.headers.get("If-None-Match") or "").strip()
            if inm == etag:
                self.send_response(HTTPStatus.NOT_MODIFIED)
                self.send_header("ETag", etag)
                self.send_header("Cache-Control", "no-cache")
                self.end_headers()
                return
        use_gzip = len(raw_body) > 2048 and self._accepts_gzip()
        body = gzip.compress(raw_body, compresslevel=5) if use_gzip else raw_body
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        if etag:
            self.send_header("ETag", etag)
            self.send_header("Cache-Control", "no-cache")
        if use_gzip:
            self.send_header("Content-Encoding", "gzip")
            self.send_header("Vary", "Accept-Encoding")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self) -> dict[str, Any]:
        raw_len = (self.headers.get("Content-Length") or "0").strip()
        try:
            length = int(raw_len)
        except ValueError:
            raise ValueError("Invalid Content-Length header")
        if length < 0 or length > _MAX_JSON_BODY_BYTES:
            raise ValueError("Request body too large")
        raw = self.rfile.read(length) if length > 0 else b"{}"
        return json.loads(raw.decode("utf-8"))

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        if parsed.path == "/api/state":
            try:
                self._send_json(HTTPStatus.OK, build_state(), enable_etag=True)
            except Exception as exc:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})
            return

        if parsed.path == "/api/live_previews":
            try:
                self._send_json(HTTPStatus.OK, {"ok": True, "items": list_live_previews()})
            except Exception as exc:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})
            return

        if parsed.path == "/api/live_preview/cdp_frame":
            qs = parse_qs(parsed.query)
            bot = (qs.get("bot") or [""])[0].strip().lower()
            profile_id = (qs.get("profile_id") or [""])[0].strip()
            live_item = _get_live_cdp_item(bot, profile_id)
            if not live_item:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "No live interactive browser running for this profile."})
                return
            cdp_port = int(live_item["cdp_port"])
            target = _cdp_find_page_ws(cdp_port)
            if not target:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "No active tab found in running browser."})
                return
            try:
                res = _cdp_batch(
                    target["webSocketDebuggerUrl"],
                    [
                        ("Runtime.evaluate", {"expression": "JSON.stringify({w: window.innerWidth, h: window.innerHeight, u: location.href, t: document.title})", "returnByValue": True}),
                        ("Page.captureScreenshot", {"format": "jpeg", "quality": 72}),
                    ],
                )
                meta_raw = ((res[0].get("result") or {}).get("result") or {}).get("value") or "{}"
                meta = json.loads(meta_raw) if isinstance(meta_raw, str) else {}
                img_b64 = (res[1].get("result") or {}).get("data") or ""
                if not img_b64:
                    self._send_json(HTTPStatus.BAD_GATEWAY, {"error": "Could not capture live frame."})
                    return
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "url": str(meta.get("u") or target.get("url") or ""),
                        "title": str(meta.get("t") or target.get("title") or ""),
                        "width": int(meta.get("w") or 1280),
                        "height": int(meta.get("h") or 860),
                        "image_b64": img_b64,
                        "status": str(live_item.get("status") or "running"),
                        "message": str(live_item.get("message") or ""),
                    },
                )
            except Exception as exc:
                self._send_json(HTTPStatus.BAD_GATEWAY, {"error": f"Live view unavailable: {exc}"})
            return

        if parsed.path.startswith("/api/live_preview_image/"):
            key = parsed.path[len("/api/live_preview_image/"):].split("?")[0].strip()
            img_path = get_preview_image_path(key)
            if img_path is None:
                self.send_error(HTTPStatus.NOT_FOUND, "Preview image not found")
                return
            try:
                st = img_path.stat()
                etag = f'"{st.st_mtime_ns:x}-{st.st_size:x}"'
                if (self.headers.get("If-None-Match") or "").strip() == etag:
                    self.send_response(HTTPStatus.NOT_MODIFIED)
                    self.send_header("ETag", etag)
                    self.end_headers()
                    return
                body = img_path.read_bytes()
            except Exception:
                self.send_error(HTTPStatus.NOT_FOUND, "Preview image unavailable")
                return
            has_bust = "t=" in (parsed.query or "")
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "image/jpeg")
            self.send_header("ETag", etag)
            self.send_header("Cache-Control", "private, max-age=60" if has_bust else "no-cache")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        if parsed.path == "/api/github/status":
            try:
                qs = parse_qs(parsed.query)
                pid = str((qs.get("profile_id") or [""])[0]).strip()
                force_refresh = str((qs.get("force") or [""])[0]).strip() in ("1", "true", "yes")
                cq_path = BASE_DIR / "channel_queues.json"
                q_items: list[dict[str, Any]] = []
                ch_output_folder = ""
                if cq_path.exists() and pid:
                    qdoc = read_json_file(cq_path, {})
                    ch_q = (qdoc.get("queues") or {}).get(pid) or {}
                    q_items = list(ch_q.get("items") or [])
                    ch_output_folder = str(ch_q.get("output_folder") or "").strip()

                # Detect live local artifact downloads (.progress.json or .zip.part + .chunks.json)
                local_downloads: list[dict[str, Any]] = []
                if ch_output_folder:
                    out_dir = Path(ch_output_folder).expanduser()
                    if out_dir.is_dir():
                        seen_rids: set[int] = set()
                        for pf in sorted(out_dir.glob(".cloud_clips_*.progress.json")):
                            try:
                                pdata = json.loads(pf.read_text(encoding="utf-8"))
                                rid_p = int(pdata.get("run_id") or 0)
                                seen_rids.add(rid_p)
                                done_b = int(pdata.get("downloaded_bytes") or 0)
                                tot_b = int(pdata.get("total_bytes") or 0)
                                local_downloads.append({
                                    "run_id": rid_p,
                                    "artifact_name": str(pdata.get("artifact_name") or ""),
                                    "status": str(pdata.get("status") or "downloading"),
                                    "downloaded_mb": round(done_b / (1024 * 1024), 1),
                                    "total_mb": round(tot_b / (1024 * 1024), 1),
                                    "percent": float(pdata.get("percent") or (round(done_b / tot_b * 100, 1) if tot_b > 0 else 0.0)),
                                    "speed_str": str(pdata.get("speed_str") or ""),
                                    "eta": str(pdata.get("eta") or ""),
                                    "connections": int(pdata.get("connections") or 8),
                                    "updated_at": float(pdata.get("updated_at") or pf.stat().st_mtime),
                                })
                            except Exception:
                                pass
                        # Fallback for downloads launched without .progress.json (infer from .chunks.json / .part)
                        for part_f in sorted(out_dir.glob(".cloud_clips_*.zip.part")):
                            m_rid = re.search(r"\.cloud_clips_(\d+)\.zip\.part$", part_f.name)
                            if not m_rid:
                                continue
                            rid_p = int(m_rid.group(1))
                            if rid_p in seen_rids:
                                continue
                            chunks_f = part_f.with_suffix(part_f.suffix + ".chunks.json")
                            done_b = 0
                            tot_b = 0
                            conns = 1
                            if chunks_f.exists():
                                try:
                                    cdata = json.loads(chunks_f.read_text(encoding="utf-8"))
                                    tot_b = int(cdata.get("total_size") or 0)
                                    seg_sz = int(cdata.get("segment_size") or (8 * 1024 * 1024))
                                    base_b = int(cdata.get("resume_base") or 0)
                                    comp = list(cdata.get("completed") or [])
                                    done_b = min(tot_b, base_b + len(comp) * seg_sz)
                                    conns = 8
                                except Exception:
                                    pass
                            if done_b <= 0:
                                try:
                                    done_b = part_f.stat().st_size
                                except Exception:
                                    pass
                            pct_p = round((done_b / tot_b) * 100, 1) if tot_b > 0 else 0.0
                            local_downloads.append({
                                "run_id": rid_p,
                                "artifact_name": f"run-{rid_p}",
                                "status": "downloading",
                                "downloaded_mb": round(done_b / (1024 * 1024), 1),
                                "total_mb": round(tot_b / (1024 * 1024), 1),
                                "percent": pct_p,
                                "speed_str": "",
                                "eta": "",
                                "connections": conns,
                                "updated_at": part_f.stat().st_mtime,
                            })

                # Load per-run local metadata from mycliper/.cloud_runs_state.json + pipeline logs
                mycliper_dir = BASE_DIR.parent.parent / "mycliper"
                run_meta_map: dict[int, dict[str, Any]] = {}
                state_file = mycliper_dir / ".cloud_runs_state.json"
                if state_file.exists():
                    try:
                        sdoc = json.loads(state_file.read_text(encoding="utf-8"))
                        for k, val in (sdoc.get("runs") or {}).items():
                            rid_k = int(val.get("run_id") or k or 0)
                            if rid_k:
                                run_meta_map[rid_k] = dict(val)
                    except Exception:
                        pass

                # Parse recent pipeline_*.log lines so runs started before .cloud_runs_state.json still map cleanly
                logs_dir = BASE_DIR / "logs"
                if logs_dir.is_dir():
                    log_files = sorted(logs_dir.glob("pipeline_*.log"), key=lambda p: p.stat().st_mtime, reverse=True)[:4]
                    for lf in log_files:
                        try:
                            tail_lines = _tail_file_lines(lf, limit=400)
                        except Exception:
                            continue
                        last_attempt_by_title: dict[str, int] = {}
                        m_prof = re.match(r"pipeline_(.+)\.log$", lf.name)
                        prof_from_log = m_prof.group(1) if m_prof else ""
                        for ln in tail_lines:
                            m_disp = re.search(r"\[Cloud(?:Clipper)?\] \[([^\]]+)\] Dispatching .*attempt (\d+)/(\d+)", ln)
                            if m_disp:
                                last_attempt_by_title[m_disp.group(1).strip()] = int(m_disp.group(2))
                                continue
                            m_start = re.search(r"\[Cloud(?:Clipper)?\] \[([^\]]+)\] Run #(\d+)(?: \(attempt (\d+)/(\d+)\))? started", ln)
                            if m_start:
                                t_lbl = m_start.group(1).strip()
                                rid_l = int(m_start.group(2))
                                att_l = int(m_start.group(3) or last_attempt_by_title.get(t_lbl, 0) or 0)
                                meta = run_meta_map.setdefault(rid_l, {"run_id": rid_l})
                                meta.setdefault("video_title", t_lbl)
                                meta.setdefault("channel_id", prof_from_log)
                                if att_l:
                                    meta.setdefault("attempt", att_l)
                                continue
                            m_fail = re.search(r"\[Cloud(?:Clipper)?\] \[([^\]]+)\] Run #(\d+) (?:ended '([^']+)'|failed):\s*(.+)$", ln)
                            if m_fail:
                                t_lbl = m_fail.group(1).strip()
                                rid_l = int(m_fail.group(2))
                                reason_raw = m_fail.group(4).strip()
                                meta = run_meta_map.setdefault(rid_l, {"run_id": rid_l})
                                meta.setdefault("video_title", t_lbl)
                                meta.setdefault("channel_id", prof_from_log)
                                if re.search(r"not a bot|sign in to confirm|anti-bot|cookie", reason_raw, re.I):
                                    meta["error_summary"] = "YouTube bot check — cookies expired (re-login / sync YT_COOKIES_TXT)"
                                    meta["yt_auth_issue"] = True
                                elif not meta.get("error_summary"):
                                    reason_clean = re.sub(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z\s*", "", reason_raw)
                                    meta["error_summary"] = reason_clean[:140]
                                continue
                            m_yt_id = re.search(r"\[youtube\]\s+([A-Za-z0-9_-]{11}):", ln)
                            if m_yt_id and "Run #" in ln:
                                m_r = re.search(r"Run #(\d+)", ln)
                                if m_r:
                                    meta = run_meta_map.setdefault(int(m_r.group(1)), {"run_id": int(m_r.group(1))})
                                    meta.setdefault("video_id", m_yt_id.group(1))

                def _extract_vid_id(u: str) -> str:
                    m_v = re.search(r"(?:v=|youtu\.be/|shorts/|live/)([A-Za-z0-9_-]{11})", str(u or ""))
                    return m_v.group(1) if m_v else ""

                summary = {
                    "total": len(q_items),
                    "done": 0,
                    "clipping": 0,
                    "downloading": 0,
                    "left": 0,
                    "error": 0,
                    "percent_done": 0,
                    "overall_progress_pct": 0,
                }
                video_rows: list[dict[str, Any]] = []
                for idx, it in enumerate(q_items, 1):
                    st = str(it.get("status") or "ready").lower()
                    if st == "clipped":
                        summary["done"] += 1
                    elif st in ("clipping", "running"):
                        summary["clipping"] += 1
                    elif st == "error":
                        summary["error"] += 1
                    else:
                        summary["left"] += 1
                    ts_lines = [ln for ln in str(it.get("timestamps") or "").splitlines() if ln.strip() and "-" in ln]
                    url_s = str(it.get("url") or "")
                    video_rows.append({
                        "index": idx,
                        "total_in_queue": len(q_items),
                        "url": url_s,
                        "video_id": _extract_vid_id(url_s),
                        "title": str(it.get("title") or url_s or f"Video {idx}"),
                        "status": st,
                        "clip_count": len(ts_lines),
                        "generated_by": str(it.get("generated_by") or ""),
                        "progress_pct": 100.0 if st == "clipped" else 0.0,
                        "progress_label": "100% — Done (Clipped)" if st == "clipped" else ("Error" if st == "error" else "0% — Queued"),
                        "run_id": 0,
                        "attempt": 0,
                        "max_retries": 3,
                        "error_summary": "",
                        "step_name": "",
                        "steps_done": 0,
                        "steps_total": 0,
                        "dl_done_mb": 0.0,
                        "dl_total_mb": 0.0,
                        "dl_speed": "",
                        "dl_eta": "",
                        "dl_connections": 0,
                    })
                if summary["total"] > 0:
                    summary["percent_done"] = int(round((summary["done"] / summary["total"]) * 100))

                runs_out: list[dict[str, Any]] = []
                gh_error = ""
                repo = ""
                now_ts = time.time()
                cache_attr = "_gh_status_cache"
                meta_cache_attr = "_gh_run_meta_cache"
                with _GH_CACHE_LOCK:
                    run_job_cache = getattr(self.server, meta_cache_attr, None)
                    if not isinstance(run_job_cache, dict):
                        run_job_cache = {}
                        setattr(self.server, meta_cache_attr, run_job_cache)
                    cached = getattr(self.server, cache_attr, None)
                    cache_hit = bool((not force_refresh) and cached and (now_ts - cached["ts"]) < 8.0)
                    cached_runs_copy = [dict(r) for r in cached["runs"]] if cache_hit else []
                    cached_repo = cached["repo"] if cache_hit else ""
                    cached_err = cached["error"] if cache_hit else ""
                    run_job_snapshot = dict(run_job_cache)

                if cache_hit:
                    runs_out = cached_runs_copy
                    repo = cached_repo
                    gh_error = cached_err
                else:
                    try:
                        if str(mycliper_dir) not in sys.path:
                            sys.path.insert(0, str(mycliper_dir))
                        import cloud_runner
                        ccfg = cloud_runner.load_cloud_config()
                        repo = str(ccfg.get("repo", cloud_runner.DEFAULT_REPO))
                        tok = os.environ.get("GITHUB_TOKEN", "").strip() or str(ccfg.get("github_token", "")).strip()
                        if not tok:
                            gh_error = "No GitHub token configured in mycliper/.github_cloud_config.json."
                        else:
                            raw_runs = cloud_runner._list_recent_runs(repo, "cloud_clipper.yml", tok, per_page=15)
                            need_jobs: list[int] = []
                            for idx_r, r in enumerate(raw_runs):
                                rid_r = int(r.get("id", 0) or 0)
                                st_r = str(r.get("status") or "")
                                if st_r != "in_progress" and rid_r in run_job_snapshot:
                                    continue
                                if st_r == "in_progress" or (st_r == "completed" and idx_r < 10):
                                    need_jobs.append(rid_r)

                            fetched_jobs: dict[int, list[dict[str, Any]]] = {}
                            if need_jobs:
                                def _fetch_jobs(target_rid: int) -> tuple[int, list[dict[str, Any]]]:
                                    raw = cloud_runner._gh_request(
                                        f"https://api.github.com/repos/{repo}/actions/runs/{target_rid}/jobs",
                                        tok,
                                    )
                                    return target_rid, (json.loads(raw.decode("utf-8")).get("jobs") or [])

                                with concurrent.futures.ThreadPoolExecutor(max_workers=min(4, len(need_jobs))) as pool:
                                    futs = [pool.submit(_fetch_jobs, target_rid) for target_rid in need_jobs]
                                    for fut in concurrent.futures.as_completed(futs):
                                        try:
                                            t_rid, j_list = fut.result()
                                            fetched_jobs[t_rid] = j_list
                                        except Exception:
                                            pass

                            new_completed_cache: dict[int, dict[str, Any]] = {}
                            for r in raw_runs:
                                rid = int(r.get("id", 0) or 0)
                                status = str(r.get("status") or "")
                                conclusion = str(r.get("conclusion") or "")
                                step_name = ""
                                step_started_at = ""
                                steps_done = 0
                                steps_total = 0
                                job_name = ""
                                channel_from_job = ""
                                failed_step = ""
                                cached_j = run_job_snapshot.get(rid)
                                if status != "in_progress" and cached_j:
                                    job_name = cached_j.get("job_name", "")
                                    channel_from_job = cached_j.get("channel_id", "")
                                    steps_done = int(cached_j.get("steps_done") or 0)
                                    steps_total = int(cached_j.get("steps_total") or 0)
                                    failed_step = cached_j.get("failed_step", "")
                                elif rid in fetched_jobs:
                                    jobs = fetched_jobs[rid]
                                    if jobs:
                                        job_name = str(jobs[0].get("name") or "")
                                        m_ch = re.search(r"\(([^/\s)]+)", job_name)
                                        if m_ch:
                                            channel_from_job = m_ch.group(1).strip()
                                        steps = jobs[0].get("steps") or []
                                        steps_total = len(steps)
                                        for s in steps:
                                            if s.get("status") == "completed":
                                                steps_done += 1
                                            elif s.get("status") == "in_progress" and not step_name:
                                                step_name = str(s.get("name") or "")
                                                step_started_at = str(s.get("started_at") or "")
                                            if s.get("conclusion") == "failure" and not failed_step:
                                                failed_step = str(s.get("name") or "")
                                        if status == "completed":
                                            new_completed_cache[rid] = {
                                                "job_name": job_name,
                                                "channel_id": channel_from_job,
                                                "steps_done": steps_done,
                                                "steps_total": steps_total,
                                                "failed_step": failed_step,
                                            }
                                runs_out.append({
                                    "id": rid,
                                    "status": status,
                                    "conclusion": conclusion,
                                    "display_title": str(r.get("display_title") or r.get("name") or f"Run #{rid}"),
                                    "job_name": job_name,
                                    "channel_id": channel_from_job,
                                    "video_title": "",
                                    "video_id": "",
                                    "attempt": 0,
                                    "max_retries": 3,
                                    "error_summary": (f"Failed step: {failed_step}" if failed_step else ""),
                                    "yt_auth_issue": False,
                                    "html_url": str(r.get("html_url") or f"https://github.com/{repo}/actions/runs/{rid}"),
                                    "created_at": str(r.get("created_at") or ""),
                                    "updated_at": str(r.get("updated_at") or ""),
                                    "step_name": step_name,
                                    "step_started_at": step_started_at,
                                    "steps_done": steps_done,
                                    "steps_total": steps_total,
                                })
                            if new_completed_cache:
                                with _GH_CACHE_LOCK:
                                    run_job_cache.update(new_completed_cache)
                                    if len(run_job_cache) > 200:
                                        for old_rid in sorted(run_job_cache)[:-200]:
                                            run_job_cache.pop(old_rid, None)
                    except Exception as exc:
                        gh_error = str(exc)
                    with _GH_CACHE_LOCK:
                        setattr(self.server, cache_attr, {"ts": now_ts, "runs": runs_out, "repo": repo, "error": gh_error})

                # Enrich runs_out with local metadata (video title, channel, attempt, crisp failure reason)
                for r in runs_out:
                    meta = run_meta_map.get(int(r["id"]))
                    if meta:
                        if meta.get("video_title"):
                            r["video_title"] = str(meta["video_title"])
                        if meta.get("channel_id"):
                            r["channel_id"] = str(meta["channel_id"])
                        if meta.get("video_id"):
                            r["video_id"] = str(meta["video_id"])
                        if meta.get("attempt"):
                            r["attempt"] = int(meta["attempt"])
                        if meta.get("max_retries"):
                            r["max_retries"] = int(meta["max_retries"])
                        if meta.get("error_summary"):
                            r["error_summary"] = str(meta["error_summary"])
                        if meta.get("yt_auth_issue"):
                            r["yt_auth_issue"] = True
                        if meta.get("extracted"):
                            r["extracted"] = int(meta["extracted"])

                # Attach per-video live progress from local downloads and matching GitHub Actions runs
                dl_by_rid = {int(d["run_id"]): d for d in local_downloads}
                for v in video_rows:
                    if v["status"] == "clipped":
                        continue
                    v_title_norm = re.sub(r"\s+", " ", str(v["title"] or "").lower()).strip()
                    v_id = str(v.get("video_id") or "")
                    matched_run = None
                    # First pass: exact video_id or title match (prefer latest run matching this channel)
                    for r in runs_out:
                        r_ch = str(r.get("channel_id") or "")
                        if pid and r_ch and r_ch != pid:
                            continue
                        r_vid_id = str(r.get("video_id") or "")
                        r_vt = re.sub(r"\s+", " ", str(r.get("video_title") or "").lower()).strip()
                        r_dt = re.sub(r"\s+", " ", str(r.get("display_title") or "").lower()).strip()
                        if v_id and r_vid_id and v_id == r_vid_id:
                            matched_run = r
                            break
                        if v_title_norm and r_vt and (v_title_norm[:18] in r_vt or r_vt[:18] in v_title_norm):
                            matched_run = r
                            break
                        if v_title_norm and r_dt and r_dt != "cloud clipper (fast internet)" and (v_title_norm[:18] in r_dt or r_dt[:18] in v_title_norm):
                            matched_run = r
                            break
                    if not matched_run and len(video_rows) == 1 and local_downloads:
                        rid_only = int(local_downloads[0]["run_id"])
                        matched_run = next((r for r in runs_out if int(r.get("id") or 0) == rid_only), None)
                    dl_info = dl_by_rid.get(int(matched_run["id"])) if matched_run else None
                    if not dl_info and len(video_rows) == 1 and local_downloads:
                        dl_info = local_downloads[0]

                    if dl_info:
                        if v["status"] not in ("clipping", "running", "error", "clipped"):
                            summary["left"] = max(0, summary["left"] - 1)
                        elif v["status"] in ("clipping", "running"):
                            summary["clipping"] = max(0, summary["clipping"] - 1)
                        summary["downloading"] += 1
                        v["status"] = "downloading" if dl_info.get("status") != "extracting" else "extracting"
                        v["run_id"] = int(dl_info["run_id"])
                        v["progress_pct"] = float(dl_info["percent"])
                        v["dl_done_mb"] = float(dl_info["downloaded_mb"])
                        v["dl_total_mb"] = float(dl_info["total_mb"])
                        v["dl_speed"] = str(dl_info.get("speed_str") or "")
                        v["dl_eta"] = str(dl_info.get("eta") or "")
                        v["dl_connections"] = int(dl_info.get("connections") or 8)
                        tot_mb_s = f"{v['dl_total_mb']:.1f} MB" if v["dl_total_mb"] > 0 else "?"
                        parts = [f"{v['progress_pct']:.1f}%", f"{v['dl_done_mb']:.1f} / {tot_mb_s}"]
                        if v["dl_speed"]:
                            parts.append(v["dl_speed"])
                        if v["dl_eta"]:
                            parts.append(f"ETA {v['dl_eta']}")
                        v["progress_label"] = " • ".join(parts)
                    elif matched_run:
                        v["run_id"] = int(matched_run["id"])
                        v["attempt"] = int(matched_run.get("attempt") or 0)
                        v["max_retries"] = int(matched_run.get("max_retries") or 3)
                        st_r = str(matched_run.get("status") or "")
                        conc_r = str(matched_run.get("conclusion") or "")
                        s_done = int(matched_run.get("steps_done") or 0)
                        s_tot = int(matched_run.get("steps_total") or 0)
                        s_name = str(matched_run.get("step_name") or "")
                        v["step_name"] = s_name
                        v["steps_done"] = s_done
                        v["steps_total"] = s_tot
                        att_txt = f"Attempt {v['attempt']}/{v['max_retries']} • " if v["attempt"] else ""
                        if st_r == "completed" and conc_r == "success":
                            ext_n = int(matched_run.get("extracted") or 0)
                            if ext_n > 0:
                                if v["status"] == "error":
                                    summary["error"] = max(0, summary["error"] - 1)
                                elif v["status"] in ("clipping", "running"):
                                    summary["clipping"] = max(0, summary["clipping"] - 1)
                                elif v["status"] != "clipped":
                                    summary["left"] = max(0, summary["left"] - 1)
                                summary["done"] += 1
                                v["status"] = "clipped"
                                v["progress_pct"] = 100.0
                                v["progress_label"] = f"100% — Done (Extracted {ext_n} file(s))"
                                v["error_summary"] = ""
                            else:
                                if v["status"] == "error":
                                    summary["error"] = max(0, summary["error"] - 1)
                                    summary["downloading"] += 1
                                    v["status"] = "downloading"
                                v["progress_pct"] = 90.0
                                v["progress_label"] = f"90% — {att_txt}Cloud done, waiting for download"
                        elif st_r == "in_progress":
                            if v["status"] == "error":
                                summary["error"] = max(0, summary["error"] - 1)
                                summary["clipping"] += 1
                            elif v["status"] not in ("clipping", "running", "clipped"):
                                summary["left"] = max(0, summary["left"] - 1)
                                summary["clipping"] += 1
                            v["status"] = "clipping"
                            elapsed_txt = ""
                            elapsed_s = 0.0
                            s_start = str(matched_run.get("step_started_at") or matched_run.get("created_at") or "")
                            if s_start:
                                try:
                                    from datetime import datetime as _dt, timezone as _tz
                                    dt_s = _dt.fromisoformat(s_start.replace("Z", "+00:00"))
                                    elapsed_s = max(0.0, (_dt.now(_tz.utc) - dt_s).total_seconds())
                                    em, es = divmod(int(elapsed_s), 60)
                                    elapsed_txt = f" • running {em}m {es:02d}s" if em > 0 else f" • running {es}s"
                                except Exception:
                                    pass
                            base_pct = (s_done / s_tot) * 85 if s_tot > 0 else 25.0
                            # Smoothly advance during the long headless clip step (~18m typical) so UI never looks frozen
                            if "headless clipper" in s_name.lower() and s_tot > 0:
                                step_span = (1.0 / s_tot) * 85 * 3.2
                                pct_r = min(84.0, round(base_pct + min(1.0, elapsed_s / (18 * 60)) * step_span, 1))
                            else:
                                pct_r = round(base_pct, 1)
                            v["progress_pct"] = pct_r
                            v["elapsed_s"] = int(elapsed_s)
                            step_txt = f"Step {s_done + 1}/{s_tot}" if s_tot > 0 else "Running"
                            v["progress_label"] = f"{pct_r:.0f}% — {att_txt}{step_txt}{elapsed_txt}" + (f": {s_name}" if s_name else "")
                        elif st_r == "queued":
                            if v["status"] not in ("clipping", "running", "error", "clipped"):
                                summary["left"] = max(0, summary["left"] - 1)
                                summary["clipping"] += 1
                            v["status"] = "queued"
                            v["progress_pct"] = 5.0
                            v["progress_label"] = f"5% — {att_txt}Queued on GitHub"
                        elif st_r == "completed" and conc_r in ("failure", "cancelled", "timed_out"):
                            if v["status"] not in ("error", "clipped"):
                                if v["status"] in ("clipping", "running"):
                                    summary["clipping"] = max(0, summary["clipping"] - 1)
                                else:
                                    summary["left"] = max(0, summary["left"] - 1)
                                summary["error"] += 1
                            v["status"] = "error"
                            v["error_summary"] = str(matched_run.get("error_summary") or f"Run ended: {conc_r}")
                            v["progress_pct"] = 0.0
                            v["progress_label"] = f"{att_txt}{v['error_summary']}"

                if summary["total"] > 0:
                    summary["overall_progress_pct"] = int(
                        round(sum(float(v.get("progress_pct") or 0.0) for v in video_rows) / summary["total"])
                    )
                    if summary["done"] == 0 and summary["overall_progress_pct"] > 0:
                        summary["percent_done"] = summary["overall_progress_pct"]

                gh_active = sum(1 for r in runs_out if r.get("status") in ("queued", "in_progress"))
                # Live shared YouTube cookie status (same cookies.txt + Chrome profile as MyCliper)
                cookies_info: dict[str, Any] = {
                    "exists": False,
                    "size_bytes": 0,
                    "has_login_info": False,
                    "synced_to_github": False,
                    "updated_at": 0.0,
                    "login_window_open": False,
                }
                try:
                    import hashlib as _hl
                    c_path = mycliper_dir / "cookies.txt"
                    if c_path.exists():
                        raw_c = c_path.read_text(encoding="utf-8", errors="ignore")
                        cookies_info["exists"] = True
                        cookies_info["size_bytes"] = c_path.stat().st_size
                        cookies_info["updated_at"] = c_path.stat().st_mtime
                        has_li = any(
                            ("LOGIN_INFO" in ln or "SAPISID" in ln)
                            for ln in raw_c.splitlines()
                            if ln.strip() and not ln.lstrip().startswith("#")
                        )
                        cookies_info["has_login_info"] = has_li
                        cur_h = _hl.sha256(raw_c.encode("utf-8")).hexdigest() if raw_c.strip() else ""
                        cfg_p = mycliper_dir / ".github_cloud_config.json"
                        if cfg_p.exists() and cur_h:
                            cc_doc = json.loads(cfg_p.read_text(encoding="utf-8"))
                            cookies_info["synced_to_github"] = (cur_h == str(cc_doc.get("last_cookies_hash") or ""))
                    sess_p = mycliper_dir / ".yt_login_session.json"
                    if sess_p.exists():
                        sess = json.loads(sess_p.read_text(encoding="utf-8"))
                        s_pid = int(sess.get("pid") or 0)
                        if s_pid > 0:
                            try:
                                os.kill(s_pid, 0)
                                cookies_info["login_window_open"] = True
                            except OSError:
                                sess_p.unlink(missing_ok=True)
                except Exception:
                    pass
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "repo": repo,
                        "gh_error": gh_error,
                        "gh_active_runs": gh_active,
                        "cookies": cookies_info,
                        "local_downloads": local_downloads,
                        "summary": summary,
                        "videos": video_rows,
                        "runs": runs_out,
                    },
                )
            except Exception as exc:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})
            return

        if parsed.path == "/api/idea/transcript":
            try:
                qs = parse_qs(parsed.query)
                pid = str((qs.get("profile_id") or [""])[0]).strip()
                vid = str((qs.get("video_id") or [""])[0]).strip()
                if not pid or not vid:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "profile_id and video_id are required"})
                    return
                res = get_item_transcript(pid, vid)
                self._send_json(HTTPStatus.OK, {"ok": True, **res})
            except Exception as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            return

        if parsed.path == "/api/idea/prompt_pack":
            try:
                qs = parse_qs(parsed.query)
                pid = str((qs.get("profile_id") or [""])[0]).strip()
                vid = str((qs.get("video_id") or [""])[0]).strip()
                if not pid or not vid:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "profile_id and video_id are required"})
                    return
                cfg = load_idea_config()
                pcfg = cfg.get("profiles", {}).get(pid)
                if not pcfg:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Unknown idea profile '{pid}'"})
                    return
                pdata = load_profile_data(pid)
                item = pdata.get("items", {}).get(vid)
                if not item:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Video '{vid}' not found"})
                    return
                if not item.get("transcript_text"):
                    tr = get_item_transcript(pid, vid)
                    item["transcript_text"] = tr.get("transcript_text", "")
                prompt_text, transcript_block = build_gemini_payload(item, str(pcfg.get("custom_prompt") or ""))
                full_pack = f"{prompt_text}\n\n---\n{transcript_block}"
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "prompt_text": prompt_text,
                        "transcript_block": transcript_block,
                        "full_pack": full_pack,
                    },
                )
            except Exception as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            return

        if parsed.path == "/api/news/pack":
            try:
                qs = parse_qs(parsed.query)
                pid = str((qs.get("profile_id") or [""])[0]).strip()
                fmt = str((qs.get("format") or ["json"])[0]).strip().lower()
                if not pid:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "profile_id is required"})
                    return
                ndata = load_news_data(pid)
                pack_text = str(ndata.get("last_pack_text") or "")
                if fmt == "txt":
                    body = pack_text.encode("utf-8")
                    self.send_response(HTTPStatus.OK)
                    self.send_header("Content-Type", "text/plain; charset=utf-8")
                    self.send_header("Content-Disposition", f'attachment; filename="{pid}_news_pack.txt"')
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "profile_id": pid,
                        "pack_text": pack_text,
                        "export_path": ndata.get("last_export_path", ""),
                    },
                )
            except Exception as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            return

        if parsed.path in ("/fan", "/fan.html"):
            fan_file = UI_DIR / "fan.html"
            if not fan_file.exists():
                self.send_error(HTTPStatus.NOT_FOUND, "ui/fan.html not found")
                return
            body = fan_file.read_bytes()
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        if parsed.path == "/api/fan/status":
            try:
                repo_root = BASE_DIR.parent.parent
                fan_dir = repo_root / "fan_editor"
                niches_path = fan_dir / "config" / "niches.json"
                catalog_path = fan_dir / "data" / "catalog.json"
                niches_file = json.loads(niches_path.read_text(encoding="utf-8")) if niches_path.exists() else {"defaults": {}, "niches": []}
                catalog = json.loads(catalog_path.read_text(encoding="utf-8")) if catalog_path.exists() else {"stats": {}, "clips": []}

                mycliper_dir = repo_root / "mycliper"
                has_cookies = (mycliper_dir / "cookies.txt").exists()
                repo = "dostoevskydmitrycyka/one-line-clipper"
                tok = ""
                recent_runs: list[dict[str, Any]] = []
                runs_error = ""
                try:
                    if str(mycliper_dir) not in sys.path:
                        sys.path.insert(0, str(mycliper_dir))
                    import cloud_runner
                    ccfg = cloud_runner.load_cloud_config()
                    repo = str(ccfg.get("repo") or repo)
                    tok = os.environ.get("GITHUB_TOKEN", "").strip() or str(ccfg.get("github_token", "")).strip()
                    if tok:
                        for wf_repo, wf_file in (
                            (repo, "sigma_fan_clipper.yml"),
                            ("dostoevskydmitrycyka/sigma-edits", "sigma-clipper.yml"),
                        ):
                            try:
                                raw_runs = cloud_runner._list_recent_runs(wf_repo, wf_file, tok, per_page=5)
                                for r in raw_runs:
                                    recent_runs.append(
                                        {
                                            "id": r.get("id"),
                                            "run_number": r.get("run_number"),
                                            "repo": wf_repo,
                                            "workflow": wf_file,
                                            "name": r.get("name"),
                                            "display_title": r.get("display_title"),
                                            "status": r.get("status"),
                                            "conclusion": r.get("conclusion"),
                                            "created_at": r.get("created_at"),
                                            "html_url": r.get("html_url"),
                                        }
                                    )
                            except Exception:
                                pass
                        recent_runs.sort(key=lambda x: str(x.get("created_at") or ""), reverse=True)
                        recent_runs = recent_runs[:10]
                except Exception as exc:
                    runs_error = str(exc)

                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "repo": repo,
                        "has_gh_token": bool(tok),
                        "has_cookies_file": has_cookies,
                        "niches_file": niches_file,
                        "catalog": catalog,
                        "recent_runs": recent_runs,
                        "runs_error": runs_error,
                    },
                )
            except Exception as exc:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"ok": False, "error": str(exc)})
            return

        if parsed.path in ("/multi", "/multi.html"):
            multi_file = UI_DIR / "multi.html"
            if not multi_file.exists():
                self.send_error(HTTPStatus.NOT_FOUND, "ui/multi.html not found")
                return
            body = multi_file.read_bytes()
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        if parsed.path == "/api/multi/summary":
            try:
                import niche_manager
                self._send_json(HTTPStatus.OK, niche_manager.build_summary())
            except Exception as exc:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})
            return

        if parsed.path == "/api/multi/accounts":
            try:
                yt_cfg = load_config()
                meta_cfg = load_meta_config()
                previews = {
                    (str(p.get("bot") or ""), str(p.get("profile_id") or "")): p
                    for p in list_live_previews()
                }
                yt_list = []
                for cid, ccfg in (yt_cfg.get("channels") or {}).items():
                    pdir = Path(str(ccfg.get("profile_dir") or "")).expanduser()
                    pv = previews.get(("yt", cid)) or {}
                    yt_list.append({
                        "id": cid,
                        "name": str(ccfg.get("name") or cid),
                        "profile_dir": str(pdir),
                        "profile_exists": pdir.exists() and (pdir / "Default").exists(),
                        "live_cdp": bool(pv.get("live_cdp")),
                        "chrome_open": bool(pv.get("chrome_open")),
                        "status": str(pv.get("status") or ""),
                    })
                meta_list = []
                for aid, acfg in (meta_cfg.get("accounts") or {}).items():
                    pdir = Path(str(acfg.get("profile_dir") or "")).expanduser()
                    pv = previews.get(("meta", aid)) or {}
                    meta_list.append({
                        "id": aid,
                        "name": str(acfg.get("name") or aid),
                        "profile_dir": str(pdir),
                        "profile_exists": pdir.exists() and (pdir / "Default").exists(),
                        "live_cdp": bool(pv.get("live_cdp")),
                        "chrome_open": bool(pv.get("chrome_open")),
                        "status": str(pv.get("status") or ""),
                    })
                active_live = [
                    {
                        "bot": p.get("bot"),
                        "profile_id": p.get("profile_id"),
                        "label": p.get("label") or p.get("profile_id"),
                        "url": p.get("url") or "",
                        "mode": p.get("mode") or "",
                        "status": p.get("status") or "",
                    }
                    for p in list_live_previews()
                    if p.get("live_cdp")
                ]
                self._send_json(HTTPStatus.OK, {"ok": True, "youtube": yt_list, "meta": meta_list, "live_boxes": active_live})
            except Exception as exc:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})
            return

        if parsed.path == "/api/multi/matrix":
            try:
                import niche_manager
                self._send_json(HTTPStatus.OK, niche_manager.load_matrix())
            except Exception as exc:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})
            return

        if parsed.path == "/api/multi/errors":
            try:
                import niche_manager
                self._send_json(HTTPStatus.OK, {"ok": True, "errors": niche_manager.list_all_errors()})
            except Exception as exc:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})
            return

        if parsed.path == "/api/multi/logs":
            try:
                log_path = BASE_DIR / "logs" / "multi_platform_last_run.log"
                if not log_path.exists():
                    self._send_json(HTTPStatus.OK, {"ok": True, "lines": [], "text": ""})
                    return
                text = log_path.read_text(encoding="utf-8", errors="replace")
                lines = text.splitlines()[-250:]
                self._send_json(HTTPStatus.OK, {"ok": True, "lines": lines, "text": "\n".join(lines)})
            except Exception as exc:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})
            return

        if parsed.path in ("/", "/index.html"):
            index_file = UI_DIR / "index.html"
            if not index_file.exists():
                self.send_error(HTTPStatus.NOT_FOUND, "ui/index.html not found")
                return
            st = index_file.stat()
            etag = f'"{st.st_mtime_ns:x}-{st.st_size:x}"'
            if (self.headers.get("If-None-Match") or "").strip() == etag:
                self.send_response(HTTPStatus.NOT_MODIFIED)
                self.send_header("ETag", etag)
                self.end_headers()
                return
            raw_content = index_file.read_bytes()
            use_gzip = self._accepts_gzip()
            content = gzip.compress(raw_content, compresslevel=5) if use_gzip else raw_content
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("ETag", etag)
            self.send_header("Cache-Control", "no-cache")
            if use_gzip:
                self.send_header("Content-Encoding", "gzip")
                self.send_header("Vary", "Accept-Encoding")
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)
            return

        self.send_error(HTTPStatus.NOT_FOUND, "Not found")

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        try:
            data = self._read_json_body()

            if parsed.path == "/api/fan/sync-cookies":
                repo_root = BASE_DIR.parent.parent
                mycliper_dir = repo_root / "mycliper"
                if str(mycliper_dir) not in sys.path:
                    sys.path.insert(0, str(mycliper_dir))
                import cloud_runner
                ccfg = cloud_runner.load_cloud_config()
                ok = bool(cloud_runner.sync_cookies_to_github(ccfg, force=True))
                self._send_json(
                    HTTPStatus.OK if ok else HTTPStatus.BAD_REQUEST,
                    {
                        "ok": ok,
                        "message": (
                            "Synced YT_COOKIES_TXT secret to BOTH one-line-clipper and sigma-edits!"
                            if ok
                            else "Cookie sync partially failed — check MyCliper cookies.txt, PyNaCl, and GitHub token."
                        ),
                    },
                )
                return

            if parsed.path == "/api/fan/run":
                repo_root = BASE_DIR.parent.parent
                mycliper_dir = repo_root / "mycliper"
                if str(mycliper_dir) not in sys.path:
                    sys.path.insert(0, str(mycliper_dir))
                import cloud_runner
                ccfg = cloud_runner.load_cloud_config()
                target_choice = str(data.get("target_repo") or "one-line-clipper").strip()
                if target_choice == "sigma-edits":
                    repo = "dostoevskydmitrycyka/sigma-edits"
                    wf_file = "sigma-clipper.yml"
                else:
                    repo = str(ccfg.get("repo") or "dostoevskydmitrycyka/one-line-clipper")
                    wf_file = "sigma_fan_clipper.yml"
                tok = os.environ.get("GITHUB_TOKEN", "").strip() or str(ccfg.get("github_token", "")).strip()
                if not tok:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "message": "No GitHub token in mycliper/.github_cloud_config.json."})
                    return
                inputs = {
                    "niche": str(data.get("niche") or "alakh-sir-aura"),
                    "count": str(data.get("count") or "1"),
                    "custom_urls": str(data.get("custom_urls") or ""),
                    "watermark": str(data.get("watermark") or ""),
                    "sticker": str(data.get("sticker") or ""),
                    "music": str(data.get("music") or ""),
                }
                cloud_runner._gh_request(
                    f"https://api.github.com/repos/{repo}/actions/workflows/{wf_file}/dispatches",
                    tok,
                    method="POST",
                    body={"ref": "main", "inputs": inputs},
                )
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "message": f"Dispatched {wf_file} on {repo} (uses shared YT_COOKIES_TXT secret)!",
                    },
                )
                return

            if parsed.path == "/api/fan/niches":
                repo_root = BASE_DIR.parent.parent
                niches_path = repo_root / "fan_editor" / "config" / "niches.json"
                if not isinstance(data.get("niches"), list):
                    self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": "Invalid niches payload."})
                    return
                niches_path.parent.mkdir(parents=True, exist_ok=True)
                niches_path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "message": "Saved fan_editor/config/niches.json locally. Commit & push (or edit on Vercel) so GitHub Actions picks it up.",
                    },
                )
                return

            if parsed.path == "/api/multi/niche":
                import niche_manager
                niche = niche_manager.upsert_niche(data)
                self._send_json(HTTPStatus.OK, {"ok": True, "niche": niche})
                return

            if parsed.path == "/api/multi/niche/delete":
                import niche_manager
                nid = str(data.get("id", "")).strip()
                ok = niche_manager.delete_niche(nid)
                self._send_json(HTTPStatus.OK, {"ok": ok})
                return

            if parsed.path == "/api/multi/niche/toggle-platform":
                import niche_manager
                nid = str(data.get("niche_id", "")).strip()
                pid = str(data.get("platform_id", "")).strip()
                enabled = bool(data.get("enabled", False))
                entry = niche_manager.toggle_platform(nid, pid, enabled)
                self._send_json(HTTPStatus.OK, {"ok": entry is not None, "entry": entry})
                return

            if parsed.path == "/api/multi/bulk-apply":
                import niche_manager
                pid = str(data.get("platform_id", "")).strip()
                fields = data.get("fields") or {}
                only_empty = bool(data.get("only_empty", False))
                enable = data.get("enable") if "enable" in data and data.get("enable") is not None else None
                niche_ids = data.get("niche_ids") or None
                updated = niche_manager.bulk_apply_platform_fields(
                    pid,
                    fields,
                    only_empty=only_empty,
                    enable=enable,
                    niche_ids=niche_ids,
                )
                self._send_json(HTTPStatus.OK, {"ok": True, "updated": updated})
                return

            if parsed.path == "/api/multi/settings":
                import niche_manager
                updated = niche_manager.update_global_settings(data)
                self._send_json(HTTPStatus.OK, {"ok": True, "settings": updated})
                return

            if parsed.path == "/api/multi/ledger/clear-error":
                import niche_manager
                ok = niche_manager.clear_ledger_error(
                    str(data.get("niche_id", "")).strip(),
                    str(data.get("clip", "")).strip(),
                    str(data.get("platform", "")).strip(),
                )
                self._send_json(HTTPStatus.OK, {"ok": ok})
                return

            if parsed.path == "/api/multi/stop":
                import niche_manager
                import signal
                prog = niche_manager.load_progress()
                pid = int(prog.get("pid") or 0)
                stopped = False
                if pid > 0 and prog.get("running"):
                    try:
                        os.kill(pid, signal.SIGTERM)
                        stopped = True
                    except ProcessLookupError:
                        stopped = False
                prog["running"] = False
                prog["stopped_at"] = datetime.now().isoformat(timespec="seconds")
                niche_manager.write_progress(prog)
                self._send_json(HTTPStatus.OK, {"ok": True, "stopped": stopped, "pid": pid})
                return

            if parsed.path == "/api/multi/bulk-create":
                import niche_manager
                created = niche_manager.bulk_create_niches(
                    count=int(data.get("count", 50) or 50),
                    prefix=str(data.get("prefix", "Niche") or "Niche"),
                    base_folder=str(data.get("base_folder", "") or ""),
                    enable_platforms=data.get("enable_platforms") or None,
                )
                self._send_json(HTTPStatus.OK, {"ok": True, "created": created, "count": len(created)})
                return

            if parsed.path == "/api/multi/run":
                cmd = [sys.executable, str(BASE_DIR / "multi_platform_orchestrator.py")]
                if data.get("niche"):
                    cmd += ["--niche", str(data["niche"])]
                if data.get("platforms"):
                    cmd += ["--platforms", str(data["platforms"])]
                if data.get("retry_failed"):
                    cmd.append("--retry-failed")
                if data.get("dry_run"):
                    cmd.append("--dry-run")
                if data.get("max_clips"):
                    cmd += ["--max-clips", str(int(data["max_clips"]))]
                log_path = BASE_DIR / "logs" / "multi_platform_last_run.log"
                log_path.parent.mkdir(parents=True, exist_ok=True)
                log_fh = log_path.open("w", encoding="utf-8")
                proc = subprocess.Popen(cmd, cwd=str(BASE_DIR), stdout=log_fh, stderr=subprocess.STDOUT)
                self._send_json(HTTPStatus.OK, {"ok": True, "pid": proc.pid, "log_path": str(log_path)})
                return

            if parsed.path == "/api/multi/create-account":
                import niche_manager
                platform_id = str(data.get("platform_id") or "").strip().lower()
                niche_id = str(data.get("niche_id") or "").strip()
                raw_id = str(data.get("account_id") or data.get("name") or "").strip()
                display_name = str(data.get("name") or raw_id).strip()
                acct_id = re.sub(r"[^a-zA-Z0-9_-]+", "_", raw_id.lower()).strip("_")
                if not acct_id:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": "Account name or ID is required."})
                    return
                matrix = niche_manager.load_matrix()
                ncfg = (matrix.get("niches") or {}).get(niche_id) or {}
                video_folder = str(data.get("video_folder") or ncfg.get("video_folder") or "").strip()
                default_desc = str(data.get("default_description") or ncfg.get("default_description") or "").strip()
                profile_dir = str((BASE_DIR / "profiles" / acct_id).resolve())
                Path(profile_dir).mkdir(parents=True, exist_ok=True)

                if platform_id == "youtube":
                    yt_cfg = load_config()
                    channels = yt_cfg.setdefault("channels", {})
                    if acct_id not in channels:
                        channels[acct_id] = {
                            "name": display_name or acct_id,
                            "video_folder": video_folder or str((BASE_DIR / "videos" / acct_id).resolve()),
                            "thumbnail_folder": "",
                            "profile_dir": profile_dir,
                            "quantity_per_run": int(ncfg.get("max_clips_per_run") or 15),
                            "schedule_time": "18:00",
                            "visibility": "schedule",
                            "publish_start_date": datetime.now().strftime("%Y-%m-%d"),
                            "publish_slots": ["15:00", "18:00"],
                            "schedule_slot_index": 0,
                            "made_for_kids": False,
                            "default_description": default_desc,
                            "after_upload": "shared_delete" if video_folder else "delete",
                            "sort_order": str(ncfg.get("sort_order") or "oldest_first"),
                        }
                        save_config(yt_cfg)
                    if niche_id and niche_id in matrix.get("niches", {}):
                        matrix["niches"][niche_id].setdefault("platforms", {}).setdefault("youtube", {})
                        matrix["niches"][niche_id]["platforms"]["youtube"]["channel_id"] = acct_id
                        matrix["niches"][niche_id]["platforms"]["youtube"]["enabled"] = True
                        niche_manager.save_matrix(matrix)
                    self._send_json(HTTPStatus.OK, {"ok": True, "platform_id": "youtube", "account_id": acct_id, "profile_dir": profile_dir, "bot": "yt"})
                    return

                if platform_id == "meta":
                    meta_cfg = load_meta_config()
                    accounts = meta_cfg.setdefault("accounts", {})
                    if acct_id not in accounts:
                        accounts[acct_id] = {
                            "name": display_name or acct_id,
                            "meta_business_url": DEFAULT_META_URL,
                            "video_folder": video_folder or str((BASE_DIR / "videos" / acct_id).resolve()),
                            "thumbnail_folder": "",
                            "image_watch_folder": "",
                            "reel_duration_seconds": 8.0,
                            "delete_source_images": True,
                            "profile_dir": profile_dir,
                            "post_to": str(data.get("post_to") or "both"),
                            "share_to_feed": True,
                            "visibility": "schedule",
                            "publish_start_date": datetime.now().strftime("%Y-%m-%d"),
                            "publish_slots": ["10:00", "13:00", "16:00", "19:00", "22:00"],
                            "schedule_slot_index": 0,
                            "max_days_ahead": 28,
                            "quantity_per_run": int(ncfg.get("max_clips_per_run") or 15),
                            "schedule_time": "18:30",
                            "default_description": default_desc,
                            "after_upload": "shared_delete" if video_folder else "delete",
                            "sort_order": str(ncfg.get("sort_order") or "oldest_first"),
                        }
                        save_meta_config(meta_cfg)
                    if niche_id and niche_id in matrix.get("niches", {}):
                        matrix["niches"][niche_id].setdefault("platforms", {}).setdefault("meta", {})
                        matrix["niches"][niche_id]["platforms"]["meta"]["meta_account_id"] = acct_id
                        matrix["niches"][niche_id]["platforms"]["meta"]["enabled"] = True
                        niche_manager.save_matrix(matrix)
                    self._send_json(HTTPStatus.OK, {"ok": True, "platform_id": "meta", "account_id": acct_id, "profile_dir": profile_dir, "bot": "meta"})
                    return

                self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": f"Unsupported account creation for '{platform_id}'."})
                return

            if parsed.path == "/api/multi/live_login":
                nid = str(data.get("niche_id", "")).strip()
                pid = str(data.get("platform_id", "")).strip().lower()
                acct_id = str(data.get("account_id", "")).strip()
                meta, err = _resolve_multi_target(nid, pid, acct_id)
                if err or not meta:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": err or "Could not resolve profile."})
                    return
                ok, payload = open_live_cdp_login_browser(
                    job_key=meta["job_key"],
                    profile_dir_str=meta["profile_dir"],
                    start_url=meta["start_url"],
                    bot=meta["bot"],
                    profile_id=meta["profile_id"],
                    label=meta["label"],
                    replace=bool(data.get("replace", False)),
                )
                self._send_json(HTTPStatus.OK if ok else HTTPStatus.CONFLICT, payload)
                return

            if parsed.path == "/api/multi/login":
                nid = str(data.get("niche_id", "")).strip()
                pid = str(data.get("platform_id", "")).strip().lower()
                acct_id = str(data.get("account_id", "")).strip()
                meta, err = _resolve_multi_target(nid, pid, acct_id)
                if err or not meta:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": err or "Could not resolve profile."})
                    return
                ok, reason, chrome_pid = open_login_browser(
                    meta["job_key"],
                    meta["profile_dir"],
                    meta["browser_channel"],
                    meta["start_url"],
                    bot=meta["bot"],
                    profile_id=meta["profile_id"],
                    label=meta["label"],
                )
                if not ok and reason in ("focused", "already_open"):
                    self._send_json(HTTPStatus.OK, {
                        "ok": True,
                        "focused": reason == "focused",
                        "chrome_pid": chrome_pid,
                        "bot": meta["bot"],
                        "profile_id": meta["profile_id"],
                        "message": f"Chrome window for {meta['label']} is already open (PID {chrome_pid}).",
                    })
                    return
                if not ok:
                    self._send_json(HTTPStatus.CONFLICT, {"ok": False, "error": f"Profile busy: {reason}"})
                    return
                self._send_json(HTTPStatus.OK, {
                    "ok": True,
                    "niche_id": nid,
                    "platform_id": pid,
                    "bot": meta["bot"],
                    "profile_id": meta["profile_id"],
                    "profile_dir": meta["profile_dir"],
                    "chrome_pid": chrome_pid,
                })
                return

            if parsed.path == "/api/pick-folder":
                current_path = str(data.get("current_path", "")).strip()
                title = str(data.get("title", "Select Folder")).strip() or "Select Folder"
                chosen = pick_folder_dialog(current_path, title)
                self._send_json(HTTPStatus.OK, {"ok": True, "path": chosen})
                return

            if parsed.path == "/api/pick-files":
                current_path = str(data.get("current_path", "")).strip()
                title = str(data.get("title", "Select Viral Video Clips")).strip() or "Select Viral Video Clips"
                files = pick_files_dialog(current_path, title)
                self._send_json(HTTPStatus.OK, {"ok": True, "files": files})
                return

            if parsed.path == "/api/viral/preview":
                files = data.get("files") or []
                first_publish_now = bool(data.get("first_publish_now", True))
                clips_per_day = int(data.get("clips_per_day", 2) or 2)
                slot_times = _parse_slots(data.get("slot_times")) or ["11:30", "21:30"]
                items = compute_viral_schedule(
                    [str(f) for f in files if str(f).strip()],
                    first_publish_now=first_publish_now,
                    clips_per_day=clips_per_day,
                    slot_times=slot_times,
                )
                self._send_json(HTTPStatus.OK, {"ok": True, "items": items})
                return

            if parsed.path == "/api/viral/run":
                files = [str(f).strip() for f in (data.get("files") or []) if str(f).strip()]
                if not files:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Select at least one viral video clip."})
                    return

                existing_files = [f for f in files if Path(f).expanduser().is_file()]
                if not existing_files:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "None of the selected video files exist on disk."})
                    return

                yt_ids = [str(c).strip() for c in (data.get("youtube_channel_ids") or []) if str(c).strip()]
                ig_ids = [str(a).strip() for a in (data.get("instagram_account_ids") or []) if str(a).strip()]
                if not yt_ids and not ig_ids:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Select at least one YouTube channel or Instagram account."})
                    return

                yt_cfg = load_config()
                meta_cfg = load_meta_config()
                for cid in yt_ids:
                    if cid not in yt_cfg.get("channels", {}):
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Unknown YouTube channel '{cid}'."})
                        return
                for aid in ig_ids:
                    if aid not in meta_cfg.get("accounts", {}):
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Unknown Instagram account '{aid}'."})
                        return

                first_publish_now = bool(data.get("first_publish_now", True))
                clips_per_day = int(data.get("clips_per_day", 2) or 2)
                slot_times = _parse_slots(data.get("slot_times")) or ["11:30", "21:30"]
                schedule_items = compute_viral_schedule(
                    existing_files,
                    first_publish_now=first_publish_now,
                    clips_per_day=clips_per_day,
                    slot_times=slot_times,
                )

                manifest_id = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
                targets = [f"youtube:{cid}" for cid in yt_ids] + [f"instagram:{aid}" for aid in ig_ids]
                manifest_path = LOG_DIR / f"viral_manifest_{manifest_id}.json"
                LOG_DIR.mkdir(parents=True, exist_ok=True)
                with manifest_path.open("w", encoding="utf-8") as f:
                    json.dump(
                        {
                            "manifest_id": manifest_id,
                            "created_at": datetime.now().isoformat(timespec="seconds"),
                            "targets": targets,
                            "items": schedule_items,
                        },
                        f,
                        indent=2,
                    )

                launched: list[str] = []
                skipped: list[str] = []

                for cid in yt_ids:
                    ok, existing = run_background_subprocess(
                        f"youtube:{cid}",
                        f"Viral Upload ({len(schedule_items)} clips)...",
                        "studio_uploader.py",
                        ["--run-now", "--channel", cid, "--viral-manifest", str(manifest_path)],
                        done_message=f"Viral YouTube upload finished ({len(schedule_items)} clips).",
                    )
                    if ok:
                        launched.append(f"YT:{yt_cfg['channels'][cid].get('name', cid)}")
                    else:
                        skipped.append(f"YT {cid}: {existing}")

                for aid in ig_ids:
                    ok, existing = run_background_subprocess(
                        f"instagram:{aid}",
                        f"Viral Reels ({len(schedule_items)} clips)...",
                        "meta_uploader.py",
                        ["--run-now", "--account", aid, "--viral-manifest", str(manifest_path)],
                        done_message=f"Viral Instagram upload finished ({len(schedule_items)} clips).",
                        log_filename="meta_uploader.log",
                    )
                    if ok:
                        launched.append(f"IG:{meta_cfg['accounts'][aid].get('name', aid)}")
                    else:
                        skipped.append(f"IG {aid}: {existing}")

                if not launched:
                    self._send_json(
                        HTTPStatus.CONFLICT,
                        {"error": f"Could not start viral upload — targets busy: {'; '.join(skipped)}"},
                    )
                    return

                msg = f"Started Viral Upload ({len(schedule_items)} clip(s)) for {', '.join(launched)}."
                if skipped:
                    msg += f" Skipped busy: {'; '.join(skipped)}"
                self._send_json(HTTPStatus.OK, {"ok": True, "message": msg, "items": schedule_items})
                return

            if parsed.path == "/api/shared/enable":
                folder = str(data.get("video_folder", "")).strip()
                if not folder:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "video_folder is required"})
                    return
                target = normalize_folder(folder)
                yt_cfg = load_config()
                meta_cfg = load_meta_config()
                updated: list[str] = []

                for cid, cfg in yt_cfg.get("channels", {}).items():
                    vf = str(cfg.get("video_folder", "")).strip()
                    if vf and normalize_folder(vf) == target and cfg.get("after_upload") != "shared_delete":
                        cfg["after_upload"] = "shared_delete"
                        updated.append(f"YouTube:{cfg.get('name', cid)}")

                for aid, cfg in meta_cfg.get("accounts", {}).items():
                    vf = str(cfg.get("video_folder", "")).strip()
                    if vf and normalize_folder(vf) == target and cfg.get("after_upload") != "shared_delete":
                        cfg["after_upload"] = "shared_delete"
                        updated.append(f"Instagram:{cfg.get('name', aid)}")

                save_config(yt_cfg)
                save_meta_config(meta_cfg)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "message": f"Enabled Shared Delete across: {', '.join(updated) or 'all matching profiles'}",
                    },
                )
                return

            if parsed.path == "/api/channel/save":
                cid = str(data["channel_id"]).strip()
                config = load_config()
                if cid not in config["channels"]:
                    config["channels"][cid] = {
                        "name": cid,
                        "video_folder": str(BASE_DIR / "videos" / cid),
                        "thumbnail_folder": "",
                        "profile_dir": str(BASE_DIR / "profiles" / cid),
                        "quantity_per_run": 70,
                        "schedule_time": "18:00",
                        "visibility": "schedule",
                        "publish_start_date": "2026-12-02",
                        "publish_slots": ["15:00", "18:00"],
                        "schedule_slot_index": 0,
                        "made_for_kids": False,
                        "default_description": "",
                        "after_upload": "delete",
                        "sort_order": "oldest_first",
                    }
                cfg = config["channels"][cid]
                for key in (
                    "name",
                    "video_folder",
                    "thumbnail_folder",
                    "profile_dir",
                    "schedule_time",
                    "visibility",
                    "publish_start_date",
                    "after_upload",
                    "default_description",
                    "sort_order",
                    "date_format",
                    "time_format",
                ):
                    if key in data:
                        cfg[key] = str(data[key]).strip()
                if "publish_slots" in data:
                    cfg["publish_slots"] = _parse_slots(data["publish_slots"])
                if "schedule_slot_index" in data:
                    cfg["schedule_slot_index"] = max(0, int(data["schedule_slot_index"]))
                if "quantity_per_run" in data:
                    cfg["quantity_per_run"] = max(1, int(data["quantity_per_run"]))
                if "made_for_kids" in data:
                    cfg["made_for_kids"] = bool(data["made_for_kids"])
                if "headless" in data:
                    cfg["headless"] = bool(data["headless"])
                if "batch_size" in data:
                    config["batch_size"] = max(1, int(data["batch_size"]))

                Path(cfg["video_folder"]).expanduser().mkdir(parents=True, exist_ok=True)
                save_config(config)

                if plist_path_for(cid).exists():
                    install_schedules([cid], config, LOGGER)

                self._send_json(HTTPStatus.OK, {"ok": True, "message": f"Saved YouTube channel {cid}."})
                return

            if parsed.path == "/api/channel/action":
                cid = str(data.get("channel_id", "")).strip()
                action = str(data.get("action", "")).strip()
                config = load_config()

                if action == "run_all":
                    started_any = False
                    for ch_id in config["channels"]:
                        ok, _ = run_background_subprocess(
                            f"youtube:{ch_id}",
                            "Uploading batch...",
                            "studio_uploader.py",
                            ["--run-now", "--channel", ch_id],
                        )
                        started_any = started_any or ok
                    if not started_any:
                        self._send_json(HTTPStatus.CONFLICT, {"error": "All YouTube channels already have active tasks running."})
                        return
                    self._send_json(HTTPStatus.OK, {"ok": True, "message": "Started upload for all YouTube channels."})
                    return

                if cid not in config["channels"]:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Unknown channel '{cid}'"})
                    return

                job_key = f"youtube:{cid}"
                if action == "login":
                    cfg = config["channels"][cid]
                    ok, existing, _ = open_login_browser(
                        job_key,
                        cfg["profile_dir"],
                        config.get("browser_channel", "chrome"),
                        "https://studio.youtube.com",
                    )
                    if not ok:
                        self._send_json(HTTPStatus.CONFLICT, {"error": f"{cid} is busy: {existing}"})
                        return
                    self._send_json(
                        HTTPStatus.OK,
                        {"ok": True, "message": f"Chrome opened for {cid}. Sign in, then close that Chrome window."},
                    )
                elif action == "run_now":
                    ok, existing = run_background_subprocess(
                        job_key,
                        "Uploading...",
                        "studio_uploader.py",
                        ["--run-now", "--channel", cid],
                    )
                    if not ok:
                        self._send_json(HTTPStatus.CONFLICT, {"error": f"{cid} is busy: {existing}"})
                        return
                    self._send_json(HTTPStatus.OK, {"ok": True, "message": f"Started YouTube upload for {cid}."})
                elif action == "dry_run":
                    res = subprocess.run(
                        [sys.executable, str(BASE_DIR / "studio_uploader.py"), "--dry-run", "--channel", cid],
                        cwd=str(BASE_DIR),
                        capture_output=True,
                        text=True,
                        check=False,
                        timeout=30,
                    )
                    self._send_json(
                        HTTPStatus.OK,
                        {"ok": True, "output": (res.stdout + "\n" + res.stderr).strip()},
                    )
                elif action == "install_schedule":
                    install_schedules([cid], config, LOGGER)
                    self._send_json(
                        HTTPStatus.OK,
                        {"ok": True, "message": f"Daily YouTube schedule installed for {cid} at {config['channels'][cid]['schedule_time']}."},
                    )
                elif action == "uninstall_schedule":
                    uninstall_schedules([cid], LOGGER)
                    self._send_json(HTTPStatus.OK, {"ok": True, "message": f"YouTube schedule removed for {cid}."})
                else:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Unknown action '{action}'"})
                return

            if parsed.path == "/api/meta/save":
                aid = str(data["account_id"]).strip()
                config = load_meta_config()
                if aid not in config["accounts"]:
                    config["accounts"][aid] = {
                        "name": aid,
                        "meta_business_url": DEFAULT_META_URL,
                        "video_folder": str(BASE_DIR / "videos" / aid),
                        "thumbnail_folder": "",
                        "image_watch_folder": "",
                        "reel_duration_seconds": 8,
                        "delete_source_images": True,
                        "profile_dir": str(BASE_DIR / "profiles" / aid),
                        "post_to": "instagram",
                        "share_to_feed": True,
                        "visibility": "schedule",
                        "publish_start_date": "2026-12-02",
                        "publish_slots": ["10:00", "13:00", "16:00", "19:00", "22:00"],
                        "schedule_slot_index": 0,
                        "max_days_ahead": 28,
                        "quantity_per_run": 50,
                        "schedule_time": "18:30",
                        "default_description": "",
                        "after_upload": "shared_delete",
                        "sort_order": "oldest_first",
                    }
                cfg = config["accounts"][aid]
                for key in (
                    "name",
                    "meta_business_url",
                    "video_folder",
                    "thumbnail_folder",
                    "image_watch_folder",
                    "profile_dir",
                    "post_to",
                    "visibility",
                    "publish_start_date",
                    "schedule_time",
                    "after_upload",
                    "default_description",
                    "sort_order",
                ):
                    if key in data:
                        cfg[key] = str(data[key]).strip()
                if "reel_duration_seconds" in data:
                    cfg["reel_duration_seconds"] = max(3, min(30, float(data["reel_duration_seconds"])))
                if "delete_source_images" in data:
                    cfg["delete_source_images"] = bool(data["delete_source_images"])
                if "publish_slots" in data:
                    cfg["publish_slots"] = _parse_slots(data["publish_slots"])
                if "schedule_slot_index" in data:
                    cfg["schedule_slot_index"] = max(0, int(data["schedule_slot_index"]))
                if "max_days_ahead" in data:
                    cfg["max_days_ahead"] = max(1, min(29, int(data["max_days_ahead"])))
                if "quantity_per_run" in data:
                    cfg["quantity_per_run"] = max(1, int(data["quantity_per_run"]))
                if "share_to_feed" in data:
                    cfg["share_to_feed"] = bool(data["share_to_feed"])
                if "headless" in data:
                    cfg["headless"] = bool(data["headless"])
                if "batch_size" in data:
                    config["batch_size"] = max(1, int(data["batch_size"]))

                Path(cfg["video_folder"]).expanduser().mkdir(parents=True, exist_ok=True)
                if str(cfg.get("image_watch_folder") or "").strip():
                    Path(cfg["image_watch_folder"]).expanduser().mkdir(parents=True, exist_ok=True)
                save_meta_config(config)

                if meta_plist_path_for(aid).exists():
                    install_meta_schedules([aid], config, LOGGER)

                self._send_json(HTTPStatus.OK, {"ok": True, "message": f"Saved Instagram/Meta account {aid}."})
                return

            if parsed.path == "/api/meta/action":
                aid = str(data.get("account_id", "")).strip()
                action = str(data.get("action", "")).strip()
                config = load_meta_config()

                if action == "run_all":
                    started_any = False
                    for acc_id in config["accounts"]:
                        ok, _ = run_background_subprocess(
                            f"instagram:{acc_id}",
                            "Scheduling Reels...",
                            "meta_uploader.py",
                            ["--run-now", "--account", acc_id],
                        )
                        started_any = started_any or ok
                    if not started_any:
                        self._send_json(HTTPStatus.CONFLICT, {"error": "All Instagram/Meta accounts already have active tasks running."})
                        return
                    self._send_json(HTTPStatus.OK, {"ok": True, "message": "Started Reels scheduling for all Meta accounts."})
                    return

                if aid not in config["accounts"]:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Unknown Meta account '{aid}'"})
                    return

                job_key = f"instagram:{aid}"
                if action == "login":
                    cfg = config["accounts"][aid]
                    ok, existing, _ = open_login_browser(
                        job_key,
                        cfg["profile_dir"],
                        config.get("browser_channel", "chrome"),
                        str(cfg.get("meta_business_url") or DEFAULT_META_URL),
                    )
                    if not ok:
                        self._send_json(HTTPStatus.CONFLICT, {"error": f"{aid} is busy: {existing}"})
                        return
                    self._send_json(
                        HTTPStatus.OK,
                        {"ok": True, "message": f"Chrome opened for {aid}. Sign into Meta Business Suite, then close Chrome."},
                    )
                elif action == "run_now":
                    ok, existing = run_background_subprocess(
                        job_key,
                        "Scheduling Reels...",
                        "meta_uploader.py",
                        ["--run-now", "--account", aid],
                    )
                    if not ok:
                        self._send_json(HTTPStatus.CONFLICT, {"error": f"{aid} is busy: {existing}"})
                        return
                    self._send_json(HTTPStatus.OK, {"ok": True, "message": f"Started Meta Reels upload for {aid}."})
                elif action == "dry_run":
                    res = subprocess.run(
                        [sys.executable, str(BASE_DIR / "meta_uploader.py"), "--dry-run", "--account", aid],
                        cwd=str(BASE_DIR),
                        capture_output=True,
                        text=True,
                        check=False,
                        timeout=30,
                    )
                    self._send_json(
                        HTTPStatus.OK,
                        {"ok": True, "output": (res.stdout + "\n" + res.stderr).strip()},
                    )
                elif action == "install_schedule":
                    install_meta_schedules([aid], config, LOGGER)
                    self._send_json(
                        HTTPStatus.OK,
                        {"ok": True, "message": f"Daily Meta replenish installed for {aid} at {config['accounts'][aid]['schedule_time']}."},
                    )
                elif action == "uninstall_schedule":
                    uninstall_meta_schedules([aid], LOGGER)
                    self._send_json(HTTPStatus.OK, {"ok": True, "message": f"Meta schedule removed for {aid}."})
                elif action == "convert_images":
                    cfg = config["accounts"][aid]
                    watch_folder = str(cfg.get("image_watch_folder") or "").strip()
                    if not watch_folder:
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Set Canva Images Watch Folder first."})
                        return
                    conv_res = convert_images_in_folder(
                        watch_folder,
                        cfg["video_folder"],
                        duration_seconds=float(cfg.get("reel_duration_seconds", 8)),
                        delete_source=bool(cfg.get("delete_source_images", True)),
                        logger=LOGGER,
                    )
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "message": f"Converted {conv_res['converted_count']} image(s) into {float(cfg.get('reel_duration_seconds', 8)):.0f}s Reels MP4s.",
                            **conv_res,
                        },
                    )
                else:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Unknown action '{action}'"})
                return

            if parsed.path == "/api/idea/save":
                pid = str(data["profile_id"]).strip()
                cfg = load_idea_config()
                profiles = cfg.setdefault("profiles", {})
                if pid not in profiles:
                    profiles[pid] = {
                        "name": pid,
                        "niche_notes": "",
                        "profile_dir": str(BASE_DIR / "profiles" / pid),
                        "output_folder": _default_output_folder(pid, str(data.get("name") or pid)),
                        "custom_prompt": "",
                        "gem_url": "",
                        "min_duration_minutes": 23,
                        "max_results_per_run": 24,
                        "scrape_home": True,
                        "scrape_subscriptions": True,
                        "scrape_search": True,
                        "fetch_transcripts": True,
                        "keywords": [],
                    }
                pcfg = profiles[pid]
                for key in ("name", "niche_notes", "profile_dir", "output_folder", "custom_prompt", "gem_url"):
                    if key in data:
                        pcfg[key] = str(data[key]).strip() if key != "custom_prompt" else str(data[key])
                if not str(pcfg.get("output_folder") or "").strip():
                    pcfg["output_folder"] = _default_output_folder(pid, pcfg.get("name", pid))
                if "min_duration_minutes" in data:
                    pcfg["min_duration_minutes"] = max(1, int(data["min_duration_minutes"]))
                if "max_results_per_run" in data:
                    pcfg["max_results_per_run"] = max(1, min(80, int(data["max_results_per_run"])))
                for bool_key in ("scrape_home", "scrape_subscriptions", "scrape_search", "fetch_transcripts", "install_schedule_on_run"):
                    if bool_key in data:
                        pcfg[bool_key] = bool(data[bool_key])
                if "target_youtube_channels" in data and isinstance(data["target_youtube_channels"], list):
                    pcfg["target_youtube_channels"] = [str(x).strip() for x in data["target_youtube_channels"] if str(x).strip()]
                if "target_meta_accounts" in data and isinstance(data["target_meta_accounts"], list):
                    pcfg["target_meta_accounts"] = [str(x).strip() for x in data["target_meta_accounts"] if str(x).strip()]
                if "keywords" in data:
                    pcfg["keywords"] = _parse_keywords(data["keywords"])

                Path(pcfg["profile_dir"]).expanduser().mkdir(parents=True, exist_ok=True)
                Path(pcfg["output_folder"]).expanduser().mkdir(parents=True, exist_ok=True)
                save_idea_config(cfg)
                sync_queues_with_idea_profiles()
                self._send_json(HTTPStatus.OK, {"ok": True, "message": f"Saved channel profile {pcfg.get('name', pid)}."})
                return

            if parsed.path == "/api/idea/delete":
                pid = str(data.get("profile_id", "")).strip()
                cfg = load_idea_config()
                profiles = cfg.get("profiles", {})
                if pid not in profiles:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Unknown idea profile '{pid}'"})
                    return
                if len(profiles) <= 1:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Cannot delete the last remaining channel profile."})
                    return
                removed_name = profiles[pid].get("name", pid)
                profiles.pop(pid, None)
                save_idea_config(cfg)
                delete_channel_queue(pid)
                self._send_json(HTTPStatus.OK, {"ok": True, "message": f"Deleted channel '{removed_name}' and its routed queue."})
                return

            if parsed.path == "/api/github/cancel":
                run_id = int(data.get("run_id") or 0)
                if run_id <= 0:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Valid run_id is required."})
                    return
                try:
                    mycliper_dir = BASE_DIR.parent.parent / "mycliper"
                    if str(mycliper_dir) not in sys.path:
                        sys.path.insert(0, str(mycliper_dir))
                    import cloud_runner
                    ccfg = cloud_runner.load_cloud_config()
                    repo = str(ccfg.get("repo", cloud_runner.DEFAULT_REPO))
                    tok = os.environ.get("GITHUB_TOKEN", "").strip() or str(ccfg.get("github_token", "")).strip()
                    if not tok:
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": "No GitHub token configured."})
                        return
                    cloud_runner._gh_request(
                        f"https://api.github.com/repos/{repo}/actions/runs/{run_id}/cancel",
                        tok,
                        method="POST",
                    )
                    with _GH_CACHE_LOCK:
                        if hasattr(self.server, "_gh_status_cache"):
                            delattr(self.server, "_gh_status_cache")
                    self._send_json(HTTPStatus.OK, {"ok": True, "message": f"Cancel requested for GitHub run #{run_id}."})
                except Exception as exc:
                    self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})
                return

            if parsed.path == "/api/github/retry_video":
                pid = str(data.get("profile_id") or "").strip()
                video_url = str(data.get("video_url") or "").strip()
                if not pid or not video_url:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": "profile_id and video_url are required."})
                    return
                try:
                    cq_path = BASE_DIR / "channel_queues.json"
                    qdoc = read_json_file(cq_path, {})
                    ch_q = (qdoc.get("queues") or {}).get(pid) or {}
                    items = list(ch_q.get("items") or [])
                    target = next((it for it in items if str(it.get("url") or "").strip() == video_url), None)
                    if not target:
                        self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": "Video not found in channel queue."})
                        return
                    out_folder = str(ch_q.get("output_folder") or "").strip()
                    if not out_folder:
                        self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": "Channel output_folder is not configured."})
                        return
                    sub_per_vid = bool(ch_q.get("subfolder_per_video", False))
                    mycliper_dir = BASE_DIR.parent.parent / "mycliper"
                    venv_py = mycliper_dir / ".venv" / "bin" / "python3"
                    py_bin = str(venv_py) if venv_py.exists() else sys.executable
                    log_path = BASE_DIR / "logs" / f"pipeline_{pid}.log"
                    log_path.parent.mkdir(parents=True, exist_ok=True)
                    snippet = (
                        "import json, sys; from pathlib import Path; "
                        f"sys.path.insert(0, {str(mycliper_dir)!r}); "
                        "import cloud_runner as cr; "
                        f"item = json.loads({json.dumps(target)!r}); "
                        f"cr.dispatch_and_collect_cloud_videos([item], Path({out_folder!r}), channel_id={pid!r}, subfolder_per_video={sub_per_vid!r})"
                    )
                    env = os.environ.copy()
                    env["_INSIDE_MYCLIPER_VENV"] = "1"
                    with log_path.open("a", encoding="utf-8") as log_f:
                        subprocess.Popen(
                            [py_bin, "-c", snippet],
                            cwd=str(mycliper_dir),
                            env=env,
                            stdout=log_f,
                            stderr=log_f,
                            stdin=subprocess.DEVNULL,
                            start_new_session=True,
                        )
                    with _GH_CACHE_LOCK:
                        if hasattr(self.server, "_gh_status_cache"):
                            delattr(self.server, "_gh_status_cache")
                    self._send_json(HTTPStatus.OK, {
                        "ok": True,
                        "message": f"Dispatched retry for '{target.get('title') or video_url}' on GitHub Actions!",
                    })
                except Exception as exc:
                    self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"ok": False, "error": str(exc)})
                return

            if parsed.path in ("/api/github/yt_login/start", "/api/github/yt_login/save", "/api/github/push_cookies"):
                mode_map = {
                    "/api/github/yt_login/start": "launch",
                    "/api/github/yt_login/save": "save",
                    "/api/github/push_cookies": "push",
                }
                mode = mode_map[parsed.path]
                try:
                    mycliper_dir = BASE_DIR.parent.parent / "mycliper"
                    venv_py = mycliper_dir / ".venv" / "bin" / "python3"
                    py_bin = str(venv_py) if venv_py.exists() else sys.executable
                    helper = mycliper_dir / "yt_cookie_helper.py"
                    env = os.environ.copy()
                    env["_INSIDE_MYCLIPER_VENV"] = "1"
                    res = subprocess.run(
                        [py_bin, str(helper), mode],
                        cwd=str(mycliper_dir),
                        env=env,
                        capture_output=True,
                        text=True,
                        timeout=60,
                        check=False,
                    )
                    out_lines = [ln.strip() for ln in (res.stdout or "").splitlines() if ln.strip().startswith("{")]
                    if out_lines:
                        payload = json.loads(out_lines[-1])
                    else:
                        err_txt = (res.stderr or res.stdout or "Helper failed").strip()
                        payload = {"ok": False, "error": err_txt[-300:]}
                    code = HTTPStatus.OK if payload.get("ok") else HTTPStatus.BAD_REQUEST
                    self._send_json(code, payload)
                except Exception as exc:
                    self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"ok": False, "error": str(exc)})
                return

            if parsed.path == "/api/idea/queue":
                pid = str(data.get("profile_id", "")).strip()
                action = str(data.get("action", "")).strip()
                cfg = load_idea_config()
                if pid not in cfg.get("profiles", {}):
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Unknown channel profile '{pid}'"})
                    return

                if action == "generate_gemini":
                    vids = data.get("video_ids") or []
                    gem_pid = str(data.get("gemini_profile_id") or "").strip()
                    raw_prov = str(data.get("provider") or "").strip().lower()
                    active_prov = set_default_ai_provider(raw_prov) if raw_prov in ("claude", "gemini") else get_default_ai_provider()
                    prov_label = provider_display_name(active_prov)
                    auto_cloud_clip = bool(data.get("auto_cloud_clip", False))
                    if auto_cloud_clip:
                        cmd_args = ["--profile", pid, "--provider", active_prov, "--cloud-clip"]
                        if isinstance(vids, list) and vids:
                            cmd_args.extend(["--videos", ",".join(str(v).strip() for v in vids if str(v).strip())])
                        if gem_pid:
                            cmd_args.extend(["--gemini-profile", gem_pid])
                        ok, existing = run_in_local_terminal(
                            f"pipeline:{pid}",
                            f"AI Timestamps ({prov_label}) → GitHub Cloud Clipper → Uploader...",
                            "pipeline_runner.py",
                            cmd_args,
                            done_message=f"AI + GitHub Cloud pipeline finished for {cfg['profiles'][pid].get('name', pid)}.",
                            log_filename="pipeline_runner.log",
                        )
                        if not ok:
                            self._send_json(HTTPStatus.CONFLICT, {"error": f"{pid} pipeline is already running: {existing}"})
                            return
                        self._send_json(HTTPStatus.OK, {"ok": True, "provider": active_prov, "message": f"Generating {prov_label} timestamps, then auto-dispatching to GitHub Cloud Clipper!"})
                        return
                    cmd_args = ["--generate", "--profile", pid, "--provider", active_prov]
                    if isinstance(vids, list) and vids:
                        cmd_args.extend(["--videos", ",".join(str(v).strip() for v in vids if str(v).strip())])
                    if gem_pid:
                        cmd_args.extend(["--gemini-profile", gem_pid])
                    ok, existing = run_background_subprocess(
                        f"gemini:{pid}",
                        f"Generating Timestamps in {prov_label}...",
                        "gemini_timestamps.py",
                        cmd_args,
                        done_message=f"{prov_label} timestamp generation finished.",
                        log_filename="gemini_timestamps.log",
                    )
                    if not ok:
                        self._send_json(HTTPStatus.CONFLICT, {"error": f"{pid} {prov_label} job busy: {existing}"})
                        return
                    self._send_json(HTTPStatus.OK, {"ok": True, "provider": active_prov, "message": f"Started {prov_label} Chrome timestamp generation for {cfg['profiles'][pid].get('name', pid)}."})
                    return

                if action == "add_url_and_clip":
                    url = str(data.get("url") or "").strip()
                    title_override = str(data.get("title") or "").strip()
                    ts_text = str(data.get("timestamps") or "").strip()
                    skip_upload = bool(data.get("skip_upload", False))
                    install_sched = bool(data.get("install_schedule", False))
                    raw_prov = str(data.get("provider") or "").strip().lower()
                    active_prov = set_default_ai_provider(raw_prov) if raw_prov in ("claude", "gemini") else get_default_ai_provider()
                    prov_label = provider_display_name(active_prov)

                    if not url or not extract_video_id(url):
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Please paste a valid YouTube video URL or 11-character video ID."})
                        return

                    if ts_text:
                        clean_ts, cnt = extract_clean_timestamp_lines(ts_text)
                        final_ts = clean_ts if clean_ts else ts_text
                        if cnt == 0:
                            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "No valid HH:MM:SS - HH:MM:SS timestamps found."})
                            return
                        vid = extract_video_id(url) or ""
                        upsert_channel_queue_item(
                            profile_id=pid,
                            video_id=vid,
                            url=url,
                            title=title_override or url,
                            timestamps=final_ts,
                            generated_by="manual",
                            status="ready",
                        )
                        cmd_args = ["--profile", pid, "--no-gemini", "--cloud-clip"]
                        if skip_upload:
                            cmd_args.append("--skip-upload")
                        if install_sched:
                            cmd_args.append("--install-schedule")
                        ok, existing = run_in_local_terminal(
                            f"pipeline:{pid}",
                            "Dispatching to GitHub Cloud Clipper (zero local CPU)...",
                            "pipeline_runner.py",
                            cmd_args,
                            done_message=f"GitHub Cloud clip + upload finished for {cfg['profiles'][pid].get('name', pid)}.",
                            log_filename="pipeline_runner.log",
                        )
                        if not ok:
                            self._send_json(HTTPStatus.CONFLICT, {"error": f"{pid} pipeline is already running: {existing}"})
                            return
                        self._send_json(
                            HTTPStatus.OK,
                            {
                                "ok": True,
                                "clip_count": cnt,
                                "message": f"Added {cnt} clip(s) and dispatched to GitHub Actions Cloud Clipper!",
                            },
                        )
                        return

                    # No manual timestamps: fetch metadata + transcript locally first,
                    # then generate AI timestamps, and ONLY THEN push to GitHub to clip!
                    ext_res = extract_and_approve_url(pid, url)
                    item = ext_res["item"]
                    vid = item["video_id"]
                    if not item.get("has_transcript", False):
                        self._send_json(
                            HTTPStatus.BAD_REQUEST,
                            {
                                "error": (
                                    f"Fetched '{item['title']}', but no transcript was found on YouTube. "
                                    "Without a transcript, AI cannot generate clip timestamps — paste manual timestamps or try another video."
                                )
                            },
                        )
                        return
                    cmd_args = ["--profile", pid, "--videos", vid, "--provider", active_prov, "--cloud-clip"]
                    if skip_upload:
                        cmd_args.append("--skip-upload")
                    if install_sched:
                        cmd_args.append("--install-schedule")
                    ok, existing = run_in_local_terminal(
                        f"pipeline:{pid}",
                        f"Transcript ready → {prov_label} Timestamps → GitHub Cloud Clipper...",
                        "pipeline_runner.py",
                        cmd_args,
                        done_message=f"Add & Cloud Clip finished for '{item['title']}'.",
                        log_filename="pipeline_runner.log",
                    )
                    if not ok:
                        self._send_json(HTTPStatus.CONFLICT, {"error": f"{pid} pipeline is already running: {existing}"})
                        return
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "video_id": vid,
                            "title": item["title"],
                            "message": f"Transcript fetched locally for '{item['title']}'. Generating {prov_label} timestamps → auto-sending to GitHub Cloud Clipper!",
                        },
                    )
                    return

                if action == "send_to_github":
                    skip_upload = bool(data.get("skip_upload", False))
                    install_sched = bool(data.get("install_schedule", False))
                    cmd_args = ["--profile", pid, "--no-gemini", "--cloud-clip"]
                    if skip_upload:
                        cmd_args.append("--skip-upload")
                    if install_sched:
                        cmd_args.append("--install-schedule")
                    ok, existing = run_in_local_terminal(
                        f"pipeline:{pid}",
                        "Dispatching Queue to GitHub Cloud Clipper (1 runner/video)...",
                        "pipeline_runner.py",
                        cmd_args,
                        done_message=f"GitHub Cloud Clipper finished for {cfg['profiles'][pid].get('name', pid)}.",
                        log_filename="pipeline_runner.log",
                    )
                    if not ok:
                        self._send_json(HTTPStatus.CONFLICT, {"error": f"{pid} pipeline is already running: {existing}"})
                        return
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "message": f"Dispatched pending queue for {cfg['profiles'][pid].get('name', pid)} to GitHub Actions (zero local CPU)!",
                        },
                    )
                    return

                if action == "upsert":
                    vid = str(data.get("video_id") or "").strip()
                    url = str(data.get("url") or "").strip()
                    title = str(data.get("title") or "").strip()
                    ts_text = str(data.get("timestamps") or "").strip()
                    if not url or not ts_text:
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": "YouTube URL and timestamps are required."})
                        return
                    clean_ts, cnt = extract_clean_timestamp_lines(ts_text)
                    final_ts = clean_ts if clean_ts else ts_text
                    if cnt == 0:
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": "No valid HH:MM:SS - HH:MM:SS timestamps found."})
                        return
                    upsert_channel_queue_item(
                        profile_id=pid,
                        video_id=vid,
                        url=url,
                        title=title or url,
                        timestamps=final_ts,
                        generated_by="manual",
                        status="ready",
                    )
                    if vid:
                        _update_idea_item_timestamps(pid, vid, timestamps_text=final_ts, status="done", generated_by="manual")
                    self._send_json(HTTPStatus.OK, {"ok": True, "clip_count": cnt, "message": f"Saved {cnt} clip(s) to channel queue."})
                    return

                if action == "delete_item":
                    vid = str(data.get("video_id") or "").strip() or None
                    idx = data.get("index")
                    idx_int = int(idx) if idx is not None else None
                    res = delete_channel_queue_item(pid, video_id=vid, index=idx_int)
                    self._send_json(HTTPStatus.OK, {**res, "message": "Removed item from channel queue."})
                    return

                if action == "clear_queue":
                    res = clear_channel_queue(pid)
                    self._send_json(HTTPStatus.OK, {**res, "message": f"Deleted {res['removed']} item(s) from channel queue."})
                    return

                if action == "update_settings":
                    sub_per = data.get("subfolder_per_video")
                    out_dir = data.get("output_folder")
                    res = update_channel_queue_settings(
                        pid,
                        subfolder_per_video=bool(sub_per) if sub_per is not None else None,
                        output_folder=str(out_dir) if out_dir is not None else None,
                    )
                    if out_dir:
                        cfg["profiles"][pid]["output_folder"] = str(out_dir).strip()
                        save_idea_config(cfg)
                    self._send_json(HTTPStatus.OK, {**res, "message": "Updated channel queue settings."})
                    return

                if action == "push_mycliper":
                    res = push_channel_queue_to_mycliper(pid)
                    launch_mycliper_ui(profile_id=pid, ask_adjust=True, from_pipeline=True)
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            **res,
                            "message": f"Synced {res['item_count']} video(s) for '{res['channel_name']}' and opened MyCliper UI!",
                        },
                    )
                    return

                if action == "run_pipeline":
                    vids = data.get("video_ids") or []
                    gem_pid = str(data.get("gemini_profile_id") or "").strip()
                    raw_prov = str(data.get("provider") or "").strip().lower()
                    active_prov = set_default_ai_provider(raw_prov) if raw_prov in ("claude", "gemini") else get_default_ai_provider()
                    prov_label = provider_display_name(active_prov)
                    no_gemini = bool(data.get("no_gemini", False))
                    install_sched = bool(data.get("install_schedule", False))
                    skip_upload = bool(data.get("skip_upload", False))
                    auto_pilot = bool(data.get("auto_pilot", False))
                    cloud_clip = bool(data.get("cloud_clip", True))
                    local_ui = bool(data.get("local_ui", False))
                    headless = bool(data.get("headless", False))
                    cmd_args = ["--profile", pid]
                    if isinstance(vids, list) and vids:
                        cmd_args.extend(["--videos", ",".join(str(v).strip() for v in vids if str(v).strip())])
                    if gem_pid:
                        cmd_args.extend(["--gemini-profile", gem_pid])
                    if not no_gemini:
                        cmd_args.extend(["--provider", active_prov])
                    if no_gemini:
                        cmd_args.append("--no-gemini")
                    if install_sched:
                        cmd_args.append("--install-schedule")
                    if skip_upload:
                        cmd_args.append("--skip-upload")
                    if auto_pilot:
                        cmd_args.append("--auto-pilot")
                    if local_ui:
                        cmd_args.append("--local-ui")
                        if headless:
                            cmd_args.append("--headless")
                    elif cloud_clip:
                        cmd_args.append("--cloud-clip")
                    if cloud_clip and not local_ui:
                        clip_step_label = "GitHub Clip"
                        mode_label = "Auto Pilot (GitHub Cloud)" if auto_pilot else "GitHub Cloud Pipeline"
                    elif local_ui and headless:
                        clip_step_label = "Local Headless Clip"
                        mode_label = "Auto Pilot (Local Headless)" if auto_pilot else "Local Headless Pipeline"
                    else:
                        clip_step_label = "Local MyCliper UI"
                        mode_label = "Auto Pilot (Local UI)" if auto_pilot else "Full Pipeline (Local UI)"
                    ok, existing = run_in_local_terminal(
                        f"pipeline:{pid}",
                        f"Running {mode_label} in Terminal ({prov_label} → {clip_step_label} → Uploader)...",
                        "pipeline_runner.py",
                        cmd_args,
                        done_message=f"{mode_label} finished for {cfg['profiles'][pid].get('name', pid)}.",
                        log_filename="pipeline_runner.log",
                    )
                    if not ok:
                        self._send_json(HTTPStatus.CONFLICT, {"error": f"{pid} pipeline is already running: {existing}"})
                        return
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "provider": active_prov,
                            "message": f"Started {mode_label} ({prov_label}) for {cfg['profiles'][pid].get('name', pid)} in local Terminal! Safe to leave or close this webpage.",
                        },
                    )
                    return

                self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Unknown queue action '{action}'"})
                return

            if parsed.path == "/api/gemini/save":
                gid = str(data.get("profile_id") or "").strip()
                cfg = load_gemini_config()
                if "default_provider" in data:
                    cfg["default_provider"] = normalize_ai_provider(data.get("default_provider"), fallback=get_default_ai_provider(cfg))
                if "delay_between_videos_sec" in data:
                    cfg["delay_between_videos_sec"] = max(5, min(180, int(data["delay_between_videos_sec"])))
                if gid:
                    profiles = cfg.setdefault("profiles", {})
                    if gid not in profiles:
                        profiles[gid] = {
                            "name": gid,
                            "tier": "free",
                            "enabled": True,
                            "priority": len(profiles) + 1,
                            "preferred_model": "auto",
                            "gem_url": "",
                            "profile_dir": str(BASE_DIR / "profiles" / gid),
                            "cooldown_until": None,
                            "last_used_at": None,
                            "requests_today": 0,
                            "requests_date": "",
                        }
                    gcfg = profiles[gid]
                    for key in ("name", "tier", "preferred_model", "gem_url", "claude_url", "gemini_url", "profile_dir"):
                        if key in data:
                            gcfg[key] = str(data[key]).strip()
                    if "enabled" in data:
                        gcfg["enabled"] = bool(data["enabled"])
                    if "headless" in data:
                        gcfg["headless"] = bool(data["headless"])
                    if "priority" in data:
                        gcfg["priority"] = max(1, int(data["priority"]))
                    Path(gcfg["profile_dir"]).expanduser().mkdir(parents=True, exist_ok=True)
                save_gemini_config(cfg)
                active_prov = get_default_ai_provider(cfg)
                prov_label = provider_display_name(active_prov)
                msg = (
                    f"Default AI set to {prov_label}."
                    if not gid and "default_provider" in data
                    else f"Saved {prov_label} Chrome profile {gid or 'settings'}."
                )
                self._send_json(HTTPStatus.OK, {"ok": True, "default_provider": active_prov, "message": msg})
                return

            if parsed.path == "/api/gemini/delete":
                gid = str(data.get("profile_id") or "").strip()
                cfg = load_gemini_config()
                profiles = cfg.get("profiles", {})
                if gid not in profiles:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Unknown Gemini profile '{gid}'"})
                    return
                if len(profiles) <= 1:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Cannot delete the last remaining Gemini profile."})
                    return
                profiles.pop(gid, None)
                save_gemini_config(cfg)
                self._send_json(HTTPStatus.OK, {"ok": True, "message": f"Deleted Claude profile {gid}."})
                return

            if parsed.path == "/api/gemini/action":
                gid = str(data.get("profile_id") or "").strip()
                action = str(data.get("action") or "").strip()
                cfg = load_gemini_config()
                gcfg = cfg.get("profiles", {}).get(gid)
                if not gcfg:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Unknown Gemini profile '{gid}'"})
                    return
                if action == "login":
                    raw_prov = str(data.get("provider") or "").strip().lower()
                    active_prov = set_default_ai_provider(raw_prov) if raw_prov in ("claude", "gemini") else get_default_ai_provider(cfg)
                    prov_label = provider_display_name(active_prov)
                    from gemini_timestamps import _resolve_target_url
                    start_url = _resolve_target_url(active_prov, None, gcfg)
                    ok, existing, _ = open_login_browser(
                        f"gemini_login:{gid}",
                        gcfg["profile_dir"],
                        cfg.get("browser_channel", "chrome"),
                        start_url,
                    )
                    if not ok:
                        self._send_json(HTTPStatus.CONFLICT, {"error": f"{gid} is busy: {existing}"})
                        return
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "provider": active_prov,
                            "message": f"Chrome opened for {gcfg.get('name', gid)} ({prov_label}). Sign in, then quit Chrome (Cmd+Q).",
                        },
                    )
                    return
                if action == "clear_cooldown":
                    clear_gemini_profile_cooldown(gid)
                    self._send_json(HTTPStatus.OK, {"ok": True, "message": f"Cleared cooldown for {gcfg.get('name', gid)}."})
                    return
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Unknown Gemini action '{action}'"})
                return

            if parsed.path == "/api/idea/action":
                pid = str(data.get("profile_id", "")).strip()
                action = str(data.get("action", "")).strip()
                cfg = load_idea_config()
                profiles = cfg.get("profiles", {})

                if action == "scrape_all":
                    queued_count = 0
                    for item_pid in profiles:
                        ok, _, _ = enqueue_scraper_subprocess(
                            f"extract_youtube:{item_pid}",
                            "Scraping YouTube...",
                            "idea_scraper.py",
                            ["--scrape", "--profile", item_pid],
                            done_message="Scrape finished.",
                            log_filename="idea_scraper.log",
                        )
                        if ok:
                            queued_count += 1
                    if queued_count == 0:
                        self._send_json(HTTPStatus.CONFLICT, {"error": "All Idea Extractor profiles are already queued or running."})
                        return
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "queued": queued_count,
                            "message": f"Queued {queued_count} YouTube scraper(s) — running {SCRAPER_QUEUE_CONCURRENCY} at a time in order.",
                        },
                    )
                    return

                if pid not in profiles:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Unknown idea profile '{pid}'"})
                    return

                job_key = f"extract_youtube:{pid}"
                pcfg = profiles[pid]
                if action == "login":
                    ok, existing, _ = open_login_browser(
                        job_key,
                        pcfg["profile_dir"],
                        cfg.get("browser_channel", "chrome"),
                        "https://www.youtube.com",
                    )
                    if not ok:
                        self._send_json(HTTPStatus.CONFLICT, {"error": f"{pid} is busy: {existing}"})
                        return
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "message": f"Chrome opened for {pcfg.get('name', pid)}. Sign in, subscribe & like niche channels, then close Chrome.",
                        },
                    )
                elif action == "scrape_now":
                    ok, existing, pos = enqueue_scraper_subprocess(
                        job_key,
                        "Scraping YouTube...",
                        "idea_scraper.py",
                        ["--scrape", "--profile", pid],
                        done_message="Scrape finished.",
                        log_filename="idea_scraper.log",
                    )
                    if not ok:
                        self._send_json(HTTPStatus.CONFLICT, {"error": f"{pid} is busy: {existing}"})
                        return
                    msg = (
                        f"Queued YouTube scrape for {pcfg.get('name', pid)} (#{pos} in line)."
                        if pos > 1
                        else f"Started YouTube scrape for {pcfg.get('name', pid)} (queued cleanly)."
                    )
                    self._send_json(HTTPStatus.OK, {"ok": True, "queued": pos, "message": msg})
                else:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Unknown idea action '{action}'"})
                return

            if parsed.path == "/api/idea/item":
                pid = str(data.get("profile_id", "")).strip()
                vid = str(data.get("video_id", "")).strip()
                action = str(data.get("action", "")).strip()
                res = set_item_status(pid, vid, action)
                self._send_json(HTTPStatus.OK, res)
                return

            if parsed.path == "/api/idea/clear":
                pid = str(data.get("profile_id", "")).strip()
                scope = str(data.get("scope", "unattended")).strip()
                res = clear_profile_items(pid, scope)
                self._send_json(
                    HTTPStatus.OK,
                    {**res, "message": f"Cleared {res['removed']} item(s) ({scope}). Chrome profile stays untouched."},
                )
                return

            if parsed.path == "/api/idea/extract_url":
                pid = str(data.get("profile_id", "")).strip()
                url_or_id = str(data.get("url", "")).strip()
                cfg = load_idea_config()
                if pid not in cfg.get("profiles", {}):
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Unknown idea profile '{pid}'"})
                    return
                if not url_or_id or not extract_video_id(url_or_id):
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Please paste a valid YouTube video link or 11-character video ID."})
                    return
                res = extract_and_approve_url(pid, url_or_id)
                item = res["item"]
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "video_id": item["video_id"],
                        "title": item["title"],
                        "has_transcript": item.get("has_transcript", False),
                        "item": _lightweight_idea_item(item),
                        "message": f"Extracted & added to Approved Safe: {item['title']}",
                    },
                )
                return

            if parsed.path == "/api/idea/search_youtube":
                query = str(data.get("query", "")).strip()
                max_results = int(data.get("max_results") or 8)
                if not query:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Search query cannot be empty."})
                    return
                results = search_youtube_videos(query, max_results=max_results)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "query": query,
                        "results": results,
                        "message": f"Found {len(results)} video(s) for '{query}'.",
                    },
                )
                return

            if parsed.path == "/api/news/save":
                pid = str(data["profile_id"]).strip()
                cfg = load_news_config()
                profiles = cfg.setdefault("profiles", {})
                if pid not in profiles:
                    profiles[pid] = {
                        "name": pid,
                        "language": "en",
                        "niche_notes": "",
                        "profile_dir": str(BASE_DIR / "profiles" / pid),
                        "export_folder": "/Users/hariomsingh/Desktop/IGnews automator/extracted_news",
                        "top_count": 12,
                        "schedule_time": "07:00",
                        "auto_export_file": True,
                        "scrape_websites": True,
                        "scrape_chrome_social": True,
                        "email_enabled": False,
                        "email_method": "apple_mail",
                        "email_to": "",
                        "gmail_sender": "",
                        "gmail_app_password": "",
                        "websites": [],
                        "social_urls": ["https://x.com/explore/tabs/news", "https://x.com/home"],
                    }
                pcfg = profiles[pid]
                for key in (
                    "name",
                    "language",
                    "niche_notes",
                    "profile_dir",
                    "export_folder",
                    "schedule_time",
                    "email_method",
                    "email_to",
                    "gmail_sender",
                ):
                    if key in data:
                        pcfg[key] = str(data[key]).strip()
                if "gmail_app_password" in data and str(data["gmail_app_password"]).strip():
                    pcfg["gmail_app_password"] = str(data["gmail_app_password"]).strip()
                if "top_count" in data:
                    pcfg["top_count"] = max(5, min(40, int(data["top_count"])))
                for bool_key in ("auto_export_file", "scrape_websites", "scrape_chrome_social", "email_enabled"):
                    if bool_key in data:
                        pcfg[bool_key] = bool(data[bool_key])
                if "websites" in data:
                    pcfg["websites"] = _parse_news_websites(data["websites"])
                if "social_urls" in data:
                    pcfg["social_urls"] = _parse_line_urls(data["social_urls"])

                Path(pcfg["profile_dir"]).expanduser().mkdir(parents=True, exist_ok=True)
                if str(pcfg.get("export_folder") or "").strip():
                    Path(pcfg["export_folder"]).expanduser().mkdir(parents=True, exist_ok=True)
                save_news_config(cfg)

                if plist_path_for_news(pid).exists():
                    install_news_schedules([pid], cfg, setup_news_logging())

                self._send_json(HTTPStatus.OK, {"ok": True, "message": f"Saved news profile {pcfg.get('name', pid)}."})
                return

            if parsed.path == "/api/news/action":
                pid = str(data.get("profile_id", "")).strip()
                action = str(data.get("action", "")).strip()
                cfg = load_news_config()
                profiles = cfg.get("profiles", {})
                nlog = setup_news_logging()

                if action == "scrape_all":
                    queued_count = 0
                    for item_pid in profiles:
                        ok, _, _ = enqueue_scraper_subprocess(
                            f"extract_news:{item_pid}",
                            "Scraping News...",
                            "news_scraper.py",
                            ["--scrape", "--profile", item_pid],
                            done_message="News scrape finished.",
                            log_filename="news_scraper.log",
                        )
                        if ok:
                            queued_count += 1
                    if queued_count == 0:
                        self._send_json(HTTPStatus.CONFLICT, {"error": "All News profiles are already queued or running."})
                        return
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "queued": queued_count,
                            "message": f"Queued {queued_count} News scraper(s) — running {SCRAPER_QUEUE_CONCURRENCY} at a time in order.",
                        },
                    )
                    return

                if pid not in profiles:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Unknown news profile '{pid}'"})
                    return

                job_key = f"extract_news:{pid}"
                pcfg = profiles[pid]
                if action == "login":
                    start_url = (pcfg.get("social_urls") or ["https://x.com/explore/tabs/news"])[0]
                    ok, existing, _ = open_login_browser(
                        job_key,
                        pcfg["profile_dir"],
                        cfg.get("browser_channel", "chrome"),
                        start_url,
                    )
                    if not ok:
                        self._send_json(HTTPStatus.CONFLICT, {"error": f"{pid} is busy: {existing}"})
                        return
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "message": f"Chrome opened for {pcfg.get('name', pid)}. Sign into X / news platforms, then close Chrome.",
                        },
                    )
                elif action == "scrape_now":
                    ok, existing, pos = enqueue_scraper_subprocess(
                        job_key,
                        "Scraping News...",
                        "news_scraper.py",
                        ["--scrape", "--profile", pid],
                        done_message="News scrape finished.",
                        log_filename="news_scraper.log",
                    )
                    if not ok:
                        self._send_json(HTTPStatus.CONFLICT, {"error": f"{pid} is busy: {existing}"})
                        return
                    msg = (
                        f"Queued News scrape for {pcfg.get('name', pid)} (#{pos} in line)."
                        if pos > 1
                        else f"Started News scrape for {pcfg.get('name', pid)} (queued cleanly)."
                    )
                    self._send_json(HTTPStatus.OK, {"ok": True, "queued": pos, "message": msg})
                elif action == "install_schedule":
                    install_news_schedules([pid], cfg, nlog)
                    self._send_json(
                        HTTPStatus.OK,
                        {"ok": True, "message": f"Daily autopilot installed for {pcfg.get('name', pid)} at {pcfg.get('schedule_time', '07:00')}."},
                    )
                elif action == "uninstall_schedule":
                    uninstall_news_schedules([pid], nlog)
                    self._send_json(HTTPStatus.OK, {"ok": True, "message": f"Daily news schedule removed for {pid}."})
                elif action == "send_email":
                    ndata = load_news_data(pid)
                    pack_text = str(ndata.get("last_pack_text") or "")
                    if not pack_text:
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Scrape news first to generate a daily text pack."})
                        return
                    exp = Path(ndata["last_export_path"]) if ndata.get("last_export_path") else None
                    ok = send_free_email(
                        {**pcfg, "email_enabled": True},
                        f"[AutoHub News] {pcfg.get('name', pid)} — Daily Pack",
                        pack_text,
                        exp,
                        nlog,
                    )
                    if not ok:
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Email send failed. Check recipient & Mail/Gmail settings in Profile & Sources."})
                        return
                    self._send_json(HTTPStatus.OK, {"ok": True, "message": f"Sent daily news text pack to {pcfg.get('email_to')}!"})
                else:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Unknown news action '{action}'"})
                return

            if parsed.path == "/api/news/item":
                pid = str(data.get("profile_id", "")).strip()
                sid = str(data.get("story_id", "")).strip()
                action = str(data.get("action", "")).strip()
                res = set_news_item_status(pid, sid, action)
                self._send_json(HTTPStatus.OK, res)
                return

            if parsed.path == "/api/news/clear":
                pid = str(data.get("profile_id", "")).strip()
                scope = str(data.get("scope", "unattended")).strip()
                res = clear_news_items(pid, scope)
                self._send_json(
                    HTTPStatus.OK,
                    {**res, "message": f"Cleared {res['removed']} news item(s) ({scope}). Chrome profile stays untouched."},
                )
                return

            if parsed.path == "/api/auto-uploader/save":
                updated = save_auto_upload_config(
                    {
                        "enabled": bool(data.get("enabled", True)),
                        "min_files": int(data.get("min_files", 3)),
                        "poll_interval_seconds": int(data.get("poll_interval_seconds", 20)),
                        "youtube_enabled": bool(data.get("youtube_enabled", True)),
                        "instagram_enabled": bool(data.get("instagram_enabled", True)),
                    }
                )
                scan_res = scan_and_trigger_auto_uploads(force=False) if updated["enabled"] else {"triggered": []}
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "auto_uploader": get_auto_uploader_status(),
                        "scan": scan_res,
                        "message": (
                            scan_res.get("message")
                            if updated["enabled"]
                            else "Auto-uploader paused."
                        ),
                    },
                )
                return

            if parsed.path == "/api/auto-uploader/scan":
                force = bool(data.get("force", False))
                res = scan_and_trigger_auto_uploads(force=force)
                self._send_json(
                    HTTPStatus.OK,
                    {**res, "auto_uploader": get_auto_uploader_status()},
                )
                return

            if parsed.path == "/api/live_preview/show_window":
                bot = str(data.get("bot") or "").strip().lower()
                profile_id = str(data.get("profile_id") or "").strip()
                raw_url = str(data.get("url") or "").strip()
                if not bot or not profile_id:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "bot and profile_id are required"})
                    return
                # 1. If a headless bot is actively running WITH live CDP, open interactive view in its exact env!
                live_cdp_item = _get_live_cdp_item(bot, profile_id)
                if live_cdp_item is not None:
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "live_cdp": True,
                            "bot": bot,
                            "profile_id": profile_id,
                            "url": str(live_cdp_item.get("url") or raw_url),
                            "message": f"Connected live to running {profile_id} environment.",
                        },
                    )
                    return
                # 2. If active without CDP, fall back gracefully to live preview.
                active_preview = next(
                    (
                        item for item in list_live_previews()
                        if item.get("bot") == bot
                        and item.get("profile_id") == profile_id
                        and item.get("is_active")
                    ),
                    None,
                )
                if active_preview is not None:
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "busy": True,
                            "message": f"{profile_id} is running in Box Mode — showing preview. (Restart run after update for live interactive control.)",
                        },
                    )
                    return
                # 3. Resolve profile & either focus already-open Chrome window or open a fresh sandboxed native Chrome.
                info = _resolve_profile_meta(bot, profile_id, preferred_url=raw_url)
                if info is None:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown {bot} profile '{profile_id}'"})
                    return
                ok, reason, chrome_pid = open_login_browser(
                    info["job_key"],
                    info["profile_dir"],
                    info["browser_channel"],
                    info["start_url"],
                    bot=info["bot"],
                    profile_id=info["profile_id"],
                    label=info["label"],
                )
                if not ok:
                    if reason == "focused":
                        if chrome_pid:
                            write_manual_preview_meta(
                                bot=info["bot"],
                                profile_id=info["profile_id"],
                                label=info["label"],
                                url=info["start_url"],
                                chrome_pid=chrome_pid,
                                status="open",
                                message=f"Interactive Chrome open (PID {chrome_pid}). Click Close when done to save energy.",
                            )
                        self._send_json(
                            HTTPStatus.OK,
                            {
                                "ok": True,
                                "focused": True,
                                "chrome_pid": chrome_pid,
                                "message": f"Brought open Chrome window for {profile_id} to front (PID {chrome_pid}).",
                            },
                        )
                        return
                    if reason == "already_open":
                        if chrome_pid:
                            write_manual_preview_meta(
                                bot=info["bot"],
                                profile_id=info["profile_id"],
                                label=info["label"],
                                url=info["start_url"],
                                chrome_pid=chrome_pid,
                                status="open",
                                message=f"Interactive Chrome open (PID {chrome_pid}). Click Close when done to save energy.",
                            )
                        self._send_json(
                            HTTPStatus.OK,
                            {
                                "ok": True,
                                "already_open": True,
                                "chrome_pid": chrome_pid,
                                "message": f"Chrome for {profile_id} is already open (PID {chrome_pid}). Click Close to quit it and free memory.",
                            },
                        )
                        return
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "busy": True,
                            "message": f"{profile_id} is currently busy ({reason}).",
                        },
                    )
                    return
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "busy": False,
                        "chrome_pid": chrome_pid,
                        "url": info["start_url"],
                        "message": f"Opened sandboxed Chrome for {profile_id} (auto-closes after {IDLE_CHROME_TIMEOUT_SEC // 60}m idle).",
                    },
                )
                return

            if parsed.path == "/api/live_preview/close_chrome":
                bot = str(data.get("bot") or "").strip().lower()
                profile_id = str(data.get("profile_id") or "").strip()
                force = bool(data.get("force", False))
                if not bot or not profile_id:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "bot and profile_id are required"})
                    return
                info = _resolve_profile_meta(bot, profile_id)
                if info is None:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown {bot} profile '{profile_id}'"})
                    return
                # Protect active bot runs unless explicitly forced (allow closing live login boxes directly).
                active_bot = next(
                    (
                        item for item in list_live_previews()
                        if item.get("bot") == bot
                        and item.get("profile_id") == profile_id
                        and item.get("is_active")
                        and item.get("mode") != "live_login"
                    ),
                    None,
                )
                if active_bot is not None and not force:
                    self._send_json(
                        HTTPStatus.CONFLICT,
                        {"error": f"{profile_id} is actively running a bot job right now. Stop the job first."},
                    )
                    return
                closed_any = False
                pid_to_kill: int | None = None
                with MANUAL_CHROME_LOCK:
                    entry = MANUAL_CHROME_PROCS.get(info["job_key"])
                    if entry and entry.get("pid"):
                        pid_to_kill = int(entry["pid"])
                locked, lock_pid = check_and_clear_profile_lock(info["profile_dir"])
                if not pid_to_kill and locked and lock_pid:
                    pid_to_kill = int(lock_pid)
                if pid_to_kill:
                    closed_any = terminate_chrome_pid(pid_to_kill, timeout=4.0)
                extra_killed = cleanup_profile_chrome_processes(info["profile_dir"], timeout=2.5)
                closed_any = closed_any or (extra_killed > 0)
                with MANUAL_CHROME_LOCK:
                    MANUAL_CHROME_PROCS.pop(info["job_key"], None)
                clear_manual_preview_meta(
                    bot,
                    profile_id,
                    status="done",
                    message="Chrome closed (memory & battery freed).",
                )
                msg = (
                    f"Closed Chrome for {profile_id} (PID {pid_to_kill}) and unlocked profile."
                    if closed_any and pid_to_kill
                    else f"Cleared profile lock for {profile_id}."
                )
                self._send_json(HTTPStatus.OK, {"ok": True, "closed": closed_any, "message": msg})
                return

            if parsed.path == "/api/live_preview/close_all_idle":
                previews = list_live_previews()
                closed_profiles: list[str] = []
                for item in previews:
                    if item.get("is_active"):
                        continue
                    b = str(item.get("bot") or "")
                    pid_name = str(item.get("profile_id") or "")
                    info = _resolve_profile_meta(b, pid_name)
                    if info is None:
                        continue
                    killed = cleanup_profile_chrome_processes(info["profile_dir"], timeout=2.5)
                    with MANUAL_CHROME_LOCK:
                        MANUAL_CHROME_PROCS.pop(info["job_key"], None)
                    if killed > 0 or item.get("chrome_open"):
                        closed_profiles.append(f"{b}:{pid_name}")
                        clear_manual_preview_meta(
                            b,
                            pid_name,
                            status="done",
                            message="Closed automatically (all idle profiles cleaned).",
                        )
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "closed_count": len(closed_profiles),
                        "closed": closed_profiles,
                        "message": (
                            f"Closed {len(closed_profiles)} idle profile Chrome window(s): {', '.join(closed_profiles)}"
                            if closed_profiles
                            else "All profiles are already closed (stale locks cleared)."
                        ),
                    },
                )
                return

            if parsed.path == "/api/live_preview/cdp_input":
                bot = str(data.get("bot") or "").strip().lower()
                profile_id = str(data.get("profile_id") or "").strip()
                action = str(data.get("action") or "").strip().lower()
                live_item = _get_live_cdp_item(bot, profile_id)
                if not live_item:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "No live interactive browser running for this profile."})
                    return
                target = _cdp_find_page_ws(int(live_item["cdp_port"]))
                if not target:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "No active tab found."})
                    return
                ws_url = target["webSocketDebuggerUrl"]
                cmds: list[tuple[str, dict[str, Any]]] = []
                if action == "click":
                    x = float(data.get("x") or 0)
                    y = float(data.get("y") or 0)
                    cmds = [
                        ("Input.dispatchMouseEvent", {"type": "mouseMoved", "x": x, "y": y}),
                        ("Input.dispatchMouseEvent", {"type": "mousePressed", "x": x, "y": y, "button": "left", "clickCount": 1}),
                        ("Input.dispatchMouseEvent", {"type": "mouseReleased", "x": x, "y": y, "button": "left", "clickCount": 1}),
                    ]
                elif action == "wheel":
                    x = float(data.get("x") or 0)
                    y = float(data.get("y") or 0)
                    dx = float(data.get("dx") or 0)
                    dy = float(data.get("dy") or 0)
                    cmds = [("Input.dispatchMouseEvent", {"type": "mouseWheel", "x": x, "y": y, "deltaX": dx, "deltaY": dy})]
                elif action == "type":
                    text = str(data.get("text") or "")
                    if text:
                        cmds = [("Input.insertText", {"text": text})]
                elif action == "key":
                    key = str(data.get("key") or "")
                    key_map = {
                        "Enter": ("Enter", "Enter", 13),
                        "Backspace": ("Backspace", "Backspace", 8),
                        "Tab": ("Tab", "Tab", 9),
                        "Escape": ("Escape", "Escape", 27),
                        "ArrowUp": ("ArrowUp", "ArrowUp", 38),
                        "ArrowDown": ("ArrowDown", "ArrowDown", 40),
                        "ArrowLeft": ("ArrowLeft", "ArrowLeft", 37),
                        "ArrowRight": ("ArrowRight", "ArrowRight", 39),
                        "Space": (" ", "Space", 32),
                    }
                    if key in key_map:
                        k_name, k_code, vk = key_map[key]
                        cmds = [
                            ("Input.dispatchKeyEvent", {"type": "keyDown", "key": k_name, "code": k_code, "windowsVirtualKeyCode": vk, "nativeVirtualKeyCode": vk}),
                            ("Input.dispatchKeyEvent", {"type": "keyUp", "key": k_name, "code": k_code, "windowsVirtualKeyCode": vk, "nativeVirtualKeyCode": vk}),
                        ]
                    elif len(key) == 1:
                        cmds = [("Input.insertText", {"text": key})]
                elif action == "reload":
                    cmds = [("Page.reload", {"ignoreCache": False})]
                elif action == "goto":
                    dest = str(data.get("url") or "").strip()
                    if not dest.startswith(("http://", "https://")):
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": "URL must start with http:// or https://"})
                        return
                    cmds = [("Page.navigate", {"url": dest})]
                elif action == "back":
                    hist = _cdp_batch(ws_url, [("Page.getNavigationHistory", {})])
                    hres = hist[0].get("result") or {}
                    idx = int(hres.get("currentIndex") or 0)
                    entries = hres.get("entries") or []
                    if idx > 0 and idx - 1 < len(entries):
                        cmds = [("Page.navigateToHistoryEntry", {"entryId": int(entries[idx - 1]["id"])})]
                else:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Unknown action '{action}'"})
                    return
                if cmds:
                    _cdp_batch(ws_url, cmds)
                self._send_json(HTTPStatus.OK, {"ok": True})
                return

            if parsed.path == "/api/live_preview/clear":
                bot = str(data.get("bot") or "").strip().lower()
                profile_id = str(data.get("profile_id") or "").strip()
                if bot and profile_id:
                    clear_preview(bot, profile_id)
                self._send_json(HTTPStatus.OK, {"ok": True})
                return

            if parsed.path == "/api/live_preview/toggle_box":
                bot = str(data.get("bot") or "").strip().lower()
                profile_id = str(data.get("profile_id") or "").strip()
                headless_val = bool(data.get("headless", True))
                if bot == "yt":
                    cfg = load_config()
                    if profile_id not in cfg.get("channels", {}):
                        self._send_json(HTTPStatus.NOT_FOUND, {"error": "Channel not found"})
                        return
                    cfg["channels"][profile_id]["headless"] = headless_val
                    save_config(cfg)
                elif bot == "meta":
                    cfg = load_meta_config()
                    if profile_id not in cfg.get("accounts", {}):
                        self._send_json(HTTPStatus.NOT_FOUND, {"error": "Meta account not found"})
                        return
                    cfg["accounts"][profile_id]["headless"] = headless_val
                    save_meta_config(cfg)
                elif bot == "gemini":
                    cfg = load_gemini_config()
                    if profile_id not in cfg.get("profiles", {}):
                        self._send_json(HTTPStatus.NOT_FOUND, {"error": "Gemini profile not found"})
                        return
                    cfg["profiles"][profile_id]["headless"] = headless_val
                    save_gemini_config(cfg)
                else:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Unknown bot '{bot}'"})
                    return
                set_preview_headless_meta(bot, profile_id, headless_val)
                label = "Box Mode (Hidden)" if headless_val else "Visible Window Mode"
                self._send_json(HTTPStatus.OK, {"ok": True, "headless": headless_val, "message": f"{bot}:{profile_id} set to {label} (applies to next run)."})
                return

            if parsed.path == "/api/multi-launch/save":
                presets = data.get("targets") or []
                if not isinstance(presets, list):
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "targets must be a list"})
                    return
                save_multi_launch_presets(presets)
                self._send_json(HTTPStatus.OK, {"ok": True, "message": "Saved multi-launch path presets."})
                return

            if parsed.path == "/api/multi-launch/run":
                targets = data.get("targets") or []
                if not isinstance(targets, list) or not targets:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "No launch targets provided."})
                    return

                yt_cfg = load_config()
                meta_cfg = load_meta_config()
                launched_clippers: list[str] = []
                launched_yt: list[str] = []
                launched_ig: list[str] = []
                skipped_busy: list[str] = []

                for t in targets:
                    if not isinstance(t, dict):
                        continue
                    raw_path = str(t.get("path") or "").strip()
                    if not raw_path:
                        continue
                    target_path = str(Path(raw_path).expanduser())
                    Path(target_path).mkdir(parents=True, exist_ok=True)
                    label = str(t.get("name") or Path(target_path).name or target_path).strip()

                    if t.get("launch_clipper"):
                        launch_mycliper_ui(
                            profile_id="",
                            ask_adjust=False,
                            from_pipeline=False,
                            output_dir=target_path,
                            instance_name=label,
                        )
                        launched_clippers.append(label)

                    yt_cid = str(t.get("youtube_channel_id") or "").strip()
                    if yt_cid:
                        if yt_cid not in yt_cfg.get("channels", {}):
                            skipped_busy.append(f"Unknown YT channel {yt_cid}")
                        else:
                            ok, existing = run_background_subprocess(
                                f"youtube:{yt_cid}",
                                f"Uploading ({label})...",
                                "studio_uploader.py",
                                ["--run-now", "--channel", yt_cid, "--video-folder", target_path],
                                done_message=f"YouTube upload finished for {label} ({target_path}).",
                            )
                            if ok:
                                launched_yt.append(f"{yt_cid} -> {Path(target_path).name}")
                            else:
                                skipped_busy.append(f"YT {yt_cid}: {existing}")

                    ig_aid = str(t.get("instagram_account_id") or "").strip()
                    if ig_aid:
                        if ig_aid not in meta_cfg.get("accounts", {}):
                            skipped_busy.append(f"Unknown IG account {ig_aid}")
                        else:
                            ok, existing = run_background_subprocess(
                                f"instagram:{ig_aid}",
                                f"Uploading Reels ({label})...",
                                "meta_uploader.py",
                                ["--run-now", "--account", ig_aid, "--video-folder", target_path],
                                done_message=f"Instagram upload finished for {label} ({target_path}).",
                                log_filename="meta_uploader.log",
                            )
                            if ok:
                                launched_ig.append(f"{ig_aid} -> {Path(target_path).name}")
                            else:
                                skipped_busy.append(f"IG {ig_aid}: {existing}")

                parts = []
                if launched_clippers:
                    parts.append(f"Clippers ({len(launched_clippers)}): {', '.join(launched_clippers)}")
                if launched_yt:
                    parts.append(f"YouTube ({len(launched_yt)}): {', '.join(launched_yt)}")
                if launched_ig:
                    parts.append(f"Instagram ({len(launched_ig)}): {', '.join(launched_ig)}")
                if skipped_busy:
                    parts.append(f"Skipped: {'; '.join(skipped_busy)}")

                msg = " | ".join(parts) if parts else "Nothing selected to launch."
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "launched_clippers": launched_clippers,
                        "launched_youtube": launched_yt,
                        "launched_instagram": launched_ig,
                        "skipped": skipped_busy,
                        "message": msg,
                    },
                )
                return

            self.send_error(HTTPStatus.NOT_FOUND, "Unknown endpoint")
        except Exception as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})


def _b2_drain_watcher_loop() -> None:
    """
    Every time AutoHub starts, immediately check Backblaze B2 `clips/` and drain
    any waiting jobs into their exact local channel folders (smallest first,
    per-file resume + delete after verify). Repeats after daily B2 reset
    until B2 `clips/` is empty; rechecks hourly when empty.
    """
    drain_script = BASE_DIR.parent.parent / "mycliper" / "b2_drain_loop.py"
    log_path = BASE_DIR.parent.parent / "mycliper" / "b2_drain.log"
    if not drain_script.exists():
        return
    time.sleep(3)
    while True:
        try:
            with log_path.open("a", encoding="utf-8") as lf:
                proc = subprocess.run(
                    [sys.executable, str(drain_script), "--once"],
                    stdout=lf,
                    stderr=subprocess.STDOUT,
                    cwd=str(drain_script.parent),
                    check=False,
                )
            # exit 0 = empty/all done; exit 2 = paused on daily cap / low disk; exit 1 = transient error
            wait_s = 3600 if proc.returncode in (0, 2) else 1800
        except Exception:
            wait_s = 1800
        time.sleep(wait_s)


def main() -> None:
    if hasattr(signal, "SIGHUP"):
        signal.signal(signal.SIGHUP, signal.SIG_IGN)
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    _prune_stale_logs()
    pid_file = LOG_DIR / "ui_server.pid"
    pid_file.write_text(str(os.getpid()), encoding="utf-8")

    server = ThreadingHTTPServer((HOST, PORT), DashboardHandler)
    server.daemon_threads = True
    threading.Thread(target=_auto_upload_watcher_loop, daemon=True).start()
    threading.Thread(target=_manual_chrome_watchdog_loop, daemon=True).start()
    threading.Thread(target=_b2_drain_watcher_loop, daemon=True).start()
    url = f"http://{HOST}:{PORT}"
    print(f"Social Automation Hub UI running at {url} (PID {os.getpid()})")
    print("Safe to close Terminal — pipelines run detached in background.")
    if "--no-browser" not in sys.argv:
        threading.Timer(0.6, lambda: webbrowser.open(url)).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down UI server.")
        server.server_close()
    finally:
        try:
            if pid_file.exists() and pid_file.read_text(encoding="utf-8").strip() == str(os.getpid()):
                pid_file.unlink()
        except Exception:
            pass


if __name__ == "__main__":
    main()
