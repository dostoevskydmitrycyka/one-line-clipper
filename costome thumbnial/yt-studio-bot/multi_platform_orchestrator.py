#!/usr/bin/env python3
"""
Multi-Platform 50-Niche Orchestrator.

Dispatches the SAME clips from each niche's video_folder to every enabled
platform for that niche:
- Existing uploaders: YouTube (studio_uploader.py), Instagram+Facebook (meta_uploader.py)
- Free Official APIs: Telegram, Bluesky, Dailymotion, Threads, LinkedIn, Pinterest
- US Vercel Relay: TikTok
- Isolated Playwright Profiles: X, Moj, ShareChat, Josh, Rumble, WhatsApp Channels
  (+ browser fallbacks for Threads, LinkedIn, Pinterest when no API token is set)

Usage:
    python multi_platform_orchestrator.py --dry-run
    python multi_platform_orchestrator.py --niche gta
    python multi_platform_orchestrator.py --niche gta --platforms telegram,bluesky,x
    python multi_platform_orchestrator.py --retry-failed
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any

from niche_manager import (
    BASE_DIR,
    get_clip_platform_status,
    load_ledger,
    load_matrix,
    record_upload_attempt,
    write_progress,
)
from platform_uploaders import ALL_PLATFORM_IDS, storage_pool
from platform_uploaders.api_uploaders import API_UPLOADER_MAP
from platform_uploaders.base import (
    UploadItem,
    UploadResult,
    clean_title_from_filename,
    list_clips_in_folder,
    timed_call,
)
from platform_uploaders.browser_uploaders import BROWSER_UPLOADER_MAP
from platform_uploaders.tiktok_relay import upload_tiktok_via_relay

_VENV_PY = BASE_DIR / ".venv" / "bin" / "python"
PYTHON_BIN = str(_VENV_PY.absolute()) if _VENV_PY.exists() else sys.executable


def _now_iso() -> str:
    return datetime.now().isoformat(timespec="seconds")


def _log(msg: str) -> None:
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def _has_api_credentials(platform_id: str, pcfg: dict[str, Any]) -> bool:
    if platform_id == "threads":
        has_host = bool(pcfg.get("public_video_base_url")) or storage_pool.is_configured()
        return bool(pcfg.get("user_id") and pcfg.get("access_token") and has_host)
    if platform_id == "linkedin":
        return bool(pcfg.get("access_token") and pcfg.get("author_urn"))
    if platform_id == "pinterest":
        return bool(pcfg.get("access_token") and pcfg.get("board_id"))
    return True


def _run_existing_script(
    platform_id: str,
    pcfg: dict[str, Any],
    dry_run: bool,
    video_folder: str = "",
) -> UploadResult:
    """Delegate YouTube / Meta (IG+FB) batch to existing proven scripts."""
    if platform_id == "youtube":
        cid = str(pcfg.get("channel_id", "")).strip()
        if not cid:
            return UploadResult(ok=False, platform="youtube", method="existing", error="No YouTube channel_id linked.")
        cmd = [PYTHON_BIN, str(BASE_DIR / "studio_uploader.py"), "--run-now", "--channel", cid]
    elif platform_id == "meta":
        aid = str(pcfg.get("meta_account_id", "")).strip()
        if not aid:
            return UploadResult(ok=False, platform="meta", method="existing", error="No Meta account_id linked.")
        cmd = [PYTHON_BIN, str(BASE_DIR / "meta_uploader.py"), "--run-now", "--account", aid]
    else:
        return UploadResult(ok=False, platform=platform_id, method="existing", error=f"Unsupported existing platform: {platform_id}")

    vfolder = str(video_folder or "").strip()
    if vfolder and Path(vfolder).expanduser().exists():
        cmd += ["--video-folder", vfolder]

    if dry_run:
        return UploadResult(
            ok=True,
            platform=platform_id,
            method="dry_run",
            message=f"Would run: {' '.join(cmd)}",
        )

    proc = subprocess.run(cmd, cwd=str(BASE_DIR), capture_output=True, text=True, timeout=1800)
    if proc.returncode == 0:
        return UploadResult(
            ok=True,
            platform=platform_id,
            method="existing",
            message=f"Completed {platform_id} runner successfully.",
        )
    tail = (proc.stderr or proc.stdout or "")[-400:].strip()
    return UploadResult(
        ok=False,
        platform=platform_id,
        method="existing",
        error=tail or f"Exit code {proc.returncode}",
    )


def dispatch_single_upload(
    platform_id: str,
    item: UploadItem,
    pcfg: dict[str, Any],
    *,
    headless: bool = True,
    browser_channel: str = "chrome",
    dry_run: bool = False,
) -> UploadResult:
    if dry_run:
        return UploadResult(
            ok=True,
            platform=platform_id,
            method="dry_run",
            message=f"[DRY-RUN] Would upload '{item.video_path.name}' to {platform_id}",
        )

    if platform_id == "tiktok":
        return timed_call(lambda: upload_tiktok_via_relay(item, pcfg))

    if platform_id in API_UPLOADER_MAP and _has_api_credentials(platform_id, pcfg):
        fn = API_UPLOADER_MAP[platform_id]
        return timed_call(lambda: fn(item, pcfg))

    if platform_id in BROWSER_UPLOADER_MAP:
        fn = BROWSER_UPLOADER_MAP[platform_id]
        return timed_call(
            lambda: fn(item, pcfg, headless=headless, browser_channel=browser_channel)
        )

    return UploadResult(
        ok=False,
        platform=platform_id,
        method="error",
        error=f"No uploader available for '{platform_id}' (missing API credentials or browser fallback).",
    )


def run_orchestrator(
    niche_filter: list[str] | None = None,
    platform_filter: list[str] | None = None,
    *,
    retry_failed: bool = False,
    dry_run: bool = False,
    max_clips_override: int | None = None,
) -> dict[str, Any]:
    matrix = load_matrix()
    ledger = load_ledger()
    headless = bool(matrix.get("headless", True))
    browser_channel = str(matrix.get("browser_channel", "chrome") or "chrome")
    max_retries = max(0, int(matrix.get("max_retries_per_upload", 2)))
    retry_backoff = max(1, int(matrix.get("retry_backoff_seconds", 6)))

    niches = matrix.get("niches", {})
    selected_niches = [
        (nid, ncfg)
        for nid, ncfg in niches.items()
        if ncfg.get("enabled", True) and (not niche_filter or nid in niche_filter)
    ]

    progress: dict[str, Any] = {
        "running": True,
        "pid": os.getpid(),
        "dry_run": dry_run,
        "started_at": _now_iso(),
        "total_niches": len(selected_niches),
        "completed_niches": 0,
        "current_niche": "",
        "current_clip": "",
        "current_platform": "",
        "uploaded": 0,
        "failed": 0,
        "skipped": 0,
        "errors": [],
    }
    write_progress(progress)

    _log(f"Starting Multi-Platform Orchestrator for {len(selected_niches)} niche(s) (dry_run={dry_run})")

    try:
        for nid, ncfg in selected_niches:
            progress["current_niche"] = nid
            write_progress(progress)

            folder_str = str(ncfg.get("video_folder", "")).strip()
            folder = Path(folder_str).expanduser() if folder_str else None
            platforms_cfg = ncfg.get("platforms", {})
            enabled_pids = [
                pid
                for pid in ALL_PLATFORM_IDS
                if platforms_cfg.get(pid, {}).get("enabled")
                and (not platform_filter or pid in platform_filter)
            ]

            if not enabled_pids:
                _log(f"[{nid}] No enabled platforms selected; skipping.")
                progress["completed_niches"] += 1
                write_progress(progress)
                continue

            # 1. Per-clip fan-out FIRST (so YouTube/Meta shared_delete never removes clips before API/browser fan-out finishes)
            fanout_pids = [pid for pid in enabled_pids if pid not in ("youtube", "meta")]
            if fanout_pids:
                if not folder or not folder.exists():
                    err = f"Video folder missing: {folder_str or '(empty)'}"
                    _log(f"[{nid}] {err}")
                    progress["errors"].append({"niche": nid, "clip": "", "platform": "all", "error": err})
                else:
                    limit = max_clips_override if max_clips_override is not None else int(ncfg.get("max_clips_per_run", 10))
                    clips = list_clips_in_folder(folder, sort_order=str(ncfg.get("sort_order", "oldest_first")))[:limit]
                    _log(f"[{nid}] Found {len(clips)} clip(s) -> fanning out to {fanout_pids}")

                    delay_plat = max(0.0, float(ncfg.get("delay_between_platforms_sec", 4.0)))
                    delay_clip = max(0.0, float(ncfg.get("delay_between_clips_sec", 8.0)))

                    for clip_idx, clip_path in enumerate(clips):
                        progress["current_clip"] = clip_path.name
                        item = UploadItem(
                            video_path=clip_path,
                            title=clean_title_from_filename(clip_path),
                            description=str(ncfg.get("default_description", "")),
                            niche_id=nid,
                            niche_name=str(ncfg.get("name", nid)),
                        )

                        for pid in fanout_pids:
                            progress["current_platform"] = pid
                            write_progress(progress)

                            prev = get_clip_platform_status(ledger, nid, clip_path.name, pid)
                            if prev and prev.get("status") == "uploaded":
                                progress["skipped"] += 1
                                continue
                            if retry_failed and (not prev or prev.get("status") != "failed"):
                                progress["skipped"] += 1
                                continue

                            attempt_res: UploadResult | None = None
                            tries = 1 if dry_run else (max_retries + 1)
                            for attempt_no in range(1, tries + 1):
                                attempt_res = dispatch_single_upload(
                                    pid,
                                    item,
                                    platforms_cfg.get(pid, {}),
                                    headless=headless,
                                    browser_channel=browser_channel,
                                    dry_run=dry_run,
                                )
                                if attempt_res.ok:
                                    break
                                if attempt_no < tries:
                                    wait_s = retry_backoff * attempt_no
                                    _log(f"[{nid}] {clip_path.name} -> {pid} failed (try {attempt_no}/{tries}), retrying in {wait_s}s...")
                                    time.sleep(wait_s)

                            assert attempt_res is not None
                            if not dry_run:
                                record_upload_attempt(
                                    niche_id=nid,
                                    clip_name=clip_path.name,
                                    platform_id=pid,
                                    ok=attempt_res.ok,
                                    method=attempt_res.method,
                                    message=attempt_res.message,
                                    error=attempt_res.error,
                                    post_url=attempt_res.post_url,
                                    remote_id=attempt_res.remote_id,
                                    duration_seconds=attempt_res.duration_seconds,
                                )

                            if attempt_res.ok:
                                progress["uploaded"] += 1
                                _log(f"[{nid}] {clip_path.name} -> {pid}: OK ({attempt_res.method})")
                            else:
                                progress["failed"] += 1
                                progress["errors"].append(
                                    {
                                        "niche": nid,
                                        "clip": clip_path.name,
                                        "platform": pid,
                                        "error": attempt_res.error[:240],
                                    }
                                )
                                _log(f"[{nid}] {clip_path.name} -> {pid}: FAILED -> {attempt_res.error}")

                            if delay_plat > 0 and not dry_run:
                                time.sleep(delay_plat)

                        if delay_clip > 0 and clip_idx + 1 < len(clips) and not dry_run:
                            time.sleep(delay_clip)

            # 2. Run existing YouTube / Meta (IG+FB) batch runners LAST (safe with shared_delete)
            for existing_pid in ("youtube", "meta"):
                if existing_pid not in enabled_pids:
                    continue
                progress["current_platform"] = existing_pid
                progress["current_clip"] = "(batch runner)"
                write_progress(progress)
                _log(f"[{nid}] Triggering existing {existing_pid} uploader...")
                res = _run_existing_script(
                    existing_pid,
                    platforms_cfg[existing_pid],
                    dry_run=dry_run,
                    video_folder=folder_str,
                )
                if not dry_run:
                    record_upload_attempt(
                        niche_id=nid,
                        clip_name=f"__batch_{datetime.now().strftime('%Y-%m-%d')}__",
                        platform_id=existing_pid,
                        ok=res.ok,
                        method=res.method,
                        message=res.message,
                        error=res.error,
                        duration_seconds=res.duration_seconds,
                    )
                if res.ok:
                    progress["uploaded"] += 1
                    _log(f"[{nid}] {existing_pid}: OK ({res.message})")
                else:
                    progress["failed"] += 1
                    progress["errors"].append(
                        {"niche": nid, "clip": "(batch)", "platform": existing_pid, "error": res.error}
                    )
                    _log(f"[{nid}] {existing_pid}: FAILED -> {res.error}")

            progress["completed_niches"] += 1
            write_progress(progress)

        progress["running"] = False
        progress["finished_at"] = _now_iso()
        progress["current_platform"] = ""
        progress["current_clip"] = ""
        write_progress(progress)
        _log(
            f"Done. Uploaded={progress['uploaded']} Failed={progress['failed']} Skipped={progress['skipped']}"
        )
        return progress
    except Exception as exc:
        progress["running"] = False
        progress["finished_at"] = _now_iso()
        progress["errors"].append({"niche": progress.get("current_niche", ""), "clip": "", "platform": "", "error": str(exc)})
        write_progress(progress)
        raise


def main() -> int:
    parser = argparse.ArgumentParser(description="50-Niche Multi-Platform Clip Uploader")
    parser.add_argument("--niche", default="", help="Comma-separated niche IDs (default: all enabled)")
    parser.add_argument("--platforms", default="", help="Comma-separated platform IDs (default: all enabled)")
    parser.add_argument("--max-clips", type=int, default=None, help="Override max clips per niche for this run")
    parser.add_argument("--retry-failed", action="store_true", help="Only retry previously failed clip/platform pairs")
    parser.add_argument("--dry-run", action="store_true", help="Preview actions without uploading")
    args = parser.parse_args()

    niche_filter = [s.strip() for s in args.niche.split(",") if s.strip()] or None
    plat_filter = [s.strip() for s in args.platforms.split(",") if s.strip()] or None
    run_orchestrator(
        niche_filter=niche_filter,
        platform_filter=plat_filter,
        retry_failed=args.retry_failed,
        dry_run=args.dry_run,
        max_clips_override=args.max_clips,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
