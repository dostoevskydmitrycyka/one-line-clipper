#!/usr/bin/env python3
"""
Continuous daily Backblaze B2 drain loop for free-tier accounts (1 GB/day cap).

Features:
- Groups B2 objects under `clips/<target_folder>/<job_id>/` and drains SMALLEST jobs first.
- Uses per-file byte-size verification + immediate delete from B2 so even jobs > 1 GB
  resume cleanly across multiple days with zero wasted bandwidth.
- Stops immediately on HTTP 403 (`B2CapExceededError`) instead of hammering the API.
- In `--loop` mode, sleeps until the next daily UTC reset (00:05 UTC / 05:35 IST) and
  keeps repeating every day until `clips/` in Backblaze B2 is completely empty.
- Supports `--dedupe` (dry-run by default; pass `--apply` to delete duplicate video_ids
  for free without using any download bandwidth).
- Supports `--install-agent` / `--uninstall-agent` to install a macOS LaunchAgent that
  automatically runs every day after reset & on login until B2 is empty.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import plistlib
import shutil
import subprocess
import sys
import tempfile
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

BASE_DIR = Path(__file__).resolve().parent
WORKSPACE_ROOT = BASE_DIR.parent
sys.path.insert(0, str(BASE_DIR))

import b2_storage
import cloud_runner

STATE_FILE = BASE_DIR / ".b2_drain_state.json"
LOCK_FILE = BASE_DIR / ".b2_drain.lock"
LOG_FILE = BASE_DIR / "b2_drain.log"
AGENT_LABEL = "com.onelineclips.b2drain"
AGENT_PLIST = Path.home() / "Library" / "LaunchAgents" / f"{AGENT_LABEL}.plist"
CQ_PATH = WORKSPACE_ROOT / "costome thumbnial" / "yt-studio-bot" / "channel_queues.json"


def _log(msg: str) -> None:
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    line = f"[{ts}] [B2Drain] {msg}"
    print(line, flush=True)


def _load_state() -> Dict[str, Any]:
    if STATE_FILE.exists():
        try:
            data = json.loads(STATE_FILE.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                return data
        except Exception:
            pass
    return {"completed_jobs": [], "last_cap_hit_at": "", "last_run_at": ""}


def _save_state(state: Dict[str, Any]) -> None:
    try:
        fd, tmp = tempfile.mkstemp(prefix=".b2_drain_", suffix=".tmp", dir=str(BASE_DIR))
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(state, fh, indent=2, ensure_ascii=False)
            os.replace(tmp, STATE_FILE)
        except BaseException:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise
    except Exception as exc:
        _log(f"Warning saving state: {exc}")


def _load_queues() -> Dict[str, Any]:
    if not CQ_PATH.exists():
        return {}
    try:
        return json.loads(CQ_PATH.read_text(encoding="utf-8")).get("queues", {})
    except Exception:
        return {}


def _load_runs_by_job() -> Dict[str, Dict[str, Any]]:
    st = cloud_runner.RUNS_STATE_FILE
    if not st.exists():
        return {}
    try:
        runs = json.loads(st.read_text(encoding="utf-8")).get("runs", {})
        return {str(r.get("job_id")): r for r in runs.values() if isinstance(r, dict) and r.get("job_id")}
    except Exception:
        return {}


def _list_b2_jobs(root_prefix: str = "clips/") -> List[Dict[str, Any]]:
    objs = b2_storage.list_objects(root_prefix)
    groups: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for o in objs:
        key = str(o.get("key") or "")
        parts = key.split("/")
        if len(parts) >= 3 and parts[2]:
            prefix = "/".join(parts[:3]) + "/"
            groups[prefix].append(o)

    by_job = _load_runs_by_job()
    jobs: List[Dict[str, Any]] = []
    for prefix, items in groups.items():
        parts = prefix.strip("/").split("/")
        folder_slug = parts[1] if len(parts) > 1 else "default"
        job_id = parts[2] if len(parts) > 2 else ""
        total_bytes = sum(int(i.get("size", 0) or 0) for i in items)
        has_manifest = any(str(i.get("key", "")).endswith(f"/{b2_storage.MANIFEST_NAME}") for i in items)
        meta = by_job.get(job_id, {})
        jobs.append({
            "prefix": prefix,
            "folder_slug": folder_slug,
            "job_id": job_id,
            "size_bytes": total_bytes,
            "file_count": len(items),
            "has_manifest": has_manifest,
            "run_id": int(meta.get("run_id") or 0),
            "channel_id": str(meta.get("channel_id") or ""),
            "video_id": str(meta.get("video_id") or ""),
            "video_url": str(meta.get("video_url") or ""),
            "video_title": str(meta.get("video_title") or ""),
        })
    jobs.sort(key=lambda j: (j["size_bytes"], j["prefix"]))
    return jobs


def _resolve_dest_dir(job: Dict[str, Any], queues: Dict[str, Any]) -> Tuple[str, Path]:
    ch_id = job.get("channel_id") or ""
    if ch_id and queues.get(ch_id, {}).get("output_folder"):
        return ch_id, Path(queues[ch_id]["output_folder"]).expanduser()
    matched = cloud_runner._match_queue_folder_by_slug(queues, job.get("folder_slug") or "")
    if matched:
        return matched[0], matched[1]
    fallback_name = (job.get("folder_slug") or "clips").replace("_clips", " clips")
    return ch_id, WORKSPACE_ROOT / fallback_name


def _mark_queue_clipped(channel_id: str, video_url: str) -> None:
    if not channel_id or not video_url or not CQ_PATH.exists():
        return
    lock_path = CQ_PATH.parent / ".channel_queues.lock"
    try:
        with lock_path.open("a+", encoding="utf-8") as lf:
            fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
            try:
                doc = json.loads(CQ_PATH.read_text(encoding="utf-8"))
                changed = False
                for it in doc.get("queues", {}).get(channel_id, {}).get("items", []):
                    if str(it.get("url", "")).strip() == video_url.strip() and it.get("status") != "clipped":
                        it["status"] = "clipped"
                        changed = True
                if changed:
                    fd, tmp_name = tempfile.mkstemp(prefix=".cq_", suffix=".tmp", dir=str(CQ_PATH.parent))
                    try:
                        with os.fdopen(fd, "w", encoding="utf-8") as tf:
                            json.dump(doc, tf, indent=2, ensure_ascii=False)
                        os.replace(tmp_name, CQ_PATH)
                    except BaseException:
                        try:
                            os.unlink(tmp_name)
                        except OSError:
                            pass
                        raise
            finally:
                fcntl.flock(lf.fileno(), fcntl.LOCK_UN)
    except Exception as exc:
        _log(f"Warning updating channel_queues.json: {exc}")


def _check_free_gb(path: Path) -> float:
    probe = path.expanduser()
    while not probe.exists() and probe != probe.parent:
        probe = probe.parent
    try:
        return shutil.disk_usage(str(probe)).free / (1024 ** 3)
    except Exception:
        return 0.0


def run_dedupe(*, apply: bool = False) -> int:
    jobs = _list_b2_jobs()
    by_vid: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for j in jobs:
        vid = j["video_id"]
        if vid:
            by_vid[vid].append(j)

    to_delete: List[Dict[str, Any]] = []
    for vid, lst in sorted(by_vid.items()):
        if len(lst) <= 1:
            continue
        # Keep the largest (most complete) copy per video_id.
        ordered = sorted(lst, key=lambda x: (x["file_count"], x["size_bytes"]), reverse=True)
        keep = ordered[0]
        _log(f"KEEP [{vid}] {keep['size_bytes']/(1024**2):6.1f} MB ({keep['file_count']} files) {keep['prefix']}")
        for dup in ordered[1:]:
            to_delete.append(dup)
            _log(f"DUP  [{vid}] {dup['size_bytes']/(1024**2):6.1f} MB ({dup['file_count']} files) {dup['prefix']}")

    total_mb = sum(j["size_bytes"] for j in to_delete) / (1024 ** 2)
    if not to_delete:
        _log("No duplicate jobs found in B2.")
        return 0
    if not apply:
        _log(f"Dry run: {len(to_delete)} duplicate job(s) totaling {total_mb:.1f} MB ({total_mb/1024:.2f} GB) can be deleted FREE with --dedupe --apply.")
        return 0

    deleted_jobs = 0
    for j in to_delete:
        cnt = b2_storage.delete_prefix(j["prefix"])
        _log(f"Deleted duplicate {j['prefix']} ({cnt} objects, {j['size_bytes']/(1024**2):.1f} MB saved)")
        deleted_jobs += 1
    _log(f"Dedupe complete: deleted {deleted_jobs} duplicate job(s), freed {total_mb/1024:.2f} GB of daily drain quota!")
    return 0


def drain_once(*, min_free_gb: float = 2.0) -> Tuple[int, Dict[str, Any]]:
    """
    Returns (exit_code, summary):
      0 = B2 `clips/` is empty (all done!)
      2 = Paused (daily cap reached or low disk space); retry later
      1 = Error occurred
    """
    if not b2_storage.is_configured():
        _log("Backblaze B2 is not configured.")
        return 1, {"error": "not configured"}

    state = _load_state()
    state["last_run_at"] = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    queues = _load_queues()

    try:
        jobs = _list_b2_jobs()
    except Exception as exc:
        _log(f"Error listing B2 jobs: {exc}")
        _save_state(state)
        return 1, {"error": str(exc)}

    if not jobs:
        _log("B2 `clips/` is EMPTY! All pending clips have been downloaded to your Mac.")
        state["remaining_jobs"] = 0
        state["remaining_mb"] = 0.0
        _save_state(state)
        return 0, {"remaining_jobs": 0, "drained_jobs": 0}

    rem_mb = sum(j["size_bytes"] for j in jobs) / (1024 ** 2)
    _log(f"Found {len(jobs)} job(s) in B2 totaling {rem_mb:.1f} MB ({rem_mb/1024:.2f} GB). Processing smallest first...")

    drained_jobs = 0
    cap_hit = False
    for j in jobs:
        if not j["has_manifest"]:
            _log(f"Skipping {j['prefix']} (no _manifest.json, {j['file_count']} stray object(s)).")
            continue
        ch_id, dest_dir = _resolve_dest_dir(j, queues)
        free_gb = _check_free_gb(dest_dir)
        if free_gb < min_free_gb:
            _log(f"Low Mac disk space ({free_gb:.1f} GB free < {min_free_gb:.1f} GB). Pausing drain.")
            cap_hit = True
            break

        label = j["video_title"][:55] or j["job_id"]
        _log(f"Pulling {j['size_bytes']/(1024**2):.1f} MB ({j['file_count']} files) -> '{dest_dir}' | {label}")
        try:
            cnt, _ = b2_storage.download_prefix(
                j["prefix"],
                dest_dir,
                delete_after=True,
                delete_per_file=True,
                skip_existing=True,
            )
        except b2_storage.B2CapExceededError as exc:
            _log(f"Daily Backblaze B2 cap reached (HTTP 403): {str(exc)[:180]}")
            state["last_cap_hit_at"] = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
            cap_hit = True
            break
        except Exception as exc:
            _log(f"Error pulling {j['prefix']}: {exc}")
            continue

        drained_jobs += 1
        if j["run_id"]:
            cloud_runner._record_run_state(
                j["run_id"],
                status="completed",
                conclusion="success",
                extracted=cnt,
                error_summary="",
                b2_prefix=j["prefix"],
                target_folder=j["folder_slug"],
            )
        _mark_queue_clipped(ch_id, j["video_url"])
        comp = list(state.get("completed_jobs") or [])
        if j["prefix"] not in comp:
            comp.append(j["prefix"])
        state["completed_jobs"] = comp[-200:]
        _log(f"DONE: {j['prefix']} ({cnt} file(s) verified & cleared from B2)")

    try:
        remaining = _list_b2_jobs()
    except Exception:
        remaining = []
    state["remaining_jobs"] = len(remaining)
    state["remaining_mb"] = round(sum(j["size_bytes"] for j in remaining) / (1024 ** 2), 1)
    _save_state(state)

    if not remaining:
        _log(f"ALL DONE! Drained {drained_jobs} job(s) in this pass. Backblaze B2 `clips/` is now empty.")
        return 0, {"remaining_jobs": 0, "drained_jobs": drained_jobs}

    _log(f"Pass finished: drained {drained_jobs} job(s), {len(remaining)} job(s) ({state['remaining_mb']} MB) remaining.")
    return (2 if cap_hit else 2), {"remaining_jobs": len(remaining), "drained_jobs": drained_jobs, "cap_hit": cap_hit}


def _seconds_until_next_reset_utc() -> float:
    now = datetime.now(timezone.utc)
    nxt = (now + timedelta(days=1)).replace(hour=0, minute=5, second=0, microsecond=0)
    return max(300.0, (nxt - now).total_seconds())


def run_loop(*, min_free_gb: float = 2.0, max_sleep_s: float = 3600.0) -> int:
    _log("Starting continuous daily B2 drain loop (runs until B2 `clips/` is empty)...")
    while True:
        code, info = drain_once(min_free_gb=min_free_gb)
        if code == 0:
            return 0
        until_reset = _seconds_until_next_reset_utc()
        wait_s = min(until_reset, max_sleep_s)
        wake_ist = (datetime.now(timezone(timedelta(hours=5, minutes=30))) + timedelta(seconds=wait_s)).strftime("%Y-%m-%d %H:%M IST")
        if info.get("cap_hit"):
            reset_ist = (datetime.now(timezone(timedelta(hours=5, minutes=30))) + timedelta(seconds=until_reset)).strftime("%Y-%m-%d %H:%M IST")
            _log(f"Cap reached. Next B2 reset ~ {reset_ist}. Rechecking at {wake_ist}...")
        else:
            _log(f"Remaining jobs pending. Rechecking at {wake_ist}...")
        time.sleep(wait_s)


def install_launch_agent() -> int:
    AGENT_PLIST.parent.mkdir(parents=True, exist_ok=True)
    py_bin = sys.executable
    plist = {
        "Label": AGENT_LABEL,
        "ProgramArguments": [py_bin, str(Path(__file__).resolve()), "--once"],
        "WorkingDirectory": str(BASE_DIR),
        "RunAtLoad": True,
        "StartCalendarInterval": [
            {"Hour": 5, "Minute": 35},
            {"Hour": 9, "Minute": 0},
            {"Hour": 14, "Minute": 0},
            {"Hour": 20, "Minute": 0},
        ],
        "StandardOutPath": str(LOG_FILE),
        "StandardErrorPath": str(LOG_FILE),
    }
    with AGENT_PLIST.open("wb") as fh:
        plistlib.dump(plist, fh)
    subprocess.run(["launchctl", "unload", str(AGENT_PLIST)], check=False, stderr=subprocess.DEVNULL)
    res = subprocess.run(["launchctl", "load", str(AGENT_PLIST)], check=False, capture_output=True, text=True)
    if res.returncode != 0:
        _log(f"launchctl load warning: {res.stderr.strip()}")
    _log(f"Installed LaunchAgent: {AGENT_PLIST}")
    _log(f"Runs on login + daily at 05:35, 09:00, 14:00, 20:00 IST. Log: {LOG_FILE}")
    return 0


def uninstall_launch_agent() -> int:
    if AGENT_PLIST.exists():
        subprocess.run(["launchctl", "unload", str(AGENT_PLIST)], check=False, stderr=subprocess.DEVNULL)
        AGENT_PLIST.unlink(missing_ok=True)
        _log(f"Removed LaunchAgent: {AGENT_PLIST}")
    else:
        _log("LaunchAgent is not installed.")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Continuous daily Backblaze B2 drain loop (1 GB/day free tier)")
    parser.add_argument("--once", action="store_true", help="Run one drain pass right now and exit")
    parser.add_argument("--loop", action="store_true", help="Run continuously every day until B2 clips/ is empty")
    parser.add_argument("--status", action="store_true", help="Show remaining jobs and sizes in B2")
    parser.add_argument("--dedupe", action="store_true", help="Show duplicate video_id jobs in B2 (add --apply to delete)")
    parser.add_argument("--apply", action="store_true", help="Actually delete duplicates with --dedupe")
    parser.add_argument("--min-free-gb", type=float, default=2.0, help="Pause drain if Mac free disk drops below this")
    parser.add_argument("--install-agent", action="store_true", help="Install macOS LaunchAgent to auto-drain daily")
    parser.add_argument("--uninstall-agent", action="store_true", help="Remove macOS LaunchAgent")
    args = parser.parse_args()

    if args.install_agent:
        return install_launch_agent()
    if args.uninstall_agent:
        return uninstall_launch_agent()

    with LOCK_FILE.open("a+", encoding="utf-8") as lf:
        try:
            fcntl.flock(lf.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            _log("Another b2_drain_loop instance is already running. Exiting.")
            return 0
        try:
            if args.status:
                jobs = _list_b2_jobs()
                total_mb = sum(j["size_bytes"] for j in jobs) / (1024 ** 2)
                _log(f"{len(jobs)} job(s) remaining in B2 ({total_mb:.1f} MB / {total_mb/1024:.2f} GB).")
                for j in jobs[:15]:
                    _log(f"  {j['size_bytes']/(1024**2):6.1f} MB | {j['file_count']:2d} files | {j['prefix']}")
                if len(jobs) > 15:
                    _log(f"  ... and {len(jobs) - 15} more job(s)")
                return 0
            if args.dedupe:
                return run_dedupe(apply=args.apply)
            if args.loop:
                return run_loop(min_free_gb=args.min_free_gb)
            code, _ = drain_once(min_free_gb=args.min_free_gb)
            return code
        finally:
            fcntl.flock(lf.fileno(), fcntl.LOCK_UN)


if __name__ == "__main__":
    sys.exit(main())
