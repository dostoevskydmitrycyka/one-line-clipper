#!/usr/bin/env python3
"""
End-to-End Per-Channel Pipeline Runner (Detached / Terminal-Safe).

Only runs when explicitly triggered by the user from the UI or CLI:
  1. Optionally generates Gemini timestamps in Chrome for approved videos missing timestamps
  2. Syncs the channel queue to MyCliper
  3. Runs MyCliper headlessly (`headless_queue.py`) to download & render clips into the channel folder
  4. Triggers ONLY that particular channel's mapped YouTube / Instagram uploaders (and optionally installs daily schedule)
"""

from __future__ import annotations

import argparse
import fcntl
import json
import logging
from logging.handlers import RotatingFileHandler
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

if hasattr(signal, "SIGHUP"):
    signal.signal(signal.SIGHUP, signal.SIG_IGN)

from gemini_timestamps import (
    generate_timestamps_for_channel,
    get_default_ai_provider,
    load_channel_queues,
    normalize_ai_provider,
    provider_display_name,
    push_channel_queue_to_mycliper,
)
from idea_scraper import load_idea_config, load_profile_data
from meta_uploader import load_meta_config
from shared_ledger import normalize_folder
from studio_uploader import load_config as load_yt_config

BASE_DIR = Path(__file__).resolve().parent
ONELINECLIPS_ROOT = BASE_DIR.parent.parent
MYCLIPER_DIR = ONELINECLIPS_ROOT / "mycliper"
MYCLIPER_PYTHON = MYCLIPER_DIR / ".venv" / "bin" / "python3"
LOG_DIR = BASE_DIR / "logs"


def setup_pipeline_logging(profile_id: str = "") -> logging.Logger:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger(f"pipeline_runner.{profile_id}" if profile_id else "pipeline_runner")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    if not logger.handlers:
        fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
        fh = RotatingFileHandler(
            LOG_DIR / "pipeline_runner.log",
            maxBytes=2 * 1024 * 1024,
            backupCount=2,
            encoding="utf-8",
        )
        fh.setFormatter(fmt)
        logger.addHandler(fh)
        if profile_id:
            pfh = RotatingFileHandler(
                LOG_DIR / f"pipeline_{profile_id}.log",
                maxBytes=1 * 1024 * 1024,
                backupCount=1,
                encoding="utf-8",
            )
            pfh.setFormatter(fmt)
            logger.addHandler(pfh)
        sh = logging.StreamHandler(sys.stdout)
        sh.setFormatter(fmt)
        logger.addHandler(sh)
    return logger


def resolve_channel_upload_targets(profile_id: str, pcfg: dict[str, Any]) -> dict[str, list[str]]:
    """
    Resolve which YouTube Studio & Meta/Instagram uploader profiles belong to this channel.
    Uses explicit `target_youtube_channels` / `target_meta_accounts` if set, otherwise matches
    by normalized output_folder == video_folder.
    """
    yt_cfg = load_yt_config()
    meta_cfg = load_meta_config()
    yt_map = yt_cfg.get("channels", {})
    meta_map = meta_cfg.get("accounts", {})

    explicit_yt = pcfg.get("target_youtube_channels")
    explicit_meta = pcfg.get("target_meta_accounts")

    out_folder = str(pcfg.get("output_folder") or "").strip()
    norm_out = normalize_folder(out_folder) if out_folder else ""

    if isinstance(explicit_yt, list):
        yt_targets = [cid for cid in explicit_yt if cid in yt_map]
    else:
        yt_targets = [
            cid
            for cid, c in yt_map.items()
            if norm_out and str(c.get("video_folder") or "").strip() and normalize_folder(c["video_folder"]) == norm_out
        ]

    if isinstance(explicit_meta, list):
        meta_targets = [aid for aid in explicit_meta if aid in meta_map]
    else:
        meta_targets = [
            aid
            for aid, a in meta_map.items()
            if norm_out and str(a.get("video_folder") or "").strip() and normalize_folder(a["video_folder"]) == norm_out
        ]

    return {"youtube": yt_targets, "instagram": meta_targets}


def _stream_subprocess(cmd: list[str], cwd: Path, logger: logging.Logger, prefix: str) -> int:
    proc = subprocess.Popen(
        cmd,
        cwd=str(cwd),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
        start_new_session=True,
    )
    assert proc.stdout is not None
    try:
        for line in proc.stdout:
            clean = line.rstrip()
            if clean:
                logger.info("[%s] %s", prefix, clean)
        return proc.wait()
    except BaseException:
        try:
            os.killpg(proc.pid, signal.SIGTERM)
            proc.wait(timeout=3)
        except Exception:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait(timeout=2)
            except Exception:
                pass
        raise
    finally:
        try:
            proc.stdout.close()
        except Exception:
            pass


def ensure_github_cloud_route(logger: logging.Logger | None = None) -> bool:
    """
    Ensures the GitHub Actions fast-internet download + auto-unzip route
    configured in `mycliper/.github_cloud_config.json` is active and that
    local `cookies.txt` is synced to GitHub secret `YT_COOKIES_TXT` before
    any pipeline or auto-bot run launches MyCliper.
    """
    log = logger or setup_pipeline_logging()
    cfg_path = MYCLIPER_DIR / ".github_cloud_config.json"
    if not cfg_path.exists():
        return False
    try:
        cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
        token = os.environ.get("GITHUB_TOKEN", "").strip() or str(cfg.get("github_token", "")).strip()
        if not (cfg.get("use_cloud_backend", False) and token):
            return False
        repo = str(cfg.get("repo", "dostoevskydmitrycyka/one-line-clipper"))
        log.info("[CloudRoute] Active -> %s (GitHub Actions download + auto-unzip)", repo)
        py_bin = str(MYCLIPER_PYTHON) if MYCLIPER_PYTHON.exists() else sys.executable
        res = subprocess.run(
            [
                py_bin,
                "-c",
                "import sys; from cloud_runner import sync_cookies_to_github; sys.exit(0 if sync_cookies_to_github(force=False) else 1)",
            ],
            cwd=str(MYCLIPER_DIR),
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        out = (res.stdout or "").strip()
        if out:
            log.info("[CloudRoute] %s", out.splitlines()[-1])
        if res.returncode != 0:
            err = (res.stderr or "").strip()
            log.warning("[CloudRoute] Cookie sync returned %d: %s", res.returncode, err or out)
        return True
    except Exception as exc:
        log.warning("[CloudRoute] Warning checking cloud route: %s", exc)
        return False


def launch_mycliper_ui(
    profile_id: str = "",
    ask_adjust: bool = True,
    auto_run: bool = False,
    from_pipeline: bool = True,
    skip_upload: bool = False,
    install_schedule: bool = False,
    output_dir: str = "",
    instance_name: str = "",
) -> subprocess.Popen[Any]:
    """Launch the offline MyCliper desktop UI preloaded with a channel's queue and/or specific output path."""
    py_bin = str(MYCLIPER_PYTHON) if MYCLIPER_PYTHON.exists() else sys.executable
    cmd = [py_bin, str(MYCLIPER_DIR / "studio_app.py")]
    if profile_id:
        cmd.extend(["--channel", profile_id])
    if output_dir:
        cmd.extend(["--output-dir", str(Path(output_dir).expanduser())])
    if instance_name:
        cmd.extend(["--name", instance_name])
    if auto_run:
        cmd.append("--auto-run")
    elif ask_adjust:
        cmd.append("--ask-adjust")
    if from_pipeline:
        cmd.append("--from-pipeline")
    if skip_upload:
        cmd.append("--skip-upload")
    if install_schedule:
        cmd.append("--install-schedule")
    ensure_github_cloud_route()
    return subprocess.Popen(
        cmd,
        cwd=str(MYCLIPER_DIR),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )


def run_channel_uploaders(
    profile_id: str,
    pcfg: dict[str, Any],
    install_schedule_after: bool = False,
    logger: logging.Logger | None = None,
) -> list[str]:
    """Trigger ONLY this particular channel's mapped YouTube & Meta uploaders."""
    log = logger or setup_pipeline_logging()
    targets = resolve_channel_upload_targets(profile_id, pcfg)
    yt_targets = targets["youtube"]
    meta_targets = targets["instagram"]
    log.info("[%s] Routing uploaders -> YouTube=%s, Instagram=%s", profile_id, yt_targets, meta_targets)

    ran_targets: list[str] = []
    for cid in yt_targets:
        if install_schedule_after:
            _stream_subprocess(
                [sys.executable, str(BASE_DIR / "studio_uploader.py"), "--install-schedule", "--channel", cid],
                cwd=BASE_DIR,
                logger=log,
                prefix=f"yt-sched:{cid}",
            )
        rc = _stream_subprocess(
            [sys.executable, str(BASE_DIR / "studio_uploader.py"), "--run-now", "--channel", cid],
            cwd=BASE_DIR,
            logger=log,
            prefix=f"yt-upload:{cid}",
        )
        if rc != 0:
            log.error("[%s] YouTube uploader '%s' exited with code %d.", profile_id, cid, rc)
        else:
            ran_targets.append(f"youtube:{cid}")

    for aid in meta_targets:
        if install_schedule_after:
            _stream_subprocess(
                [sys.executable, str(BASE_DIR / "meta_uploader.py"), "--install-schedule", "--account", aid],
                cwd=BASE_DIR,
                logger=log,
                prefix=f"ig-sched:{aid}",
            )
        rc = _stream_subprocess(
            [sys.executable, str(BASE_DIR / "meta_uploader.py"), "--run-now", "--account", aid],
            cwd=BASE_DIR,
            logger=log,
            prefix=f"ig-upload:{aid}",
        )
        if rc != 0:
            log.error("[%s] Meta uploader '%s' exited with code %d.", profile_id, aid, rc)
        else:
            ran_targets.append(f"instagram:{aid}")

    if not yt_targets and not meta_targets:
        out_folder = str(pcfg.get("output_folder") or "").strip()
        log.warning("[%s] No YouTube/Meta uploader channel matched output folder '%s'.", profile_id, out_folder)
    return ran_targets


def _notify_macos(title: str, message: str) -> None:
    if sys.platform != "darwin":
        return
    try:
        safe_t = str(title or "").replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ").strip()
        safe_m = str(message or "").replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ").strip()
        subprocess.run(
            ["osascript", "-e", f'display notification "{safe_m}" with title "{safe_t}"'],
            check=False,
            capture_output=True,
            timeout=5,
        )
    except Exception:
        pass


def _is_cloud_clipper_enabled() -> bool:
    cfg_path = MYCLIPER_DIR / ".github_cloud_config.json"
    if not cfg_path.exists():
        return False
    try:
        cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
        token = os.environ.get("GITHUB_TOKEN", "").strip() or str(cfg.get("github_token", "")).strip()
        return bool(cfg.get("use_cloud_clipper", True) and token)
    except Exception:
        return False


_CQ_THREAD_LOCK = threading.Lock()


def _mark_queue_item_status(profile_id: str, url: str, status: str) -> None:
    cq_path = BASE_DIR / "channel_queues.json"
    if not cq_path.exists():
        return
    lock_path = BASE_DIR / ".channel_queues.lock"
    target_url = url.strip()
    if not target_url:
        return
    with _CQ_THREAD_LOCK:
        try:
            with lock_path.open("a+", encoding="utf-8") as lf:
                fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
                try:
                    doc = json.loads(cq_path.read_text(encoding="utf-8"))
                    q = doc.get("queues", {}).get(profile_id)
                    if not q:
                        return
                    changed = False
                    for it in q.get("items", []):
                        if str(it.get("url", "")).strip() == target_url and it.get("status") != status:
                            it["status"] = status
                            changed = True
                    if changed:
                        fd, tmp_name = tempfile.mkstemp(prefix=".cq_", suffix=".tmp", dir=str(cq_path.parent))
                        try:
                            with os.fdopen(fd, "w", encoding="utf-8") as tf:
                                json.dump(doc, tf, indent=2, ensure_ascii=False)
                            os.replace(tmp_name, cq_path)
                        except BaseException:
                            try:
                                os.unlink(tmp_name)
                            except OSError:
                                pass
                            raise
                finally:
                    fcntl.flock(lf.fileno(), fcntl.LOCK_UN)
        except Exception:
            pass


def run_github_cloud_clipper(
    profile_id: str,
    ch_q: dict[str, Any],
    pending_clip_items: list[dict[str, Any]],
    output_folder: str,
    logger: logging.Logger,
) -> dict[str, Any]:
    """Dispatch 1 parallel GitHub Actions runner per video (zero local clipping compute)."""
    if str(MYCLIPER_DIR) not in sys.path:
        sys.path.insert(0, str(MYCLIPER_DIR))
    from cloud_runner import dispatch_and_collect_cloud_videos

    target_dir = Path(output_folder).expanduser()
    subfolder_mode = bool(ch_q.get("subfolder_per_video", False))
    marked_urls: set[str] = set()
    marked_lock = threading.Lock()

    def _on_done(item_res: dict[str, Any]) -> None:
        u = str(item_res.get("url", "")).strip()
        if not u:
            return
        new_status = "clipped" if item_res.get("ok") else "error"
        key = f"{u}|{new_status}"
        with marked_lock:
            if key in marked_urls:
                return
            marked_urls.add(key)
        _mark_queue_item_status(profile_id, u, new_status)

    res = dispatch_and_collect_cloud_videos(
        items=pending_clip_items,
        dest_dir=target_dir,
        channel_id=profile_id,
        subfolder_per_video=subfolder_mode,
        logger_fn=lambda msg: logger.info("[%s] %s", profile_id, msg),
        on_item_done=_on_done,
    )
    for item_res in res.get("results", []):
        _on_done(item_res)

    if res.get("yt_auth_issue"):
        _notify_macos(
            "OneLineClips: Refresh YT Cookies",
            "YouTube blocked a GitHub runner. Open MyCliper and click 'Push Cookies -> GitHub'.",
        )
    elif res.get("failed", 0) > 0:
        _notify_macos(
            "OneLineClips: Cloud Clip Warning",
            f"{res['failed']} video(s) failed after 3 retries on GitHub ({profile_id}).",
        )
    return res


def run_channel_pipeline(
    profile_id: str,
    video_ids: list[str] | None = None,
    gemini_profile_id: str | None = None,
    provider: str | None = None,
    generate_missing_gemini: bool = True,
    install_schedule_after: bool = False,
    skip_upload: bool = False,
    headless: bool = False,
    auto_pilot: bool = False,
    upload_only: bool = False,
    cloud_clip: bool = False,
    dispatch_only: bool = False,
    local_ui: bool = False,
    logger: logging.Logger | None = None,
) -> dict[str, Any]:
    log = logger or setup_pipeline_logging()
    idea_cfg = load_idea_config()
    pcfg = idea_cfg.get("profiles", {}).get(profile_id)
    if not pcfg:
        raise ValueError(f"Unknown channel profile '{profile_id}'")

    ch_name = pcfg.get("name", profile_id)
    if upload_only:
        log.info("[%s] === Running Channel Uploaders (%s) ===", profile_id, ch_name)
        ran_targets = run_channel_uploaders(profile_id, pcfg, install_schedule_after=install_schedule_after, logger=log)
        log.info("[%s] === Uploaders Completed (%s) ===", profile_id, ran_targets or "done")
        return {"ok": True, "uploaded_targets": ran_targets}

    log.info("[%s] === Starting Full Channel Pipeline (%s) ===", profile_id, ch_name)

    # 1. Generate Gemini timestamps if any approved videos are missing timestamps (or requested video_ids)
    if generate_missing_gemini:
        pdata = load_profile_data(profile_id)
        approved = [it for it in pdata.get("items", {}).values() if it.get("status") == "approved"]
        if video_ids:
            wanted = set(video_ids)
            needs_gem = [it for it in approved if it.get("video_id") in wanted and not it.get("generated_timestamps")]
        else:
            needs_gem = [it for it in approved if not it.get("generated_timestamps")]

        if needs_gem:
            active_prov = normalize_ai_provider(provider, fallback=get_default_ai_provider())
            prov_label = provider_display_name(active_prov)
            log.info("[%s] Step 1/3: Generating %s timestamps for %d approved video(s)...", profile_id, prov_label, len(needs_gem))
            gem_res = generate_timestamps_for_channel(
                profile_id=profile_id,
                video_ids=[it["video_id"] for it in needs_gem],
                gemini_profile_id=gemini_profile_id or None,
                provider=provider or None,
                sync_to_mycliper=True,
                logger=log,
            )
            log.info("[%s] %s step result: %s", profile_id, prov_label, gem_res)
        else:
            log.info("[%s] Step 1/3: All queued/approved videos already have timestamps.", profile_id)

    # Check if there is anything ready to clip in this channel's routed queue
    qdoc = load_channel_queues()
    ch_q = qdoc.get("queues", {}).get(profile_id, {})
    pending_clip_items = [
        it
        for it in ch_q.get("items", [])
        if str(it.get("url", "")).strip()
        and str(it.get("timestamps", "")).strip()
        and str(it.get("status", "ready")).lower() != "clipped"
    ]
    if not pending_clip_items:
        log.warning("[%s] No unclipped items in channel queue. Nothing to clip.", profile_id)
        return {"ok": False, "message": "Channel queue has no pending items to clip."}

    # 2. Route clipping: GitHub Cloud Clipper (zero local compute) vs Local UI / Headless
    use_gh_clipper = bool((cloud_clip or (not local_ui and _is_cloud_clipper_enabled())))
    sync_info = push_channel_queue_to_mycliper(profile_id)
    target_out = str(ch_q.get("output_folder") or sync_info["output_folder"])

    if use_gh_clipper and not local_ui:
        if dispatch_only:
            if str(MYCLIPER_DIR) not in sys.path:
                sys.path.insert(0, str(MYCLIPER_DIR))
            from cloud_runner import dispatch_cloud_videos_only

            log.info(
                "[%s] Step 2/2: Dispatching %d video(s) to GitHub Cloud (fire-and-forget; 7-day storage) -> %s",
                profile_id,
                len(pending_clip_items),
                target_out,
            )
            disp_res = dispatch_cloud_videos_only(
                items=pending_clip_items,
                channel_id=profile_id,
                subfolder_per_video=bool(ch_q.get("subfolder_per_video", False)),
                logger_fn=lambda msg: log.info("[%s] %s", profile_id, msg),
            )
            log.info(
                "[%s] Dispatched %d video(s). Safe to put Mac to sleep — cloud_collector will auto-download & auto-upload when back online.",
                profile_id,
                disp_res.get("dispatched", 0),
            )
            return {"ok": True, "dispatched": disp_res.get("dispatched", 0), "dispatch_only": True, "uploaded_targets": []}
        log.info(
            "[%s] Step 2/3: Dispatching %d video(s) to GitHub Actions Cloud Clipper (1 parallel runner/video) -> %s",
            profile_id,
            len(pending_clip_items),
            target_out,
        )
        cloud_res = run_github_cloud_clipper(
            profile_id=profile_id,
            ch_q=ch_q,
            pending_clip_items=pending_clip_items,
            output_folder=target_out,
            logger=log,
        )
        if not cloud_res.get("ok") and cloud_res.get("extracted_total", 0) == 0:
            raise RuntimeError(
                f"GitHub Cloud Clipper failed for all {cloud_res.get('failed', 0)} video(s). Check pipeline log."
            )
        if skip_upload:
            log.info("[%s] Step 3/3: Skipped upload (--skip-upload). Clips ready in %s", profile_id, target_out)
            return {
                "ok": True,
                "cloud_clipped": cloud_res.get("completed", 0),
                "extracted_total": cloud_res.get("extracted_total", 0),
                "uploaded_targets": [],
            }
        ran_targets = run_channel_uploaders(profile_id, pcfg, install_schedule_after=install_schedule_after, logger=log)
        log.info("[%s] === Cloud Pipeline Completed (%s) ===", profile_id, ran_targets or "clips ready")
        return {
            "ok": True,
            "cloud_clipped": cloud_res.get("completed", 0),
            "extracted_total": cloud_res.get("extracted_total", 0),
            "uploaded_targets": ran_targets,
        }

    if not headless:
        log.info("[%s] Step 2/3: Opening MyCliper UI -> %s (%d video(s))...", profile_id, sync_info["output_folder"], len(pending_clip_items))
        launch_mycliper_ui(
            profile_id=profile_id,
            ask_adjust=not auto_pilot,
            auto_run=auto_pilot,
            from_pipeline=True,
            skip_upload=skip_upload,
            install_schedule=install_schedule_after,
        )
        if auto_pilot:
            log.info("[%s] MyCliper UI launched in Auto Pilot mode (no adjust prompt; auto-running queue).", profile_id)
        else:
            log.info("[%s] MyCliper UI launched! Waiting for user adjustment/run inside MyCliper.", profile_id)
        return {"ok": True, "launched_ui": True, "auto_pilot": auto_pilot, "queued": len(pending_clip_items), "uploaded_targets": []}

    log.info("[%s] Step 2/3: Running Headless MyCliper locally -> %s (%d video(s))...", profile_id, sync_info["output_folder"], len(pending_clip_items))

    py_bin = str(MYCLIPER_PYTHON) if MYCLIPER_PYTHON.exists() else sys.executable
    clip_rc = _stream_subprocess(
        [py_bin, str(MYCLIPER_DIR / "headless_queue.py"), "--channel", profile_id],
        cwd=MYCLIPER_DIR,
        logger=log,
        prefix=f"clipper:{profile_id}",
    )
    if clip_rc != 0:
        raise RuntimeError(f"Headless MyCliper exited with code {clip_rc}. Check pipeline log.")

    if skip_upload:
        log.info("[%s] Step 3/3: Skipped upload (--skip-upload).", profile_id)
        return {"ok": True, "clipped": len(pending_clip_items), "uploaded_targets": []}

    # 3. Trigger ONLY this particular channel's mapped uploader(s) & optional daily scheduler
    ran_targets = run_channel_uploaders(profile_id, pcfg, install_schedule_after=install_schedule_after, logger=log)

    log.info("[%s] === Pipeline Completed (%s) ===", profile_id, ran_targets or "clips ready")
    return {"ok": True, "clipped": len(pending_clip_items), "uploaded_targets": ran_targets}


def main() -> None:
    parser = argparse.ArgumentParser(description="Run full Idea -> Gemini -> Clipper -> Uploader pipeline for a channel.")
    parser.add_argument("--profile", required=True, help="Channel/Idea profile ID (e.g. scraper_1)")
    parser.add_argument("--videos", type=str, default="", help="Optional comma-separated approved video IDs")
    parser.add_argument("--gemini-profile", type=str, default="", help="Preferred AI Chrome profile")
    parser.add_argument("--provider", type=str, default="", choices=("", "claude", "gemini"), help="AI provider (claude or gemini); defaults to last used")
    parser.add_argument("--no-gemini", action="store_true", help="Skip Gemini step and only clip+upload existing queue")
    parser.add_argument("--install-schedule", action="store_true", help="Also enable macOS daily schedule on target uploader(s)")
    parser.add_argument("--skip-upload", action="store_true", help="Only run Gemini + Clipper")
    parser.add_argument("--headless", action="store_true", help="Run headless_queue.py instead of opening MyCliper UI")
    parser.add_argument("--auto-pilot", action="store_true", help="Launch MyCliper UI and auto-run queue without asking for adjustments")
    parser.add_argument("--cloud-clip", action="store_true", help="Dispatch clipping to GitHub Actions (1 parallel runner/video, zero local compute)")
    parser.add_argument("--dispatch-only", action="store_true", help="Dispatch to GitHub Cloud and exit immediately (7-day storage; cloud_collector auto-downloads & uploads later)")
    parser.add_argument("--local-ui", action="store_true", help="Force opening local MyCliper UI instead of GitHub Cloud Clipper")
    parser.add_argument("--upload-only", action="store_true", help="Only run mapped YouTube/Instagram uploaders")
    args = parser.parse_args()

    log = setup_pipeline_logging(args.profile)
    if sys.platform == "darwin" and Path("/usr/bin/caffeinate").exists():
        try:
            subprocess.Popen(
                ["/usr/bin/caffeinate", "-dims", "-w", str(os.getpid())],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        except Exception:
            pass
    vids = [v.strip() for v in args.videos.split(",") if v.strip()] if args.videos else None
    try:
        res = run_channel_pipeline(
            profile_id=args.profile,
            video_ids=vids,
            gemini_profile_id=args.gemini_profile or None,
            provider=args.provider or None,
            generate_missing_gemini=not args.no_gemini,
            install_schedule_after=args.install_schedule,
            skip_upload=args.skip_upload,
            headless=args.headless,
            auto_pilot=args.auto_pilot,
            upload_only=args.upload_only,
            cloud_clip=args.cloud_clip or args.dispatch_only,
            dispatch_only=args.dispatch_only,
            local_ui=args.local_ui,
            logger=log,
        )
        if not res.get("ok"):
            sys.exit(1)
    except Exception as exc:
        log.error("[%s] Pipeline failed: %s", args.profile, exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
