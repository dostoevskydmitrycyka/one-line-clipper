#!/usr/bin/env python3
"""
cloud_collector.py - Automatic background collector for finished GitHub Actions clips.

Workflow:
  1. Videos are approved and dispatched to GitHub Actions (7-day artifact retention).
  2. You can put your Mac to sleep or shut it down immediately — GitHub clips & stores everything.
  3. Whenever your Mac is awake & online (run every 5 min + at login via LaunchAgent), this script:
     - Checks GitHub for any finished, unexpired `mycliper-clips-*` artifacts not yet extracted.
     - Skips any run that is already actively downloading (fresh `.progress.json` < 120s old).
     - Downloads & unzips each artifact cleanly into its channel's specific output folder
       (`scraper_1` -> vbhaiya clips, `scraper_2` -> gaming clips, `scraper_3` -> fin clips, ...).
     - Marks the video `clipped` in `channel_queues.json` and deletes the GitHub artifact
       ONLY after clean extraction.
     - Auto-upload starts immediately:
       * If AutoHub UI (`127.0.0.1:8765`) is running with `auto_uploader.enabled=true`,
         its 20s folder watcher automatically detects the new clips and starts uploading.
       * If AutoHub UI is NOT running, triggers `pipeline_runner.py --profile <ch> --upload-only`
         for each channel that received new clips.
"""

from __future__ import annotations

import fcntl
import json
import logging
from logging.handlers import RotatingFileHandler
import os
import socket
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

BASE_DIR = Path(__file__).resolve().parent
ONELINECLIPS_ROOT = BASE_DIR.parent.parent
MYCLIPER_DIR = ONELINECLIPS_ROOT / "mycliper"
LOG_DIR = BASE_DIR / "logs"
LOCK_FILE = LOG_DIR / "cloud_collector.lock"
CQ_PATH = BASE_DIR / "channel_queues.json"
AUTO_UPLOAD_CFG = BASE_DIR / "auto_uploader.json"

if str(MYCLIPER_DIR) not in sys.path:
    sys.path.insert(0, str(MYCLIPER_DIR))


def setup_logger() -> logging.Logger:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("cloud_collector")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    if not logger.handlers:
        fmt = logging.Formatter("%(asctime)s [%(levelname)s] [collector] %(message)s")
        fh = RotatingFileHandler(
            LOG_DIR / "cloud_collector.log",
            maxBytes=1 * 1024 * 1024,
            backupCount=1,
            encoding="utf-8",
        )
        fh.setFormatter(fmt)
        logger.addHandler(fh)
        sh = logging.StreamHandler(sys.stdout)
        sh.setFormatter(fmt)
        logger.addHandler(sh)
    return logger


def _github_reachable(timeout: float = 4.0) -> bool:
    try:
        with socket.create_connection(("api.github.com", 443), timeout=timeout):
            return True
    except OSError:
        return False


def _autohub_ui_running(timeout: float = 1.0) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", 8765), timeout=timeout):
            return True
    except OSError:
        return False


def _is_download_active(out_dir: Path, run_id: int, max_age_s: float = 120.0) -> bool:
    prog_file = out_dir / f".cloud_clips_{run_id}.progress.json"
    if not prog_file.exists():
        return False
    try:
        age = time.time() - prog_file.stat().st_mtime
        if age > max_age_s:
            return False
        data = json.loads(prog_file.read_text(encoding="utf-8"))
        return str(data.get("status", "")).lower() in ("downloading", "extracting")
    except Exception:
        return False


def _has_any_active_download(out_dir: Path, max_age_s: float = 120.0) -> bool:
    for prog_file in out_dir.glob(".cloud_clips_*.progress.json"):
        try:
            if (time.time() - prog_file.stat().st_mtime) > max_age_s:
                continue
            data = json.loads(prog_file.read_text(encoding="utf-8"))
            if str(data.get("status", "")).lower() in ("downloading", "extracting"):
                return True
        except Exception:
            continue
    return False


def _auto_upload_enabled() -> bool:
    if not AUTO_UPLOAD_CFG.exists():
        return True
    try:
        cfg = json.loads(AUTO_UPLOAD_CFG.read_text(encoding="utf-8"))
        return bool(cfg.get("enabled", True))
    except Exception:
        return True


def _load_queues() -> dict[str, Any]:
    if not CQ_PATH.exists():
        return {}
    try:
        return dict(json.loads(CQ_PATH.read_text(encoding="utf-8")).get("queues", {}))
    except Exception:
        return {}


def _mark_clipped(channel_id: str, video_url: str) -> None:
    if not (channel_id and video_url and CQ_PATH.exists()):
        return
    lock_path = BASE_DIR / ".channel_queues.lock"
    target_url = video_url.strip()
    try:
        with lock_path.open("a+", encoding="utf-8") as lf:
            fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
            try:
                doc = json.loads(CQ_PATH.read_text(encoding="utf-8"))
                changed = False
                for it in doc.get("queues", {}).get(channel_id, {}).get("items", []):
                    if str(it.get("url", "")).strip() == target_url and it.get("status") != "clipped":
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
    except Exception:
        pass


def _notify_macos(title: str, message: str) -> None:
    if sys.platform != "darwin":
        return
    try:
        safe_t = title.replace('"', "'")
        safe_m = message.replace('"', "'")
        subprocess.run(
            ["osascript", "-e", f'display notification "{safe_m}" with title "{safe_t}"'],
            check=False,
            capture_output=True,
            timeout=5,
        )
    except Exception:
        pass


def run_once(logger: logging.Logger) -> dict[str, Any]:
    import cloud_runner

    if not _github_reachable():
        return {"ok": True, "offline": True, "collected": 0, "channels_updated": []}

    cfg = cloud_runner.load_cloud_config()
    repo = str(cfg.get("repo", cloud_runner.DEFAULT_REPO))
    workflow = str(cfg.get("workflow", cloud_runner.DEFAULT_WORKFLOW))
    token = os.environ.get("GITHUB_TOKEN", "").strip() or str(cfg.get("github_token", "")).strip()
    if not token:
        return {"ok": False, "error": "No GitHub token configured.", "collected": 0, "channels_updated": []}

    queues = _load_queues()
    meta_map: dict[int, dict[str, Any]] = {}
    if cloud_runner.RUNS_STATE_FILE.exists():
        try:
            raw_runs = json.loads(cloud_runner.RUNS_STATE_FILE.read_text(encoding="utf-8")).get("runs", {})
            meta_map = {int(k): v for k, v in raw_runs.items() if str(k).isdigit() and isinstance(v, dict)}
        except Exception:
            meta_map = {}

    try:
        recent_runs = cloud_runner._list_recent_runs(repo, workflow, token, per_page=50)
    except Exception as exc:
        logger.warning("Could not list GitHub Actions runs: %s", exc)
        return {"ok": False, "error": str(exc), "collected": 0, "channels_updated": []}

    default_dest = cloud_runner.resolve_local_output_dir(cfg)
    collected_count = 0
    channels_updated: set[str] = set()
    collected_run_ids: set[int] = set()

    # 1. Primary path: collect completed clip folders from Backblaze B2 (`clips/<target_folder>/<job_id>/`)
    b2_mod = getattr(cloud_runner, "b2_storage", None)
    if b2_mod is not None and b2_mod.is_configured():
        try:
            for manifest in b2_mod.list_manifests("clips/"):
                m_meta = manifest.get("meta") if isinstance(manifest.get("meta"), dict) else {}
                prefix = str(manifest.get("prefix") or "")
                rid = int(m_meta.get("run_id") or 0)
                if not prefix:
                    continue
                if rid and int(meta_map.get(rid, {}).get("extracted", 0) or 0) > 0:
                    continue
                r_ch = str(m_meta.get("channel_id") or meta_map.get(rid, {}).get("channel_id") or "")
                target_folder = str(m_meta.get("target_folder") or meta_map.get(rid, {}).get("target_folder") or "")
                q_info = queues.get(r_ch) or {}
                if q_info.get("output_folder"):
                    out_dir = Path(q_info["output_folder"]).expanduser()
                else:
                    matched = cloud_runner._match_queue_folder_by_slug(queues, target_folder)
                    if matched:
                        r_ch = r_ch or matched[0]
                        out_dir = matched[1]
                    else:
                        out_dir = default_dest
                out_dir.mkdir(parents=True, exist_ok=True)
                if (rid and _is_download_active(out_dir, rid)) or _has_any_active_download(out_dir):
                    logger.info("Skipping B2 prefix %s — active download in progress in %s.", prefix, out_dir.name)
                    continue
                label = str(m_meta.get("video_title") or prefix)[:60]
                logger.info("Collecting finished B2 clips '%s' (%s) -> %s", label, prefix, out_dir)
                try:
                    cnt = cloud_runner._download_b2_prefix_with_marker(
                        prefix, out_dir, run_id=rid, log_fn=lambda m: logger.info("%s", m)
                    )
                except Exception as exc:
                    logger.error("Failed pulling B2 prefix %s (will retry next tick): %s", prefix, exc)
                    continue
                if cnt > 0:
                    if rid:
                        collected_run_ids.add(rid)
                        cloud_runner._record_run_state(
                            rid,
                            status="completed",
                            conclusion="success",
                            extracted=cnt,
                            error_summary="",
                            b2_prefix=prefix,
                            target_folder=target_folder,
                        )
                    _mark_clipped(r_ch, str(m_meta.get("video_url") or meta_map.get(rid, {}).get("video_url") or ""))
                    collected_count += 1
                    if r_ch:
                        channels_updated.add(r_ch)
                    logger.info("Extracted %d file(s) from B2 for '%s' -> %s", cnt, label, out_dir)
        except Exception as b2_exc:
            logger.warning("B2 clip scan warning: %s", b2_exc)

    for run in recent_runs:
        if run.get("status") != "completed" or run.get("conclusion") != "success":
            continue
        rid = int(run.get("id", 0) or 0)
        if not rid or rid in collected_run_ids:
            continue
        meta = meta_map.get(rid, {})
        if int(meta.get("extracted", 0) or 0) > 0:
            continue
        if meta.get("no_artifacts_checked"):
            continue
        # Skip runs older than 7.5 days (GitHub Actions artifacts expire after 7 days)
        created_at = str(run.get("created_at") or "").strip()
        if created_at:
            try:
                created_dt = datetime.fromisoformat(created_at.replace("Z", "+00:00"))
                if (datetime.now(timezone.utc) - created_dt).total_seconds() > 7.5 * 86400:
                    continue
            except Exception:
                pass

        r_ch = str(meta.get("channel_id") or "")
        q_info = queues.get(r_ch) or {}
        out_dir = Path(q_info.get("output_folder") or default_dest).expanduser()
        out_dir.mkdir(parents=True, exist_ok=True)

        # Skip while this run or any other download into the same folder is already active
        if _is_download_active(out_dir, rid) or _has_any_active_download(out_dir):
            logger.info("Skipping Run #%d — active download already in progress in %s.", rid, out_dir.name)
            continue

        try:
            art_data = json.loads(
                cloud_runner._gh_request(f"https://api.github.com/repos/{repo}/actions/runs/{rid}/artifacts", token).decode("utf-8")
            )
            artifacts = [
                a for a in art_data.get("artifacts", [])
                if not a.get("expired")
                and (a.get("name") == cloud_runner.ARTIFACT_NAME or str(a.get("name", "")).startswith(f"{cloud_runner.ARTIFACT_NAME}-"))
            ]
        except Exception as exc:
            logger.warning("Could not check artifacts for Run #%d: %s", rid, exc)
            continue
        if not artifacts:
            try:
                cloud_runner._record_run_state(rid, no_artifacts_checked=True)
            except Exception:
                pass
            continue

        art_name = str(artifacts[0].get("name") or "")
        label = str(meta.get("video_title") or art_name or f"Run #{rid}")[:60]
        logger.info("Collecting finished cloud artifact '%s' (Run #%d) -> %s", label, rid, out_dir)
        try:
            cnt = cloud_runner.download_and_extract_artifact(
                repo, rid, token, out_dir, artifact_name=art_name, force_fresh=True
            )
        except Exception as exc:
            logger.error("Failed downloading Run #%d (will retry next tick; artifact stays on GitHub): %s", rid, exc)
            continue

        if cnt > 0:
            cloud_runner._record_run_state(rid, status="completed", conclusion="success", extracted=cnt, error_summary="")
            _mark_clipped(r_ch, str(meta.get("video_url") or ""))
            collected_count += 1
            if r_ch:
                channels_updated.add(r_ch)
            logger.info("Extracted %d file(s) for '%s' (Run #%d) -> %s", cnt, label, rid, out_dir)

    if collected_count > 0:
        ch_list = sorted(channels_updated)
        _notify_macos(
            "OneLineClips: Clips Downloaded",
            f"Collected {collected_count} video(s) from GitHub ({', '.join(ch_list) or 'default'}).",
        )
        if _auto_upload_enabled() and ch_list:
            if _autohub_ui_running():
                logger.info(
                    "AutoHub UI is running (auto_uploader enabled) — its watcher will auto-upload for: %s",
                    ch_list,
                )
            else:
                for ch_id in ch_list:
                    logger.info("AutoHub UI is offline — triggering uploaders directly for '%s'...", ch_id)
                    subprocess.run(
                        [sys.executable, str(BASE_DIR / "pipeline_runner.py"), "--profile", ch_id, "--upload-only"],
                        cwd=str(BASE_DIR),
                        check=False,
                    )

    return {"ok": True, "collected": collected_count, "channels_updated": sorted(channels_updated)}


def main() -> int:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    logger = setup_logger()
    with LOCK_FILE.open("a+", encoding="utf-8") as lf:
        try:
            fcntl.flock(lf.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 0
        try:
            res = run_once(logger)
            return 0 if res.get("ok") else 1
        finally:
            fcntl.flock(lf.fileno(), fcntl.LOCK_UN)


if __name__ == "__main__":
    raise SystemExit(main())
