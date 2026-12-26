#!/usr/bin/env python3
"""
yt_cookie_helper.py - Subprocess-safe helper for AutoHub UI to share
MyCliper's YouTube login browser, cookies.txt export, and GitHub secret sync.

Always invoked via `mycliper/.venv/bin/python3` so importing `yt_downloader`
never calls os.execv() inside the caller server process.
"""

from __future__ import annotations

import json
import os
import signal
import sys
import time
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
SESSION_FILE = BASE_DIR / ".yt_login_session.json"
COOKIES_FILE = BASE_DIR / "cookies.txt"

os.environ["_INSIDE_MYCLIPER_VENV"] = "1"
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def _load_session() -> dict:
    if not SESSION_FILE.exists():
        return {}
    try:
        return json.loads(SESSION_FILE.read_text(encoding="utf-8"))
    except Exception:
        return {}


def _emit(obj: dict) -> None:
    print(json.dumps(obj, ensure_ascii=False), flush=True)


def cmd_launch() -> int:
    from yt_downloader import YT_CHROME_PROFILE_DIR, launch_youtube_login_browser

    prev = _load_session()
    if prev.get("pid") and _pid_alive(int(prev["pid"])):
        _emit({
            "ok": True,
            "already_open": True,
            "browser_name": prev.get("browser_name", "chrome"),
            "pid": int(prev["pid"]),
            "message": "YouTube Sign-In window is already open. Sign in there, then click 'Save Cookies & Push → GitHub'.",
        })
        return 0

    proc, browser_name, err = launch_youtube_login_browser(YT_CHROME_PROFILE_DIR)
    if not proc or not browser_name:
        _emit({"ok": False, "error": err or "Could not launch Chrome."})
        return 1

    session = {
        "pid": int(proc.pid),
        "browser_name": str(browser_name),
        "cdp_port": getattr(proc, "_cdp_port", None),
        "started_at": time.time(),
    }
    SESSION_FILE.write_text(json.dumps(session, indent=2), encoding="utf-8")
    _emit({
        "ok": True,
        "browser_name": browser_name,
        "pid": int(proc.pid),
        "message": f"Opened YouTube Sign-In in {browser_name} (shared MyCliper profile). Sign in, then click 'Save Cookies & Push → GitHub'.",
    })
    return 0


def cmd_save() -> int:
    from yt_downloader import YT_CHROME_PROFILE_DIR, export_youtube_cookies_from_profile
    from cloud_runner import sync_cookies_to_github, _has_youtube_login_info

    sess = _load_session()
    browser_name = str(sess.get("browser_name") or "chrome")
    cdp_port = sess.get("cdp_port")
    ok, count, msg = export_youtube_cookies_from_profile(
        YT_CHROME_PROFILE_DIR,
        COOKIES_FILE,
        browser_name,
        cdp_port=cdp_port,
    )
    if not ok and not _has_youtube_login_info(COOKIES_FILE):
        _emit({
            "ok": False,
            "error": msg or "No signed-in YouTube cookies found yet. Finish signing in first, then click Save again.",
        })
        return 1

    pid = int(sess.get("pid") or 0)
    if pid and _pid_alive(pid):
        try:
            os.kill(pid, signal.SIGTERM)
        except OSError:
            pass
    SESSION_FILE.unlink(missing_ok=True)

    synced = bool(sync_cookies_to_github(force=True))
    _emit({
        "ok": synced,
        "count": int(count),
        "synced_to_github": synced,
        "message": (
            f"Saved {count} YouTube cookie(s) and synced to GitHub secret YT_COOKIES_TXT!"
            if synced
            else f"Saved {count} cookie(s) locally, but GitHub secret sync failed — click 'Push Cookies → GitHub' to retry."
        ),
    })
    return 0 if synced else 1


def cmd_push() -> int:
    from yt_downloader import YT_CHROME_PROFILE_DIR, export_youtube_cookies_from_profile
    from cloud_runner import sync_cookies_to_github, _has_youtube_login_info

    restored_msg = ""
    if (
        not COOKIES_FILE.exists()
        or COOKIES_FILE.stat().st_size == 0
        or not _has_youtube_login_info(COOKIES_FILE)
    ) and YT_CHROME_PROFILE_DIR.exists():
        ok_exp, cnt_exp, _ = export_youtube_cookies_from_profile(YT_CHROME_PROFILE_DIR, COOKIES_FILE)
        if ok_exp:
            restored_msg = f" (re-exported {cnt_exp} cookies from Chrome profile)"

    if not COOKIES_FILE.exists() or COOKIES_FILE.stat().st_size == 0:
        _emit({
            "ok": False,
            "error": "No cookies.txt found. Click '🔑 Login to YouTube' first.",
        })
        return 1

    synced = bool(sync_cookies_to_github(force=True))
    has_li = bool(_has_youtube_login_info(COOKIES_FILE))
    if synced:
        _emit({
            "ok": True,
            "has_login_info": has_li,
            "synced_to_github": True,
            "size_bytes": COOKIES_FILE.stat().st_size,
            "message": f"YT cookies synced to GitHub secret YT_COOKIES_TXT!{restored_msg}",
        })
        return 0
    _emit({
        "ok": False,
        "has_login_info": has_li,
        "synced_to_github": False,
        "error": "Could not sync cookies.txt to GitHub. Check PyNaCl & GitHub token in mycliper/.github_cloud_config.json.",
    })
    return 1


def main() -> int:
    mode = (sys.argv[1] if len(sys.argv) > 1 else "").strip().lower()
    if mode == "launch":
        return cmd_launch()
    if mode == "save":
        return cmd_save()
    if mode == "push":
        return cmd_push()
    _emit({"ok": False, "error": f"Unknown mode: {mode}"})
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
