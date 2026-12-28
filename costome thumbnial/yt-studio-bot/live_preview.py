"""Live Preview Box & macOS Notification helper for yt-studio-bot.

Lets YouTube Studio, Meta Business Suite, and Gemini Chrome profiles run in
non-intrusive background (headless) mode while streaming lightweight JPEG
snapshots into logs/live_previews/ so the AutoHub Web UI can show every active
profile side-by-side inside a preview box without stealing window focus.
"""

from __future__ import annotations

import json
import os
import re
import signal
import socket
import subprocess
import sys
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any

BOT_DIR = Path(__file__).resolve().parent
PREVIEW_DIR = BOT_DIR / "logs" / "live_previews"
_SAFE_KEY_RE = re.compile(r"[^a-zA-Z0-9_-]+")
_CONFIG_CACHE: dict[str, tuple[int, int, dict[str, Any]]] = {}
_CONFIG_CACHE_LOCK = threading.Lock()
_CHROME_PID_CACHE: dict[int, tuple[float, bool]] = {}
_CHROME_PID_CACHE_LOCK = threading.Lock()
_CHROME_PID_CACHE_TTL = 3.0


def make_preview_key(bot: str, profile_id: str) -> str:
    b = _SAFE_KEY_RE.sub("_", str(bot or "bot").strip().lower()).strip("_") or "bot"
    p = _SAFE_KEY_RE.sub("_", str(profile_id or "default").strip()).strip("_") or "default"
    return f"{b}_{p}"


def resolve_headless(
    global_cfg: dict[str, Any] | None,
    profile_cfg: dict[str, Any] | None = None,
    default: bool = True,
) -> bool:
    """Resolve per-profile headless ('box mode') flag, falling back to global config."""
    if isinstance(profile_cfg, dict) and isinstance(profile_cfg.get("headless"), bool):
        return bool(profile_cfg["headless"])
    if isinstance(global_cfg, dict) and isinstance(global_cfg.get("headless"), bool):
        return bool(global_cfg["headless"])
    return bool(default)


_CACHED_CHROME_UA: str | None = None


def get_clean_chrome_user_agent() -> str:
    """Return a clean desktop Chrome User-Agent without 'HeadlessChrome'."""
    global _CACHED_CHROME_UA
    if _CACHED_CHROME_UA:
        return _CACHED_CHROME_UA
    major = "131"
    for chrome_bin in (
        "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
        "google-chrome",
        "chromium",
    ):
        try:
            out = subprocess.check_output(
                [chrome_bin, "--version"],
                stderr=subprocess.DEVNULL,
                text=True,
                timeout=3,
            ).strip()
            m = re.search(r"(\d+)\.", out)
            if m:
                major = m.group(1)
                break
        except Exception:
            continue
    _CACHED_CHROME_UA = (
        f"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        f"AppleWebKit/537.36 (KHTML, like Gecko) Chrome/{major}.0.0.0 Safari/537.36"
    )
    return _CACHED_CHROME_UA


def build_context_kwargs(headless: bool) -> dict[str, Any]:
    """Return extra launch_persistent_context kwargs so headless Chrome looks normal to YouTube/Meta/Gemini."""
    if not headless:
        return {}
    return {"user_agent": get_clean_chrome_user_agent()}


def allocate_free_port() -> int:
    """Return an available local TCP port on 127.0.0.1 for CDP remote debugging."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def is_cdp_port_open(port: int | None, timeout: float = 0.15) -> bool:
    """Fast loopback check to confirm a headless Chrome CDP port is accepting connections."""
    if not isinstance(port, int) or port <= 0 or port > 65535:
        return False
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=timeout):
            return True
    except OSError:
        return False


def build_chrome_args(
    headless: bool,
    extra: list[str] | None = None,
    cdp_port: int | None = None,
) -> list[str]:
    """Return low-resource Chrome launch flags for efficient Box Mode and optional CDP view."""
    args = ["--disable-blink-features=AutomationControlled", "--disable-dev-shm-usage"]
    if extra:
        for item in extra:
            if item not in args:
                args.append(item)
    if headless:
        for flag in (
            "--headless=new",
            "--mute-audio",
            "--no-first-run",
            "--no-default-browser-check",
            "--disable-extensions",
            "--disable-default-apps",
            "--disable-sync",
            "--disable-component-update",
            "--disable-background-networking",
            "--disable-client-side-phishing-detection",
            "--disable-features=Translate,MediaRouter,OptimizationHints",
        ):
            if flag not in args:
                args.append(flag)
    if isinstance(cdp_port, int) and cdp_port > 0:
        for flag in (
            "--remote-debugging-address=127.0.0.1",
            f"--remote-debugging-port={cdp_port}",
        ):
            if flag not in args:
                args.append(flag)
    return args


def focus_chrome_pid(pid: int) -> bool:
    """Bring an already-open Chrome window belonging to pid to the foreground."""
    if not _is_chrome_pid_alive(pid):
        return False
    if sys.platform == "darwin":
        script = (
            'tell application "System Events"\n'
            f'  set frontmost of (first process whose unix id is {int(pid)}) to true\n'
            'end tell'
        )
        try:
            res = subprocess.run(
                ["osascript", "-e", script],
                capture_output=True,
                text=True,
                timeout=3,
            )
            return res.returncode == 0
        except Exception:
            return False
    return False


def terminate_chrome_pid(pid: int, timeout: float = 4.0) -> bool:
    """Gracefully stop a Chrome process (SIGTERM, then SIGKILL fallback).

    Verifies the PID actually belongs to Chrome/Chromium before signaling.
    """
    if not _is_chrome_pid_alive(pid):
        return False
    try:
        os.kill(pid, signal.SIGTERM)
    except OSError:
        return not _is_chrome_pid_alive(pid)
    deadline = time.time() + max(0.5, float(timeout))
    while time.time() < deadline:
        if not _is_chrome_pid_alive(pid):
            return True
        time.sleep(0.15)
    try:
        os.kill(pid, signal.SIGKILL)
    except OSError:
        pass
    time.sleep(0.15)
    return not _is_chrome_pid_alive(pid)


def _find_profile_chrome_pids(profile_dir: Path | str) -> list[int]:
    """Find Chrome/Chromium PIDs explicitly launched with --user-data-dir=<profile_dir>."""
    pdir_raw = str(Path(profile_dir).expanduser())
    pdir_res = str(Path(profile_dir).expanduser().resolve())
    targets = {pdir_raw, pdir_res}
    if not targets:
        return []
    pids: list[int] = []
    try:
        out = subprocess.check_output(
            ["ps", "-eo", "pid=,args="],
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=3,
        )
    except Exception:
        return []
    for line in out.splitlines():
        line = line.strip()
        if not line:
            continue
        parts = line.split(None, 1)
        if len(parts) < 2 or not parts[0].isdigit():
            continue
        pid = int(parts[0])
        if pid == os.getpid():
            continue
        cmd = parts[1]
        cmd_low = cmd.lower()
        if "chrome" not in cmd_low and "chromium" not in cmd_low:
            continue
        for t in targets:
            flag = f"--user-data-dir={t}"
            idx = cmd.find(flag)
            if idx != -1:
                end_idx = idx + len(flag)
                # Ensure exact directory boundary (not a prefix of another profile dir)
                if end_idx == len(cmd) or cmd[end_idx] in (" ", "\t", '"', "'"):
                    pids.append(pid)
                    break
    return pids


def cleanup_profile_chrome_processes(
    profile_dir: Path | str,
    timeout: float = 3.0,
) -> int:
    """Ensure NO Chrome process or stale SingletonLock remains for profile_dir.

    Strictly scoped to the exact --user-data-dir path so personal Chrome and
    other profiles are never affected. Returns count of PIDs terminated.
    """
    pdir = Path(profile_dir).expanduser()
    killed = 0
    locked, lock_pid = check_and_clear_profile_lock(pdir)
    if locked and lock_pid and _is_chrome_pid_alive(lock_pid):
        if terminate_chrome_pid(lock_pid, timeout=timeout):
            killed += 1
    stray_pids = _find_profile_chrome_pids(pdir)
    for spid in stray_pids:
        if _is_chrome_pid_alive(spid):
            if terminate_chrome_pid(spid, timeout=1.5):
                killed += 1
    # Final lock cleanup so the next run never hits a stale SingletonLock
    for name in ("SingletonLock", "SingletonCookie", "SingletonSocket"):
        lp = pdir / name
        try:
            if lp.exists() or lp.is_symlink():
                lp.unlink()
        except OSError:
            pass
    return killed


def force_close_profile_context(
    context: Any,
    profile_dir: Path | str | None = None,
) -> None:
    """Close a Playwright context and verify its Chrome process & lock are gone."""
    if context is not None:
        try:
            context.close()
        except Exception:
            pass
    if profile_dir is not None:
        # Give Playwright a moment to exit cleanly before sweeping leftovers
        time.sleep(0.25)
        try:
            cleanup_profile_chrome_processes(profile_dir, timeout=2.5)
        except Exception:
            pass


def _batch_chrome_pids_alive(pids: list[int]) -> dict[int, bool]:
    """Check multiple PIDs in a single cached `ps` call."""
    unique = sorted({int(p) for p in pids if isinstance(p, int) and p > 0})
    if not unique:
        return {}
    now = time.monotonic()
    result: dict[int, bool] = {}
    need_check: list[int] = []
    with _CHROME_PID_CACHE_LOCK:
        # Opportunistically prune expired entries if cache grows
        if len(_CHROME_PID_CACHE) > 256:
            stale = [k for k, (ts, _) in _CHROME_PID_CACHE.items() if (now - ts) > 30.0]
            for k in stale:
                _CHROME_PID_CACHE.pop(k, None)
        for pid in unique:
            cached = _CHROME_PID_CACHE.get(pid)
            if cached and (now - cached[0]) < _CHROME_PID_CACHE_TTL:
                result[pid] = cached[1]
            else:
                need_check.append(pid)
    if not need_check:
        return result

    alive_os: list[int] = []
    for pid in need_check:
        try:
            os.kill(pid, 0)
            alive_os.append(pid)
        except PermissionError:
            alive_os.append(pid)
        except OSError:
            result[pid] = False

    if alive_os:
        found: dict[int, bool] = {}
        try:
            out = subprocess.check_output(
                ["ps", "-p", ",".join(str(p) for p in alive_os), "-o", "pid=,comm="],
                stderr=subprocess.DEVNULL,
                text=True,
                timeout=2,
            )
            for line in out.splitlines():
                parts = line.strip().split(None, 1)
                if len(parts) >= 2 and parts[0].isdigit():
                    p = int(parts[0])
                    comm = parts[1].lower()
                    found[p] = any(tok in comm for tok in ("chrome", "chromium"))
                elif len(parts) == 1 and parts[0].isdigit():
                    found[int(parts[0])] = False
            for pid in alive_os:
                result[pid] = found.get(pid, False)
        except Exception:
            for pid in alive_os:
                result[pid] = True

    with _CHROME_PID_CACHE_LOCK:
        for pid in need_check:
            _CHROME_PID_CACHE[pid] = (now, result.get(pid, False))
    return result


def _is_chrome_pid_alive(pid: int) -> bool:
    """Return True if pid is alive and appears to be a Chrome/Chromium process."""
    if pid <= 0:
        return False
    return _batch_chrome_pids_alive([pid]).get(pid, False)


def check_and_clear_profile_lock(profile_dir: Path | str) -> tuple[bool, int | None]:
    """Check Chromium's SingletonLock in profile_dir and remove stale locks.

    Returns (is_locked_by_live_chrome, pid_if_live).
    """
    pdir = Path(profile_dir).expanduser()
    lock_path = pdir / "SingletonLock"
    if not (lock_path.exists() or lock_path.is_symlink()):
        return False, None

    pid: int | None = None
    host_matches = True
    try:
        target = os.readlink(lock_path)
        if "-" in target:
            lock_host, pid_str = target.rsplit("-", 1)
            local_hosts = {
                socket.gethostname().lower(),
                socket.gethostname().split(".")[0].lower(),
            }
            lh = lock_host.lower()
            host_matches = lh in local_hosts or lh.split(".")[0] in local_hosts
            if pid_str.isdigit():
                pid = int(pid_str)
    except OSError:
        pass

    if host_matches and pid is not None and _is_chrome_pid_alive(pid):
        return True, pid

    if not host_matches:
        return True, pid

    for name in ("SingletonLock", "SingletonCookie", "SingletonSocket"):
        p = pdir / name
        try:
            if p.exists() or p.is_symlink():
                p.unlink()
        except OSError:
            pass
    return False, None


def _atomic_write_bytes(target: Path, data: bytes) -> None:
    PREVIEW_DIR.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(target.suffix + f".{os.getpid()}.{threading.get_ident()}.tmp")
    tmp.write_bytes(data)
    os.replace(tmp, target)


def _atomic_write_json(target: Path, payload: dict[str, Any]) -> None:
    _atomic_write_bytes(target, json.dumps(payload, indent=2, ensure_ascii=False).encode("utf-8"))


def _escape_applescript(text: str) -> str:
    return str(text or "").replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ").strip()


def notify_macos(
    title: str,
    message: str,
    subtitle: str = "",
    sound: str = "Glass",
) -> None:
    """Send a non-blocking macOS notification. Never raises on failure."""
    if not title and not message:
        return
    try:
        t = _escape_applescript(title[:120])
        m = _escape_applescript(message[:220])
        s = _escape_applescript(subtitle[:120])
        script = f'display notification "{m}" with title "{t}"'
        if s:
            script += f' subtitle "{s}"'
        if sound:
            script += f' sound name "{_escape_applescript(sound)}"'
        subprocess.Popen(
            ["osascript", "-e", script],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
    except Exception:
        pass


def get_preview_image_path(key: str) -> Path | None:
    safe = _SAFE_KEY_RE.sub("_", str(key or "").strip())
    if not safe:
        return None
    path = (PREVIEW_DIR / f"{safe}.jpg").resolve()
    try:
        path.relative_to(PREVIEW_DIR.resolve())
    except ValueError:
        return None
    return path if path.exists() else None


def clear_preview(bot: str, profile_id: str) -> None:
    key = make_preview_key(bot, profile_id)
    for ext in (".jpg", ".json"):
        p = PREVIEW_DIR / f"{key}{ext}"
        try:
            if p.exists():
                p.unlink()
        except Exception:
            pass


def _is_likely_blank_jpeg(raw: bytes) -> bool:
    """Detect nearly-empty solid white/black 1280x860 JPEGs so we never overwrite a good frame."""
    return len(raw) < 12000


def _load_cached_bot_cfg(cfg_file: str) -> dict[str, Any] | None:
    path = BOT_DIR / cfg_file
    try:
        st = path.stat()
    except OSError:
        return None
    with _CONFIG_CACHE_LOCK:
        cached = _CONFIG_CACHE.get(cfg_file)
        if cached and cached[0] == st.st_mtime_ns and cached[1] == st.st_size:
            return cached[2]
    try:
        parsed = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None
    if not isinstance(parsed, dict):
        return None
    with _CONFIG_CACHE_LOCK:
        _CONFIG_CACHE[cfg_file] = (st.st_mtime_ns, st.st_size, parsed)
    return parsed


def _enrich_with_config_headless(item: dict[str, Any]) -> None:
    """Ensure each preview card reflects the latest saved per-profile headless setting."""
    bot = str(item.get("bot") or "").lower()
    pid = str(item.get("profile_id") or "")
    cfg_file = {"yt": "channels.json", "meta": "meta_accounts.json", "gemini": "gemini_config.json"}.get(bot)
    section = {"yt": "channels", "meta": "accounts", "gemini": "profiles"}.get(bot)
    if not cfg_file or not section or not pid:
        return
    try:
        full_cfg = _load_cached_bot_cfg(cfg_file)
        if not full_cfg:
            return
        pcfg = (full_cfg.get(section) or {}).get(pid) or {}
        if "running_headless" not in item:
            item["running_headless"] = bool(item.get("headless", True))
        item["headless"] = resolve_headless(full_cfg, pcfg, default=True)
    except Exception:
        pass


def list_live_previews() -> list[dict[str, Any]]:
    """Return metadata for all live preview boxes, sorted with running ones first."""
    if not PREVIEW_DIR.exists():
        return []
    now = time.time()
    raw_items: list[dict[str, Any]] = []
    chrome_pids: list[int] = []
    for meta_file in sorted(PREVIEW_DIR.glob("*.json")):
        try:
            data = json.loads(meta_file.read_text(encoding="utf-8"))
        except Exception:
            continue
        if not isinstance(data, dict):
            continue
        key = str(data.get("key") or meta_file.stem)
        img_file = PREVIEW_DIR / f"{key}.jpg"
        try:
            img_st = img_file.stat()
            data["has_image"] = True
            data["image_mtime"] = round(img_st.st_mtime, 2)
        except OSError:
            data["has_image"] = False
            data["image_mtime"] = 0
        cpid = data.get("chrome_pid")
        if isinstance(cpid, int) and cpid > 0:
            chrome_pids.append(cpid)
        raw_items.append(data)

    chrome_alive_map = _batch_chrome_pids_alive(chrome_pids)
    items: list[dict[str, Any]] = []
    for data in raw_items:
        # Detect stale running entries (process exited without updating finish state)
        status = str(data.get("status") or "idle")
        updated_ts = float(data.get("updated_ts") or 0.0)
        pid = data.get("pid")
        pid_alive = False
        if isinstance(pid, int) and pid > 0:
            try:
                os.kill(pid, 0)
                pid_alive = True
            except PermissionError:
                pid_alive = True
            except OSError:
                pid_alive = False
        if status == "running" and not pid_alive and (now - updated_ts) > 5:
            data["status"] = "stopped"
            data["message"] = data.get("message") or "Stopped"
        data["pid_alive"] = pid_alive
        chrome_pid = data.get("chrome_pid")
        chrome_open = bool(isinstance(chrome_pid, int) and chrome_pid > 0 and chrome_alive_map.get(chrome_pid, False))
        data["chrome_open"] = chrome_open
        if not chrome_open and data.get("mode") == "manual" and status == "open":
            data["status"] = "done"
            data["message"] = data.get("message") or "Chrome window closed."
            data["chrome_pid"] = None
        cdp_port = data.get("cdp_port")
        live_cdp = bool(
            isinstance(cdp_port, int)
            and cdp_port > 0
            and pid_alive
            and data.get("status") in ("running", "needs_login")
            and is_cdp_port_open(cdp_port)
        )
        data["live_cdp"] = live_cdp
        data["is_active"] = bool(pid_alive and data.get("status") in ("running", "needs_login"))
        _enrich_with_config_headless(data)
        items.append(data)

    rank = {"needs_login": 0, "running": 1, "open": 2, "error": 3, "done": 4, "stopped": 5, "idle": 6}
    items.sort(key=lambda x: (rank.get(str(x.get("status")), 9), -float(x.get("updated_ts") or 0)))
    return items


def write_manual_preview_meta(
    bot: str,
    profile_id: str,
    label: str,
    url: str,
    chrome_pid: int,
    status: str = "open",
    message: str = "Interactive Chrome open (auto-closes after 10m idle).",
) -> None:
    """Update a profile's preview card when a manual native Chrome window is opened."""
    key = make_preview_key(bot, profile_id)
    meta_file = PREVIEW_DIR / f"{key}.json"
    existing: dict[str, Any] = {}
    if meta_file.exists():
        try:
            loaded = json.loads(meta_file.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                existing = loaded
        except Exception:
            pass
    now_iso = datetime.now().isoformat(timespec="seconds")
    existing.update(
        {
            "key": key,
            "bot": str(bot).strip().lower(),
            "profile_id": str(profile_id).strip(),
            "label": str(label or existing.get("label") or profile_id).strip(),
            "headless": False,
            "mode": "manual",
            "status": status,
            "message": str(message)[:240],
            "url": str(url or existing.get("url") or "")[:300],
            "chrome_pid": int(chrome_pid) if chrome_pid else None,
            "cdp_port": None,
            "updated_at": now_iso,
            "updated_ts": round(time.time(), 2),
        }
    )
    existing.setdefault("started_at", now_iso)
    existing.setdefault("frame_seq", 0)
    try:
        _atomic_write_json(meta_file, existing)
    except Exception:
        pass


def write_live_cdp_login_meta(
    bot: str,
    profile_id: str,
    label: str,
    url: str,
    chrome_pid: int,
    cdp_port: int,
    status: str = "needs_login",
    message: str = "Live Login Box active — sign in inside the box.",
) -> None:
    """Register an interactive headless Chrome CDP login session in live_previews."""
    key = make_preview_key(bot, profile_id)
    meta_file = PREVIEW_DIR / f"{key}.json"
    existing: dict[str, Any] = {}
    if meta_file.exists():
        try:
            loaded = json.loads(meta_file.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                existing = loaded
        except Exception:
            pass
    now_iso = datetime.now().isoformat(timespec="seconds")
    existing.update(
        {
            "key": key,
            "bot": str(bot).strip().lower(),
            "profile_id": str(profile_id).strip(),
            "label": str(label or existing.get("label") or profile_id).strip(),
            "headless": True,
            "mode": "live_login",
            "status": status,
            "message": str(message)[:240],
            "url": str(url or existing.get("url") or "")[:300],
            "pid": int(chrome_pid) if chrome_pid else None,
            "chrome_pid": int(chrome_pid) if chrome_pid else None,
            "cdp_port": int(cdp_port) if cdp_port else None,
            "updated_at": now_iso,
            "updated_ts": round(time.time(), 2),
        }
    )
    existing.setdefault("started_at", now_iso)
    existing.setdefault("frame_seq", 0)
    try:
        _atomic_write_json(meta_file, existing)
    except Exception:
        pass


def clear_manual_preview_meta(
    bot: str,
    profile_id: str,
    status: str = "done",
    message: str = "Chrome window closed (energy saved).",
) -> None:
    """Mark a manual native Chrome window as closed in the profile's preview card."""
    key = make_preview_key(bot, profile_id)
    meta_file = PREVIEW_DIR / f"{key}.json"
    if not meta_file.exists():
        return
    try:
        data = json.loads(meta_file.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return
        if data.get("mode") == "manual" or data.get("chrome_pid"):
            data["chrome_pid"] = None
            data["cdp_port"] = None
            if data.get("status") == "open" or data.get("mode") == "manual":
                data["status"] = status
                data["message"] = str(message)[:240]
            data["updated_at"] = datetime.now().isoformat(timespec="seconds")
            data["updated_ts"] = round(time.time(), 2)
            _atomic_write_json(meta_file, data)
    except Exception:
        pass


def set_preview_headless_meta(bot: str, profile_id: str, headless: bool) -> None:
    """Update the headless flag inside an existing preview JSON immediately so the UI never snaps back."""
    key = make_preview_key(bot, profile_id)
    meta_file = PREVIEW_DIR / f"{key}.json"
    if not meta_file.exists():
        return
    try:
        data = json.loads(meta_file.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            data["headless"] = bool(headless)
            _atomic_write_json(meta_file, data)
    except Exception:
        pass


class PreviewSession:
    """Thread-safe (same-thread Playwright) live preview snapshot recorder."""

    def __init__(
        self,
        bot: str,
        profile_id: str,
        label: str,
        headless: bool = True,
        min_interval_sec: float = 1.2,
        cdp_port: int | None = None,
    ) -> None:
        self.bot = str(bot).strip().lower()
        self.profile_id = str(profile_id).strip()
        self.label = str(label or profile_id).strip()
        self.headless = bool(headless)
        self.cdp_port: int | None = int(cdp_port) if isinstance(cdp_port, int) and cdp_port > 0 else None
        self.key = make_preview_key(self.bot, self.profile_id)
        self.min_interval_sec = max(0.5, float(min_interval_sec))
        self.meta_path = PREVIEW_DIR / f"{self.key}.json"
        self.img_path = PREVIEW_DIR / f"{self.key}.jpg"
        self._last_capture_ts = 0.0
        self._frame_seq = 0
        self._last_status = "running"
        self._last_message = "Starting browser..."
        self._last_url = ""
        self._started_at = datetime.now().isoformat(timespec="seconds")
        self._attached_pages: set[int] = set()
        self.update(status="running", message="Starting browser...", force=True)

    def _write_meta(self) -> None:
        payload = {
            "key": self.key,
            "bot": self.bot,
            "profile_id": self.profile_id,
            "label": self.label,
            "headless": self.headless,
            "mode": "bot",
            "status": self._last_status,
            "message": self._last_message,
            "url": self._last_url,
            "pid": os.getpid(),
            "chrome_pid": None,
            "cdp_port": self.cdp_port,
            "frame_seq": self._frame_seq,
            "started_at": self._started_at,
            "updated_at": datetime.now().isoformat(timespec="seconds"),
            "updated_ts": round(time.time(), 2),
        }
        try:
            _atomic_write_json(self.meta_path, payload)
        except Exception:
            pass

    def update(
        self,
        status: str | None = None,
        message: str | None = None,
        url: str | None = None,
        force: bool = False,
    ) -> None:
        changed = force
        if status is not None and status != self._last_status:
            self._last_status = status
            changed = True
        if message is not None and message != self._last_message:
            self._last_message = str(message)[:240]
            changed = True
        if url is not None and url != self._last_url:
            self._last_url = str(url)[:300]
            changed = True
        if changed:
            self._write_meta()

    def capture(
        self,
        page: Any,
        status: str | None = None,
        message: str | None = None,
        force: bool = False,
    ) -> bool:
        if page is None:
            return False
        now = time.time()
        if not force and (now - self._last_capture_ts) < self.min_interval_sec:
            if status is not None or message is not None:
                self.update(status=status, message=message)
            return False
        self._last_capture_ts = now
        try:
            if page.is_closed():
                return False
            url = ""
            try:
                url = str(page.url or "")
            except Exception:
                pass
            if not url or url.startswith("about:blank"):
                if status is not None or message is not None:
                    self.update(status=status, message=message, url=url)
                return False
            raw = page.screenshot(
                type="jpeg",
                quality=82,
                timeout=3000,
                full_page=False,
            )
            if _is_likely_blank_jpeg(raw) and self.img_path.exists():
                if status is not None or message is not None:
                    self.update(status=status, message=message, url=url)
                return False
            _atomic_write_bytes(self.img_path, raw)
            self._frame_seq += 1
            self.update(status=status, message=message, url=url, force=True)
            return True
        except Exception:
            if status is not None or message is not None:
                self.update(status=status, message=message)
            return False

    def attach_page(self, page: Any) -> None:
        """Gently wrap page.wait_for_timeout and page.goto to refresh preview frames automatically."""
        if page is None or id(page) in self._attached_pages:
            return
        self._attached_pages.add(id(page))
        session = self

        orig_wait = page.wait_for_timeout

        def _wrapped_wait(timeout: float) -> Any:
            try:
                ms = float(timeout or 0)
            except Exception:
                return orig_wait(timeout)
            # Chunk long waits so live preview stays smooth without hurting speed.
            if ms <= 1600:
                res = orig_wait(ms)
                session.capture(page)
                return res
            remaining = ms
            while remaining > 0:
                step = min(1500.0, remaining)
                res = orig_wait(step)
                remaining -= step
                session.capture(page)
            return res

        orig_goto = page.goto

        def _wrapped_goto(url: str, *args: Any, **kwargs: Any) -> Any:
            session.update(message=f"Opening {str(url)[:90]}...", url=str(url))
            res = orig_goto(url, *args, **kwargs)
            session.capture(page, force=False)
            return res

        try:
            page.wait_for_timeout = _wrapped_wait
            page.goto = _wrapped_goto
        except Exception:
            pass

    def finish(self, status: str = "done", message: str = "Finished", page: Any = None) -> None:
        self.cdp_port = None
        if page is not None:
            self.capture(page, status=status, message=message, force=True)
        else:
            self.update(status=status, message=message, force=True)
