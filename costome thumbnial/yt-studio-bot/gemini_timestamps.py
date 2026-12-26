#!/usr/bin/env python3
"""
Claude Web Chrome Timestamp Generator & Channel-Routed Queue Manager.

Automates https://claude.ai/new (or a saved Claude Project URL) using
persistent Chrome profiles (Pro primary + Free-tier fallback rotation) so you
can generate MyCliper-ready timestamps at zero API cost and route them into
per-channel queues synced directly with mycliper.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import logging
import os
import random
import re
import signal
import sys
import tempfile
import time

if hasattr(signal, "SIGHUP"):
    signal.signal(signal.SIGHUP, signal.SIG_IGN)
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Iterator

from idea_scraper import (
    _data_lock,
    _data_path,
    _default_profile_data,
    _write_profile_data_unlocked,
    get_item_transcript,
    load_idea_config,
    load_profile_data,
)
from live_preview import (
    PreviewSession,
    allocate_free_port,
    build_chrome_args,
    build_context_kwargs,
    check_and_clear_profile_lock,
    force_close_profile_context,
    notify_macos,
    resolve_headless,
)

BASE_DIR = Path(__file__).resolve().parent
ONELINECLIPS_ROOT = BASE_DIR.parent.parent
PROFILES_DIR = BASE_DIR / "profiles"
LOG_DIR = BASE_DIR / "logs"

GEMINI_CONFIG_PATH = BASE_DIR / "gemini_config.json"
GEMINI_CONFIG_LOCK = BASE_DIR / ".gemini_config.lock"
CHANNEL_QUEUES_PATH = BASE_DIR / "channel_queues.json"
CHANNEL_QUEUES_LOCK = BASE_DIR / ".channel_queues.lock"
MYCLIPER_QUEUE_LOCK = BASE_DIR / ".mycliper_queue.lock"

MYCLIPER_DIR = ONELINECLIPS_ROOT / "mycliper"
MYCLIPER_QUEUE_STATE_PATH = MYCLIPER_DIR / "queue_state.json"

CLAUDE_DEFAULT_URL = "https://claude.ai/new"
GEMINI_APP_URL = "https://gemini.google.com/app"
GEMINI_DEFAULT_URL = CLAUDE_DEFAULT_URL
DEFAULT_AI_PROVIDER = "claude"
VALID_AI_PROVIDERS = ("claude", "gemini")

DEFAULT_CUSTOM_PROMPT = (
    "You are an expert viral YouTube Shorts & Reels editor.\n"
    "Analyze the attached/pasted timestamped transcript and find the highest-retention standalone clips (30 to 75 seconds each).\n"
    "Output ONLY timestamp lines in this exact format (one per line, no extra explanation):\n"
    "HH:MM:SS - HH:MM:SS Catchy Clip Title | TOP: Short Viral Hook\n"
)

RATE_LIMIT_PATTERNS = (
    "reached your limit",
    "reached the limit",
    "you've reached your",
    "out of free messages",
    "limit until",
    "usage limit",
    "message limit",
    "too many requests",
    "rate limit",
    "quota exceeded",
    "try again later",
    "temporarily unavailable",
    "you've hit the limit",
    "upgrade to pro",
    "upgrade to max",
    "upgrade to google ai",
    "at capacity",
    "message length limit",
)

CLAUDE_RESPONSE_SELECTOR = ".font-claude-response, .font-claude-message, [data-testid='assistant-message']"
GEMINI_RESPONSE_SELECTOR = "message-content, model-response .model-response-text, model-response, .response-content"

TIMESTAMP_LINE_RE = re.compile(
    r"(?P<start>(?:\d{1,2}:)?\d{1,2}:\d{2}(?:[.,]\d+)?)\s*[-–—]\s*(?P<end>(?:\d{1,2}:)?\d{1,2}:\d{2}(?:[.,]\d+)?)"
)


class GeminiAuthError(RuntimeError):
    """Raised when a Claude Chrome profile is not logged into Claude.ai."""


class GeminiRateLimitError(RuntimeError):
    """Raised when a Claude Chrome profile hits a usage/rate limit."""


def setup_gemini_logging() -> logging.Logger:
    """Configure dedicated logger for Gemini timestamp generation."""
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("gemini_timestamps")
    logger.setLevel(logging.INFO)
    if not logger.handlers:
        fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
        fh = logging.FileHandler(LOG_DIR / "gemini_timestamps.log", encoding="utf-8")
        fh.setFormatter(fmt)
        sh = logging.StreamHandler(sys.stdout)
        sh.setFormatter(fmt)
        logger.addHandler(fh)
        logger.addHandler(sh)
    return logger


def _resolve_profile_dir(raw_dir: str | None, fallback_id: str) -> Path:
    """Resolve profile directory, healing legacy pre-onelineclips paths if needed."""
    local_default = PROFILES_DIR / fallback_id
    if not raw_dir:
        local_default.mkdir(parents=True, exist_ok=True)
        return local_default
    p = Path(raw_dir).expanduser()
    if p.exists():
        return p
    if "/Desktop/costome thumbnial/" in raw_dir and local_default.exists():
        return local_default
    if "/Desktop/costome thumbnial/" in raw_dir:
        local_default.mkdir(parents=True, exist_ok=True)
        return local_default
    p.mkdir(parents=True, exist_ok=True)
    return p


def normalize_ai_provider(raw: str | None, fallback: str = DEFAULT_AI_PROVIDER) -> str:
    val = str(raw or "").strip().lower()
    if val in VALID_AI_PROVIDERS:
        return val
    fb = str(fallback or DEFAULT_AI_PROVIDER).strip().lower()
    return fb if fb in VALID_AI_PROVIDERS else DEFAULT_AI_PROVIDER


def provider_display_name(provider: str | None) -> str:
    return "Gemini" if normalize_ai_provider(provider) == "gemini" else "Claude"


def provider_default_url(provider: str | None) -> str:
    return GEMINI_APP_URL if normalize_ai_provider(provider) == "gemini" else CLAUDE_DEFAULT_URL


def get_default_ai_provider(cfg: dict[str, Any] | None = None) -> str:
    data = cfg if isinstance(cfg, dict) else load_gemini_config()
    return normalize_ai_provider(data.get("default_provider"), fallback=DEFAULT_AI_PROVIDER)


@contextmanager
def _gemini_config_lock() -> Iterator[None]:
    GEMINI_CONFIG_LOCK.parent.mkdir(parents=True, exist_ok=True)
    with GEMINI_CONFIG_LOCK.open("a+", encoding="utf-8") as lf:
        fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(lf.fileno(), fcntl.LOCK_UN)


def _try_acquire_profile_lease(profile_dir: Path) -> Any | None:
    """Try a non-blocking exclusive flock lease on an AI Chrome profile directory.

    Returns the open lock file handle on success, or None if another scraper holds it.
    """
    profile_dir.mkdir(parents=True, exist_ok=True)
    lock_path = profile_dir / ".autohub_browser.lock"
    fh = lock_path.open("a+", encoding="utf-8")
    try:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        fh.close()
        return None
    except Exception:
        fh.close()
        return None
    try:
        fh.seek(0)
        fh.truncate()
        fh.write(f"{os.getpid()}\n")
        fh.flush()
    except Exception:
        pass
    return fh


def _release_profile_lease(fh: Any | None) -> None:
    if fh is None:
        return
    try:
        fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
    except Exception:
        pass
    try:
        fh.close()
    except Exception:
        pass


def _select_free_leased_account(
    candidates: list[tuple[str, dict[str, Any]]],
    exhausted_gids: set[str],
    logger: logging.Logger,
    profile_id: str,
    wait_timeout_sec: int = 1200,
) -> tuple[str, dict[str, Any], Any] | tuple[None, None, None]:
    """Acquire an unlocked AI Chrome profile, preferring immediately free ones.

    If multiple scrapers run simultaneously with only 1 profile enabled, this waits
    cleanly for the active scraper to finish its AI step instead of crashing.
    """
    deadline = time.time() + max(10, wait_timeout_sec)
    warned_waiting = False
    while time.time() < deadline:
        remaining = [(gid, gcfg) for gid, gcfg in candidates if gid not in exhausted_gids]
        if not remaining:
            return None, None, None
        for gid, gcfg in remaining:
            pdir = _resolve_profile_dir(gcfg.get("profile_dir"), gid)
            lease_fh = _try_acquire_profile_lease(pdir)
            if lease_fh is not None:
                return gid, gcfg, lease_fh
        if not warned_waiting:
            names = ", ".join(gid for gid, _ in remaining)
            logger.info(
                "[%s] All AI Chrome profile(s) (%s) are currently busy with another scraper. Waiting in queue...",
                profile_id,
                names,
            )
            warned_waiting = True
        time.sleep(2.0)
    return None, None, None


def set_default_ai_provider(provider: str) -> str:
    chosen = normalize_ai_provider(provider)
    with _gemini_config_lock():
        cfg = load_gemini_config()
        if cfg.get("default_provider") != chosen:
            cfg["default_provider"] = chosen
            _save_gemini_config_unlocked(cfg)
    return chosen


def _url_matches_provider(url: str, provider: str) -> bool:
    u = str(url or "").strip().lower()
    if not u.startswith(("http://", "https://")):
        return False
    if provider == "gemini":
        return "gemini.google.com" in u
    return "claude.ai" in u


def _resolve_target_url(provider: str, channel_cfg: dict[str, Any] | None, profile_cfg: dict[str, Any] | None) -> str:
    p = normalize_ai_provider(provider)
    specific_key = "gemini_url" if p == "gemini" else "claude_url"
    for source in (channel_cfg or {}, profile_cfg or {}):
        specific = str(source.get(specific_key) or "").strip()
        if specific.startswith(("http://", "https://")):
            return specific
    for source in (channel_cfg or {}, profile_cfg or {}):
        legacy = str(source.get("gem_url") or "").strip()
        if _url_matches_provider(legacy, p):
            return legacy
    return provider_default_url(p)


def ensure_default_gemini_config() -> dict[str, Any]:
    """Ensure gemini_config.json exists with Pro + Free tier profiles."""
    PROFILES_DIR.mkdir(parents=True, exist_ok=True)
    if GEMINI_CONFIG_PATH.exists():
        with GEMINI_CONFIG_PATH.open("r", encoding="utf-8") as f:
            cfg = json.load(f)
    else:
        cfg = {
            "default_provider": DEFAULT_AI_PROVIDER,
            "browser_channel": "chrome",
            "headless": False,
            "delay_between_videos_sec": 18,
            "profiles": {
                "gemini_pro": {
                    "name": "Claude Pro (Primary)",
                    "tier": "pro",
                    "enabled": True,
                    "priority": 1,
                    "preferred_model": "sonnet",
                    "gem_url": "",
                    "profile_dir": str(PROFILES_DIR / "gemini_pro"),
                    "cooldown_until": None,
                    "last_used_at": None,
                    "requests_today": 0,
                    "requests_date": "",
                },
                "gemini_free_1": {
                    "name": "Claude Free #1",
                    "tier": "free",
                    "enabled": False,
                    "priority": 2,
                    "preferred_model": "auto",
                    "gem_url": "",
                    "profile_dir": str(PROFILES_DIR / "gemini_free_1"),
                    "cooldown_until": None,
                    "last_used_at": None,
                    "requests_today": 0,
                    "requests_date": "",
                },
                "gemini_free_2": {
                    "name": "Claude Free #2",
                    "tier": "free",
                    "enabled": False,
                    "priority": 3,
                    "preferred_model": "auto",
                    "gem_url": "",
                    "profile_dir": str(PROFILES_DIR / "gemini_free_2"),
                    "cooldown_until": None,
                    "last_used_at": None,
                    "requests_today": 0,
                    "requests_date": "",
                },
            },
        }
        save_gemini_config(cfg)

    changed = False
    norm_prov = normalize_ai_provider(cfg.get("default_provider"), fallback=DEFAULT_AI_PROVIDER)
    if cfg.get("default_provider") != norm_prov:
        cfg["default_provider"] = norm_prov
        changed = True
    for gid, gcfg in cfg.get("profiles", {}).items():
        resolved = _resolve_profile_dir(gcfg.get("profile_dir"), gid)
        if gcfg.get("profile_dir") != str(resolved):
            gcfg["profile_dir"] = str(resolved)
            changed = True
    if changed:
        save_gemini_config(cfg)
    return cfg


def load_gemini_config() -> dict[str, Any]:
    """Load gemini_config.json."""
    return ensure_default_gemini_config()


def _save_gemini_config_unlocked(config: dict[str, Any]) -> None:
    tmp = GEMINI_CONFIG_PATH.with_name(f"{GEMINI_CONFIG_PATH.stem}.{os.getpid()}.tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(config, f, indent=2, ensure_ascii=False)
    tmp.replace(GEMINI_CONFIG_PATH)


def save_gemini_config(config: dict[str, Any]) -> None:
    """Persist gemini_config.json atomically under an exclusive file lock."""
    with _gemini_config_lock():
        _save_gemini_config_unlocked(config)


def is_profile_on_cooldown(pcfg: dict[str, Any]) -> bool:
    """Return True if this Gemini profile is currently in cooldown."""
    raw = pcfg.get("cooldown_until")
    if not raw:
        return False
    try:
        dt = datetime.fromisoformat(str(raw))
        return dt > datetime.now()
    except Exception:
        return False


def get_ordered_gemini_profiles(cfg: dict[str, Any]) -> list[tuple[str, dict[str, Any]]]:
    """Return enabled Gemini profiles sorted by availability, priority, and tier (Pro first)."""
    profiles = cfg.get("profiles", {})
    enabled = [
        (gid, pcfg)
        for gid, pcfg in profiles.items()
        if pcfg.get("enabled", True)
    ]
    enabled.sort(
        key=lambda item: (
            1 if is_profile_on_cooldown(item[1]) else 0,
            int(item[1].get("priority", 99)),
            0 if str(item[1].get("tier", "free")).lower() == "pro" else 1,
            item[0],
        )
    )
    return enabled


def mark_gemini_profile_used(profile_id: str) -> None:
    """Increment today's usage count for a Gemini profile."""
    cfg = load_gemini_config()
    pcfg = cfg.get("profiles", {}).get(profile_id)
    if not pcfg:
        return
    today = datetime.now().strftime("%Y-%m-%d")
    if pcfg.get("requests_date") != today:
        pcfg["requests_date"] = today
        pcfg["requests_today"] = 0
    pcfg["requests_today"] = int(pcfg.get("requests_today") or 0) + 1
    pcfg["last_used_at"] = datetime.now().isoformat(timespec="seconds")
    save_gemini_config(cfg)


def set_gemini_profile_cooldown(profile_id: str, minutes: int = 180) -> None:
    """Put a rate-limited Gemini profile on cooldown."""
    cfg = load_gemini_config()
    pcfg = cfg.get("profiles", {}).get(profile_id)
    if not pcfg:
        return
    pcfg["cooldown_until"] = (datetime.now() + timedelta(minutes=minutes)).isoformat(timespec="seconds")
    save_gemini_config(cfg)


def clear_gemini_profile_cooldown(profile_id: str) -> None:
    """Clear cooldown on a Gemini profile."""
    cfg = load_gemini_config()
    pcfg = cfg.get("profiles", {}).get(profile_id)
    if not pcfg:
        return
    pcfg["cooldown_until"] = None
    save_gemini_config(cfg)


def _ts_to_seconds(ts: str) -> float:
    parts = [float(p.replace(",", ".")) for p in ts.strip().split(":")]
    if len(parts) == 3:
        return parts[0] * 3600 + parts[1] * 60 + parts[2]
    if len(parts) == 2:
        return parts[0] * 60 + parts[1]
    return parts[0]


def extract_clean_timestamp_lines(raw_text: str) -> tuple[str, int]:
    """
    Extract clean MyCliper-compatible timestamp lines from Gemini output.
    Strips markdown bullets, numbering, and code-fence wrappers while keeping
    titles, `| TOP: ...` hooks, and trailing category emojis intact.
    """
    if not raw_text:
        return "", 0
    cleaned_lines: list[str] = []
    seen: set[str] = set()
    for raw_line in raw_text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("```"):
            continue
        line = re.sub(r"^(?:[-*+•]|\d+[.)])\s*", "", line).strip()
        line = line.strip("`").strip()
        m = TIMESTAMP_LINE_RE.search(line)
        if not m:
            continue
        start_raw = m.group("start").replace(",", ".")
        end_raw = m.group("end").replace(",", ".")
        try:
            s_sec = _ts_to_seconds(start_raw)
            e_sec = _ts_to_seconds(end_raw)
        except Exception:
            continue
        if e_sec <= s_sec:
            continue

        # Normalize to HH:MM:SS if MM:SS was emitted
        def _fmt_hms(raw: str, sec: float) -> str:
            if raw.count(":") == 2:
                return raw.split(".")[0]
            total = int(round(sec))
            h, rem = divmod(total, 3600)
            mi, se = divmod(rem, 60)
            return f"{h:02d}:{mi:02d}:{se:02d}"

        s_fmt = _fmt_hms(start_raw, s_sec)
        e_fmt = _fmt_hms(end_raw, e_sec)
        rest = line[m.end():].strip()
        rest = re.sub(r"^[\s\-–—:|`]+", "", rest).strip()
        formatted = f"{s_fmt} - {e_fmt} {rest}".strip() if rest else f"{s_fmt} - {e_fmt}"
        if formatted not in seen:
            seen.add(formatted)
            cleaned_lines.append(formatted)
    return "\n".join(cleaned_lines), len(cleaned_lines)


def _compact_transcript_if_needed(transcript: str, max_chars: int = 85000) -> str:
    """Compact long [HH:MM:SS] transcripts into ~25s blocks so 3-5h videos fit cleanly."""
    if len(transcript) <= max_chars:
        return transcript
    out_lines: list[str] = []
    cur_ts = ""
    cur_start_sec: float | None = None
    buf: list[str] = []

    def _flush() -> None:
        nonlocal cur_ts, cur_start_sec, buf
        if cur_ts and buf:
            out_lines.append(f"[{cur_ts}] {' '.join(buf)}")
        cur_ts = ""
        cur_start_sec = None
        buf = []

    line_re = re.compile(r"^\[(\d{2}:\d{2}:\d{2})\]\s*(.+)$")
    for raw in transcript.splitlines():
        m = line_re.match(raw.strip())
        if not m:
            if raw.strip():
                buf.append(raw.strip())
            continue
        ts_str, txt = m.group(1), m.group(2).strip()
        sec = _ts_to_seconds(ts_str)
        if cur_start_sec is None:
            cur_ts = ts_str
            cur_start_sec = sec
            buf = [txt]
        elif sec - cur_start_sec >= 25 or sum(len(x) for x in buf) >= 340:
            _flush()
            cur_ts = ts_str
            cur_start_sec = sec
            buf = [txt]
        else:
            buf.append(txt)
    _flush()
    compacted = "\n".join(out_lines)
    if len(compacted) > max_chars:
        return compacted[:max_chars] + "\n[...transcript trimmed at context limit...]"
    return compacted


def build_gemini_payload(
    item: dict[str, Any],
    custom_prompt: str,
    max_chars: int = 85000,
) -> tuple[str, str]:
    """Return (prompt_header_text, transcript_context_text) for a scraped video item."""
    prompt_body = (custom_prompt or "").strip() or DEFAULT_CUSTOM_PROMPT
    title = str(item.get("title") or "Untitled Video")
    url = str(item.get("url") or "")
    duration_label = str(item.get("duration_label") or "")

    meta_parts = [f"VIDEO TITLE: {title}", f"VIDEO URL: {url}"]
    if duration_label:
        meta_parts.append(f"DURATION: {duration_label}")

    chapters = item.get("chapters") or []
    if chapters:
        ch_lines = [f"  - [{c.get('timestamp', '00:00:00')}] {c.get('title', '')}" for c in chapters[:25]]
        meta_parts.append("CHAPTERS:\n" + "\n".join(ch_lines))

    peaks = item.get("heatmap_peaks") or []
    if peaks:
        pk_lines = [
            f"  - {p.get('timestamp', '')} - {p.get('end_timestamp', '')} ({p.get('score_pct', 0)}% replay peak)"
            for p in peaks[:10]
        ]
        meta_parts.append("MOST REPLAYED PEAKS:\n" + "\n".join(pk_lines))

    raw_transcript = str(item.get("transcript_text") or "").strip()
    transcript = _compact_transcript_if_needed(raw_transcript, max_chars=max_chars)
    transcript_block = "\n".join(meta_parts) + "\n\nTIMESTAMPED TRANSCRIPT:\n" + transcript
    return prompt_body, transcript_block


# ---------------------------------------------------------------------------
# Channel-Routed Queues (synced with Idea Profiles & MyCliper)
# ---------------------------------------------------------------------------

@contextmanager
def _queue_lock() -> Iterator[None]:
    with CHANNEL_QUEUES_LOCK.open("a+", encoding="utf-8") as lf:
        fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(lf.fileno(), fcntl.LOCK_UN)


def _default_output_folder(profile_id: str, name: str) -> str:
    known = {
        "scraper_1": str(ONELINECLIPS_ROOT / "vbhaiya clips"),
        "scraper_2": str(ONELINECLIPS_ROOT / "gaming clips"),
        "scraper_3": str(ONELINECLIPS_ROOT / "fin clips"),
    }
    if profile_id in known:
        return known[profile_id]
    slug = re.sub(r"[^a-zA-Z0-9_-]+", " ", name or profile_id).strip().lower() or profile_id
    return str(ONELINECLIPS_ROOT / f"{slug} clips")


def _load_queues_unlocked() -> dict[str, Any]:
    if not CHANNEL_QUEUES_PATH.exists():
        return {"active_channel_id": "scraper_1", "queues": {}}
    try:
        with CHANNEL_QUEUES_PATH.open("r", encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data.get("queues"), dict):
            data["queues"] = {}
        return data
    except Exception:
        return {"active_channel_id": "scraper_1", "queues": {}}


def _save_queues_unlocked(data: dict[str, Any]) -> None:
    tmp = CHANNEL_QUEUES_PATH.with_name(f"{CHANNEL_QUEUES_PATH.stem}.{os.getpid()}.tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)
    tmp.replace(CHANNEL_QUEUES_PATH)


def sync_queues_with_idea_profiles() -> dict[str, Any]:
    """Ensure every Idea Extractor channel has a routed queue entry."""
    idea_cfg = load_idea_config()
    profiles = idea_cfg.get("profiles", {})
    with _queue_lock():
        qdata = _load_queues_unlocked()
        queues = qdata.setdefault("queues", {})
        changed = False
        for pid, pcfg in profiles.items():
            out_folder = str(pcfg.get("output_folder") or _default_output_folder(pid, pcfg.get("name", pid))).strip()
            if pid not in queues:
                queues[pid] = {
                    "profile_id": pid,
                    "name": pcfg.get("name", pid),
                    "output_folder": out_folder,
                    "subfolder_per_video": False,
                    "updated_at": datetime.now().isoformat(timespec="seconds"),
                    "items": [],
                }
                changed = True
            else:
                if pcfg.get("name") and queues[pid].get("name") != pcfg.get("name"):
                    queues[pid]["name"] = pcfg.get("name")
                    changed = True
                if out_folder and queues[pid].get("output_folder") != out_folder:
                    queues[pid]["output_folder"] = out_folder
                    changed = True
        if changed or not CHANNEL_QUEUES_PATH.exists():
            _save_queues_unlocked(qdata)
        return qdata


def load_channel_queues() -> dict[str, Any]:
    """Load all channel-routed queues (auto-synced with idea_profiles.json)."""
    return sync_queues_with_idea_profiles()


def upsert_channel_queue_item(
    profile_id: str,
    video_id: str,
    url: str,
    title: str,
    timestamps: str,
    generated_by: str = "",
    status: str = "ready",
) -> dict[str, Any]:
    """Add or update a video+timestamps card in the channel's routed queue."""
    sync_queues_with_idea_profiles()
    clean_ts, clip_count = extract_clean_timestamp_lines(timestamps)
    final_ts = clean_ts if clean_ts else timestamps.strip()

    with _queue_lock():
        qdata = _load_queues_unlocked()
        queues = qdata.setdefault("queues", {})
        q = queues.setdefault(
            profile_id,
            {
                "profile_id": profile_id,
                "name": profile_id,
                "output_folder": _default_output_folder(profile_id, profile_id),
                "subfolder_per_video": False,
                "updated_at": datetime.now().isoformat(timespec="seconds"),
                "items": [],
            },
        )
        items = q.setdefault("items", [])
        now_iso = datetime.now().isoformat(timespec="seconds")
        existing = next(
            (it for it in items if (video_id and it.get("video_id") == video_id) or (url and it.get("url") == url)),
            None,
        )
        if existing:
            existing["url"] = url
            existing["title"] = title or existing.get("title", "")
            existing["timestamps"] = final_ts
            existing["clip_count"] = clip_count
            existing["status"] = status
            if generated_by:
                existing["generated_by"] = generated_by
            existing["updated_at"] = now_iso
        else:
            items.append(
                {
                    "video_id": video_id or f"custom_{int(time.time() * 1000)}",
                    "url": url,
                    "title": title,
                    "timestamps": final_ts,
                    "clip_count": clip_count,
                    "status": status,
                    "generated_by": generated_by,
                    "updated_at": now_iso,
                }
            )
        q["updated_at"] = now_iso
        _save_queues_unlocked(qdata)
        return q


def delete_channel_queue_item(profile_id: str, video_id: str | None = None, index: int | None = None) -> dict[str, Any]:
    """Delete one item from a channel's routed queue."""
    with _queue_lock():
        qdata = _load_queues_unlocked()
        q = qdata.get("queues", {}).get(profile_id)
        if not q:
            return {"ok": False, "removed": 0}
        items = q.get("items", [])
        before = len(items)
        if video_id:
            items = [it for it in items if it.get("video_id") != video_id]
        elif index is not None and 0 <= index < len(items):
            items.pop(index)
        q["items"] = items
        q["updated_at"] = datetime.now().isoformat(timespec="seconds")
        _save_queues_unlocked(qdata)
        return {"ok": True, "removed": before - len(items)}


def clear_channel_queue(profile_id: str) -> dict[str, Any]:
    """Clear all queued items for a channel."""
    with _queue_lock():
        qdata = _load_queues_unlocked()
        q = qdata.get("queues", {}).get(profile_id)
        if not q:
            return {"ok": True, "removed": 0}
        removed = len(q.get("items", []))
        q["items"] = []
        q["updated_at"] = datetime.now().isoformat(timespec="seconds")
        _save_queues_unlocked(qdata)
        return {"ok": True, "removed": removed}


def delete_channel_queue(profile_id: str) -> dict[str, Any]:
    """Delete a channel queue entry completely (used when deleting a channel)."""
    with _queue_lock():
        qdata = _load_queues_unlocked()
        existed = profile_id in qdata.get("queues", {})
        if existed:
            qdata["queues"].pop(profile_id, None)
            _save_queues_unlocked(qdata)
        return {"ok": True, "deleted": existed}


def update_channel_queue_settings(
    profile_id: str,
    subfolder_per_video: bool | None = None,
    output_folder: str | None = None,
) -> dict[str, Any]:
    """Update queue routing options for a channel."""
    sync_queues_with_idea_profiles()
    with _queue_lock():
        qdata = _load_queues_unlocked()
        q = qdata.get("queues", {}).get(profile_id)
        if not q:
            return {"ok": False}
        if subfolder_per_video is not None:
            q["subfolder_per_video"] = bool(subfolder_per_video)
        if output_folder is not None and output_folder.strip():
            q["output_folder"] = output_folder.strip()
        q["updated_at"] = datetime.now().isoformat(timespec="seconds")
        _save_queues_unlocked(qdata)
        return {"ok": True, "queue": q}


def push_channel_queue_to_mycliper(profile_id: str) -> dict[str, Any]:
    """Write a channel's routed queue into mycliper/queue_state.json for instant clipping."""
    qdata = load_channel_queues()
    q = qdata.get("queues", {}).get(profile_id)
    if not q:
        raise ValueError(f"Unknown channel queue '{profile_id}'")

    with _queue_lock():
        qdata["active_channel_id"] = profile_id
        _save_queues_unlocked(qdata)

    items = [
        {
            "url": str(it.get("url", "")).strip(),
            "timestamps": str(it.get("timestamps", "")).strip(),
            "title": str(it.get("title", "")).strip(),
        }
        for it in q.get("items", [])
        if str(it.get("url", "")).strip() and str(it.get("timestamps", "")).strip()
    ]
    if not items:
        items = [{"url": "", "timestamps": ""}]

    out_folder = str(q.get("output_folder") or _default_output_folder(profile_id, q.get("name", profile_id)))
    Path(out_folder).expanduser().mkdir(parents=True, exist_ok=True)

    payload = {
        "active_channel_id": profile_id,
        "channel_name": q.get("name", profile_id),
        "output_folder": out_folder,
        "subfolder_per_video": bool(q.get("subfolder_per_video", False)),
        "items": items,
    }
    MYCLIPER_DIR.mkdir(parents=True, exist_ok=True)
    # Write a dedicated per-channel queue file so simultaneous scrapers never overwrite each other
    safe_ch = re.sub(r"[^a-zA-Z0-9_-]+", "_", profile_id).strip("_")[:40] or "channel"
    inst_dir = MYCLIPER_DIR / "instances" / f"ch_{safe_ch}"
    inst_dir.mkdir(parents=True, exist_ok=True)
    per_channel_q = inst_dir / "queue_state.json"
    ch_tmp = per_channel_q.with_name(f"queue_state.{os.getpid()}.tmp")
    with ch_tmp.open("w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)
    ch_tmp.replace(per_channel_q)

    # Also update the legacy shared queue_state.json safely under a lock
    with MYCLIPER_QUEUE_LOCK.open("a+", encoding="utf-8") as lf:
        fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
        try:
            tmp = MYCLIPER_QUEUE_STATE_PATH.with_name(f"queue_state.{os.getpid()}.tmp")
            with tmp.open("w", encoding="utf-8") as f:
                json.dump(payload, f, indent=2, ensure_ascii=False)
            tmp.replace(MYCLIPER_QUEUE_STATE_PATH)
        finally:
            fcntl.flock(lf.fileno(), fcntl.LOCK_UN)

    return {
        "ok": True,
        "profile_id": profile_id,
        "channel_name": payload["channel_name"],
        "output_folder": out_folder,
        "item_count": len([it for it in items if it.get("url")]),
        "queue_state_path": str(per_channel_q),
        "shared_queue_state_path": str(MYCLIPER_QUEUE_STATE_PATH),
    }


def _update_idea_item_timestamps(
    profile_id: str,
    video_id: str,
    timestamps_text: str = "",
    status: str = "done",
    generated_by: str = "",
    error_message: str = "",
) -> None:
    """Persist generated timestamp state on the scraped item in idea_data/<profile_id>.json."""
    _, count = extract_clean_timestamp_lines(timestamps_text)
    with _data_lock(profile_id):
        path = _data_path(profile_id)
        if not path.exists():
            return
        try:
            with path.open("r", encoding="utf-8") as f:
                pdata = json.load(f)
            if not isinstance(pdata, dict):
                pdata = _default_profile_data()
        except Exception:
            return
        item = pdata.get("items", {}).get(video_id)
        if not item:
            return
        if timestamps_text:
            item["generated_timestamps"] = timestamps_text
            item["timestamps_clip_count"] = count
        item["timestamps_status"] = status
        if generated_by:
            item["timestamps_profile"] = generated_by
        if error_message:
            item["timestamps_error"] = error_message
        elif status == "done":
            item["timestamps_error"] = ""
            item["timestamps_generated_at"] = datetime.now().isoformat(timespec="seconds")
        _write_profile_data_unlocked(profile_id, pdata)


# ---------------------------------------------------------------------------
# Playwright Claude Web Runner
# ---------------------------------------------------------------------------

def _response_selector_for(provider: str) -> str:
    return GEMINI_RESPONSE_SELECTOR if normalize_ai_provider(provider) == "gemini" else CLAUDE_RESPONSE_SELECTOR


def _find_gemini_editor(page: Any, timeout_ms: int = 20000, provider: str = DEFAULT_AI_PROVIDER) -> Any:
    prov = normalize_ai_provider(provider)
    label = provider_display_name(prov)
    if prov == "gemini":
        selectors = (
            'div.ql-editor[contenteditable="true"]',
            'rich-textarea div[contenteditable="true"]',
            'div[role="textbox"][contenteditable="true"]',
            'textarea[aria-label*="prompt" i]',
            'textarea[placeholder*="Gemini" i]',
            'textarea[placeholder*="Ask" i]',
        )
    else:
        selectors = (
            'div.ProseMirror[contenteditable="true"]',
            'fieldset div[contenteditable="true"]',
            'div[contenteditable="true"][data-placeholder]',
            'div[role="textbox"][contenteditable="true"]',
            'textarea[placeholder*="Reply" i]',
            'textarea[placeholder*="help" i]',
        )
    deadline = time.time() + (timeout_ms / 1000.0)
    while time.time() < deadline:
        url = (page.url or "").lower()
        if prov == "gemini":
            if "accounts.google.com" in url or "/servicelogin" in url:
                raise GeminiAuthError(f"Redirected to Google Sign-In. Click 'Open Chrome Profile' with Gemini selected and sign in.")
        else:
            if "claude.ai/login" in url or "accounts.google.com" in url or "/login" in url or "/signin" in url:
                raise GeminiAuthError("Redirected to Claude Sign-In. Click 'Open Chrome Profile' with Claude selected and sign in.")
        for sel in selectors:
            loc = page.locator(sel).first
            try:
                if loc.count() > 0 and loc.is_visible(timeout=400):
                    return loc
            except Exception:
                pass
        # Check if a prominent login/sign-in button is blocking the page
        try:
            if prov == "gemini":
                sign_in = page.locator(
                    'a[aria-label*="Sign in" i], button:has-text("Sign in"), a:has-text("Sign in")'
                ).first
            else:
                sign_in = page.locator(
                    'button:has-text("Continue with Google"), '
                    'button:has-text("Continue with email"), '
                    'a:has-text("Log in"), button:has-text("Log in"), '
                    'a:has-text("Sign in"), button:has-text("Sign in")'
                ).first
            if sign_in.count() > 0 and sign_in.is_visible(timeout=250):
                raise GeminiAuthError(f"{label} profile is signed out. Click 'Open Chrome Profile' to sign in once.")
        except GeminiAuthError:
            raise
        except Exception:
            pass
        page.wait_for_timeout(450)
    raise RuntimeError(f"Could not find {label} prompt input box. Check Chrome window or {label} UI.")


def _try_select_gemini_model(page: Any, preferred_model: str, logger: logging.Logger, provider: str = DEFAULT_AI_PROVIDER) -> None:
    prov = normalize_ai_provider(provider)
    pref = (preferred_model or "auto").strip().lower()
    if pref in ("", "auto", "default"):
        return
    if prov == "gemini":
        if pref in ("sonnet", "opus", "haiku"):
            return
        if pref == "pro":
            keywords = ("pro", "2.5 pro")
        elif pref == "thinking":
            keywords = ("thinking", "pro")
        elif pref == "flash":
            keywords = ("flash",)
        else:
            keywords = (pref,)
        btn_selector = (
            'button[data-test-id="bard-mode-menu-button"], '
            'button[aria-label*="mode" i], '
            'button[aria-label*="model" i], '
            'button:has-text("Flash"), button:has-text("Pro"), button:has-text("Thinking")'
        )
        menu_selector = '[role="menuitem"], [role="option"], mat-option, button[data-test-id*="mode-option"]'
    else:
        if pref == "flash":
            keywords = ("haiku", "sonnet")
        elif pref == "pro":
            keywords = ("opus", "sonnet")
        elif pref == "thinking":
            keywords = ("opus", "sonnet", "thinking")
        else:
            keywords = (pref,)
        btn_selector = (
            'button[data-testid="model-selector-dropdown"], '
            'button[aria-label*="model" i], '
            'button:has-text("Sonnet"), button:has-text("Opus"), button:has-text("Haiku")'
        )
        menu_selector = '[role="menuitem"], [role="option"], div[data-testid*="model-selector"]'
    try:
        btn = page.locator(btn_selector).first
        if btn.count() == 0 or not btn.is_visible(timeout=1200):
            return
        cur_txt = (btn.inner_text(timeout=800) or "").lower()
        if any(k in cur_txt for k in keywords):
            return
        btn.click(timeout=2000)
        page.wait_for_timeout(600)
        menu_items = page.locator(menu_selector)
        count = menu_items.count()
        for i in range(min(count, 16)):
            opt = menu_items.nth(i)
            try:
                txt = (opt.inner_text(timeout=500) or "").lower()
                if any(k in txt for k in keywords):
                    opt.click(timeout=1500)
                    page.wait_for_timeout(500)
                    logger.info("Selected %s model option: %s", provider_display_name(prov), txt.splitlines()[0][:60])
                    return
            except Exception:
                continue
        page.keyboard.press("Escape")
    except Exception:
        pass


def _paste_text_into_editor(page: Any, editor: Any, text: str) -> None:
    """Fast, reliable paste into Claude's ProseMirror contenteditable editor."""
    editor.click(timeout=3000)
    page.wait_for_timeout(150)
    ok = page.evaluate(
        """([el, val]) => {
            try {
                el.focus();
                const dt = new DataTransfer();
                dt.setData('text/plain', val);
                const evt = new ClipboardEvent('paste', {
                    clipboardData: dt,
                    bubbles: true,
                    cancelable: true
                });
                el.dispatchEvent(evt);
                if ((el.innerText || el.value || '').trim().length >= Math.min(20, val.length)) {
                    return true;
                }
                if (el.tagName === 'TEXTAREA' || el.tagName === 'INPUT') {
                    el.value = val;
                    el.dispatchEvent(new Event('input', { bubbles: true }));
                    return true;
                }
                document.execCommand('selectAll', false, null);
                document.execCommand('insertText', false, val);
                el.dispatchEvent(new Event('input', { bubbles: true }));
                return (el.innerText || '').trim().length >= Math.min(20, val.length);
            } catch (e) {
                return false;
            }
        }""",
        [editor.element_handle(), text],
    )
    if not ok:
        editor.fill(text)


def _try_attach_transcript_file(page: Any, file_path: Path, logger: logging.Logger, provider: str = DEFAULT_AI_PROVIDER) -> bool:
    """Attempt to attach a .txt transcript file in Claude or Gemini Web UI."""
    prov = normalize_ai_provider(provider)
    for sel in ('input[data-testid="file-upload"]', 'input[type="file"]'):
        try:
            file_input = page.locator(sel).first
            if file_input.count() > 0:
                file_input.set_input_files(str(file_path))
                page.wait_for_timeout(1800)
                return True
        except Exception:
            pass

    # Try opening the '+' / Attach menu to trigger file chooser
    if prov == "gemini":
        upload_triggers = (
            'button[data-test-id="upload-file-button"]',
            'button[aria-label*="Open upload" i]',
            'button[aria-label*="Upload" i]',
            'button[aria-label*="Add files" i]',
            'button[aria-label*="Add content" i]',
        )
    else:
        upload_triggers = (
            'button[aria-label*="Attach" i]',
            'button[aria-label*="Upload" i]',
            'button[aria-label*="Add content" i]',
            'button[aria-label*="Add file" i]',
            'button[data-testid*="attach" i]',
            'button[data-testid*="file-upload" i]',
        )
    for sel in upload_triggers:
        btn = page.locator(sel).first
        try:
            if btn.count() > 0 and btn.is_visible(timeout=800):
                btn.click(timeout=1500)
                page.wait_for_timeout(500)
                file_input = page.locator('input[type="file"]').first
                if file_input.count() > 0:
                    file_input.set_input_files(str(file_path))
                    page.wait_for_timeout(1800)
                    return True
                upload_opt = page.locator('button:has-text("Upload"), [role="menuitem"]:has-text("Upload"), [role="menuitem"]:has-text("file")').first
                if upload_opt.count() > 0 and upload_opt.is_visible(timeout=800):
                    with page.expect_file_chooser(timeout=4000) as fc_info:
                        upload_opt.click(timeout=1500)
                    fc_info.value.set_files(str(file_path))
                    page.wait_for_timeout(1800)
                    return True
        except Exception as exc:
            logger.debug("File upload trigger %s skipped: %s", sel, exc)
    return False


def _click_send(page: Any, editor: Any, provider: str = DEFAULT_AI_PROVIDER) -> None:
    if normalize_ai_provider(provider) == "gemini":
        send_selectors = (
            'button.send-button:not([disabled])',
            'button[aria-label*="Send message" i]:not([disabled])',
            'button[aria-label*="Send" i]:not([disabled])',
            'button[mattooltip*="Send" i]:not([disabled])',
        )
    else:
        send_selectors = (
            'button[aria-label="Send message"]:not([disabled])',
            'button[aria-label*="Send" i]:not([disabled])',
            'button[data-testid*="send" i]:not([disabled])',
        )
    for sel in send_selectors:
        btn = page.locator(sel).first
        try:
            if btn.count() > 0 and btn.is_visible(timeout=800):
                btn.click(timeout=2000)
                return
        except Exception:
            pass
    editor.press("Enter")


def _wait_for_gemini_response(page: Any, prev_count: int, timeout_sec: int = 180, provider: str = DEFAULT_AI_PROVIDER) -> str:
    """Wait until Claude or Gemini starts and completes its response, then return the assistant text."""
    prov = normalize_ai_provider(provider)
    label = provider_display_name(prov)
    resp_sel = _response_selector_for(prov)
    stop_sel = 'button[aria-label*="Stop" i], button.stop-button, button:has-text("Stop generating"), button:has-text("Stop response")'
    deadline = time.time() + timeout_sec

    # 1. Wait for a new response node to appear
    while time.time() < deadline:
        try:
            if page.locator(resp_sel).count() > prev_count:
                break
        except Exception:
            pass
        # Check for immediate rate-limit banner before any response renders
        try:
            body_low = (page.locator("body").inner_text(timeout=800) or "").lower()
            for pat in RATE_LIMIT_PATTERNS:
                if pat in body_low:
                    raise GeminiRateLimitError(f"{label} rate limit detected ({pat}).")
        except GeminiRateLimitError:
            raise
        except Exception:
            pass
        page.wait_for_timeout(500)

    last_text = ""
    stable_ticks = 0
    while time.time() < deadline:
        page.wait_for_timeout(900)
        try:
            loc = page.locator(resp_sel)
            cnt = loc.count()
            if cnt == 0:
                continue
            cur_text = (loc.nth(cnt - 1).inner_text(timeout=2000) or "").strip()
        except Exception:
            continue

        is_generating = False
        try:
            stop_btn = page.locator(stop_sel).first
            is_generating = stop_btn.count() > 0 and stop_btn.is_visible(timeout=250)
        except Exception:
            pass
        if not is_generating:
            try:
                is_generating = page.locator('[data-is-streaming="true"]').count() > 0
            except Exception:
                pass

        if cur_text and cur_text == last_text and not is_generating:
            stable_ticks += 1
            if stable_ticks >= 3:
                return cur_text
        else:
            last_text = cur_text
            stable_ticks = 0

        # Check toast/snackbar rate-limit banners on page
        try:
            body_low = (page.locator("body").inner_text(timeout=1000) or "").lower()
            for pat in RATE_LIMIT_PATTERNS:
                if pat in body_low and not TIMESTAMP_LINE_RE.search(cur_text):
                    raise GeminiRateLimitError(f"{label} rate limit detected ({pat}).")
        except GeminiRateLimitError:
            raise
        except Exception:
            pass

    if last_text:
        return last_text
    raise RuntimeError(f"Timed out waiting for {label} response.")


def _run_single_video_on_page(
    page: Any,
    target_url: str,
    preferred_model: str,
    prompt_text: str,
    transcript_block: str,
    video_id: str,
    logger: logging.Logger,
    provider: str = DEFAULT_AI_PROVIDER,
) -> str:
    """Open fresh chat on Claude or Gemini page, send prompt+transcript, and return raw response."""
    prov = normalize_ai_provider(provider)
    label = provider_display_name(prov)
    resp_sel = _response_selector_for(prov)
    page.goto(target_url, wait_until="domcontentloaded", timeout=45000)
    page.wait_for_timeout(2000)

    editor = _find_gemini_editor(page, timeout_ms=25000, provider=prov)
    _try_select_gemini_model(page, preferred_model, logger, provider=prov)
    editor = _find_gemini_editor(page, timeout_ms=10000, provider=prov)

    prev_resp_count = page.locator(resp_sel).count()

    attached = False
    tmp_file: Path | None = None
    if len(transcript_block) > 15000:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            prefix=f"transcript_{video_id}_",
            suffix=".txt",
            dir=str(LOG_DIR),
            delete=False,
        ) as tf:
            tf.write(transcript_block)
            tmp_file = Path(tf.name)
        attached = _try_attach_transcript_file(page, tmp_file, logger, provider=prov)

    try:
        if attached:
            full_prompt = (
                f"{prompt_text}\n\n"
                "Analyze the attached timestamped transcript file and follow every rule above."
            )
            _paste_text_into_editor(page, editor, full_prompt)
        else:
            full_prompt = f"{prompt_text}\n\n---\n{transcript_block}"
            _paste_text_into_editor(page, editor, full_prompt)

        page.wait_for_timeout(600)
        _click_send(page, editor, provider=prov)
        raw_response = _wait_for_gemini_response(page, prev_resp_count, timeout_sec=190, provider=prov)
    finally:
        if tmp_file and tmp_file.exists():
            try:
                tmp_file.unlink()
            except Exception:
                pass

    low = raw_response.lower()
    if any(pat in low for pat in RATE_LIMIT_PATTERNS) and not TIMESTAMP_LINE_RE.search(raw_response):
        raise GeminiRateLimitError(f"{label} reported limit: {raw_response[:160]}")
    return raw_response


def generate_timestamps_for_channel(
    profile_id: str,
    video_ids: list[str] | None = None,
    gemini_profile_id: str | None = None,
    provider: str | None = None,
    sync_to_mycliper: bool = True,
    logger: logging.Logger | None = None,
) -> dict[str, Any]:
    """
    Run Claude or Gemini Chrome automation for approved videos in a channel/Idea profile,
    save clean timestamps into the channel's routed queue, and optionally sync to mycliper.
    Persists the last-used provider as the default in gemini_config.json.
    Automatically rotates from Pro -> Free profiles if a profile hits a rate limit.
    """
    from playwright.sync_api import sync_playwright

    log = logger or setup_gemini_logging()
    idea_cfg = load_idea_config()
    channel_cfg = idea_cfg.get("profiles", {}).get(profile_id)
    if not channel_cfg:
        raise ValueError(f"Unknown channel/idea profile '{profile_id}'")

    gem_cfg = load_gemini_config()
    active_provider = normalize_ai_provider(provider, fallback=get_default_ai_provider(gem_cfg))
    provider_label = provider_display_name(active_provider)
    if provider and str(provider).strip():
        set_default_ai_provider(active_provider)
        gem_cfg["default_provider"] = active_provider

    pdata = load_profile_data(profile_id)
    all_items = list(pdata.get("items", {}).values())
    approved = [it for it in all_items if it.get("status") == "approved"]
    if video_ids:
        wanted = set(video_ids)
        targets = [it for it in approved if it.get("video_id") in wanted]
    else:
        targets = [it for it in approved if not it.get("generated_timestamps")]

    if not targets:
        log.info("[%s] No approved videos queued for %s timestamp generation.", profile_id, provider_label)
        return {"ok": True, "provider": active_provider, "processed": 0, "succeeded": 0, "failed": 0}

    ordered_accounts = get_ordered_gemini_profiles(gem_cfg)
    if gemini_profile_id and gemini_profile_id in gem_cfg.get("profiles", {}):
        chosen = (gemini_profile_id, gem_cfg["profiles"][gemini_profile_id])
        ordered_accounts = [chosen] + [x for x in ordered_accounts if x[0] != gemini_profile_id]

    if not ordered_accounts:
        raise RuntimeError(f"No enabled {provider_label} Chrome profiles found in gemini_config.json.")

    custom_prompt = str(channel_cfg.get("custom_prompt") or "").strip()
    browser_channel = str(gem_cfg.get("browser_channel", "chrome"))
    delay_sec = max(5, int(gem_cfg.get("delay_between_videos_sec", 18)))

    succeeded = 0
    failed = 0
    exhausted_gids: set[str] = set()
    notified_error = False
    abort_all = False

    with sync_playwright() as p:
        active_gid: str | None = None
        active_pdir: Path | None = None
        active_context: Any = None
        active_page: Any = None
        active_preview: PreviewSession | None = None
        active_lease: Any = None

        def _close_active(status: str = "done", message: str = "Closed") -> None:
            nonlocal active_gid, active_pdir, active_context, active_page, active_preview, active_lease
            if active_preview is not None:
                active_preview.finish(status=status, message=message, page=active_page)
            force_close_profile_context(active_context, active_pdir)
            _release_profile_lease(active_lease)
            active_gid = None
            active_pdir = None
            active_context = None
            active_page = None
            active_preview = None
            active_lease = None

        try:
            for item_idx, item in enumerate(targets):
                vid = str(item.get("video_id") or "")
                title = str(item.get("title") or vid)
                url = str(item.get("url") or "")

                if not item.get("transcript_text"):
                    tr = get_item_transcript(profile_id, vid)
                    item["transcript_text"] = tr.get("transcript_text", "")
                if not item.get("transcript_text"):
                    log.warning("[%s] Skipping '%s' — no transcript available.", profile_id, title[:55])
                    _update_idea_item_timestamps(profile_id, vid, status="error", error_message="No transcript available.")
                    failed += 1
                    continue

                _update_idea_item_timestamps(profile_id, vid, status="generating")
                prompt_text, transcript_block = build_gemini_payload(item, custom_prompt)

                done_this_video = False
                while True:
                    if active_gid is not None and active_context is not None and active_gid not in exhausted_gids:
                        gid = active_gid
                        gcfg = dict(gem_cfg.get("profiles", {}).get(gid) or {})
                        if not gcfg:
                            gcfg = next((c for k, c in ordered_accounts if k == gid), {})
                    else:
                        _close_active(status="done", message=f"Switching {provider_label} profile")
                        sel_gid, sel_cfg, sel_lease = _select_free_leased_account(
                            ordered_accounts,
                            exhausted_gids,
                            log,
                            profile_id,
                        )
                        if sel_gid is None or sel_cfg is None:
                            break
                        gid, gcfg, active_lease = sel_gid, sel_cfg, sel_lease

                    target_url = _resolve_target_url(active_provider, channel_cfg, gcfg)
                    pref_model = str(gcfg.get("preferred_model") or ("pro" if gcfg.get("tier") == "pro" else "auto"))
                    pdir = _resolve_profile_dir(gcfg.get("profile_dir"), gid)

                    if active_gid != gid or active_context is None:
                        g_headless = resolve_headless(gem_cfg, gcfg, default=True)
                        log.info(
                            "[%s] Opening %s Chrome profile '%s' (%s, box=%s)...",
                            profile_id,
                            provider_label,
                            gcfg.get("name", gid),
                            gcfg.get("tier", "free"),
                            g_headless,
                        )
                        cdp_port = allocate_free_port()
                        active_preview = PreviewSession(
                            bot="gemini",
                            profile_id=gid,
                            label=f"{provider_label}: {gcfg.get('name', gid)}",
                            headless=g_headless,
                            cdp_port=cdp_port,
                        )
                        locked, lock_pid = check_and_clear_profile_lock(pdir)
                        if locked:
                            msg = (
                                f"Chrome profile '{gid}' is already open"
                                f"{f' (PID {lock_pid})' if lock_pid else ''}. "
                                f"Finish signing into {provider_label}, then quit that Chrome window (Cmd+Q on Mac) and run again."
                            )
                            log.error("[%s] %s", profile_id, msg)
                            active_preview.finish(status="error", message=msg[:220])
                            active_preview = None
                            _release_profile_lease(active_lease)
                            active_lease = None
                            if not notified_error:
                                notify_macos(f"{provider_label} Error", f"Profile '{gid}' is open in Chrome. Quit it (Cmd+Q) and retry.")
                                notified_error = True
                            _update_idea_item_timestamps(profile_id, vid, status="error", error_message=msg[:240])
                            failed += 1
                            done_this_video = True
                            abort_all = True
                            break

                        try:
                            active_context = p.chromium.launch_persistent_context(
                                user_data_dir=str(pdir),
                                channel=browser_channel,
                                headless=g_headless,
                                args=build_chrome_args(g_headless, extra=["--no-sandbox"], cdp_port=cdp_port),
                                **build_context_kwargs(g_headless),
                            )
                        except Exception as launch_exc:
                            err_s = str(launch_exc)
                            if "ProcessSingleton" in err_s or "SingletonLock" in err_s:
                                msg = (
                                    f"Chrome profile '{gid}' is already open in another Chrome window. "
                                    "Quit that Chrome window (Cmd+Q on Mac) and run again."
                                )
                                log.error("[%s] %s", profile_id, msg)
                                active_preview.finish(status="error", message=msg[:220])
                                active_preview = None
                                _release_profile_lease(active_lease)
                                active_lease = None
                                if not notified_error:
                                    notify_macos(f"{provider_label} Error", f"Profile '{gid}' is open in Chrome. Quit it (Cmd+Q) and retry.")
                                    notified_error = True
                                _update_idea_item_timestamps(profile_id, vid, status="error", error_message=msg[:240])
                                failed += 1
                                done_this_video = True
                                abort_all = True
                                break
                            _release_profile_lease(active_lease)
                            active_lease = None
                            raise
                        active_page = active_context.pages[0] if active_context.pages else active_context.new_page()
                        active_preview.attach_page(active_page)
                        active_preview.capture(active_page, status="running", message=f"{provider_label} browser ready.", force=True)
                        active_gid = gid
                        active_pdir = pdir

                    if active_preview is not None:
                        active_preview.update(status="running", message=f"[{provider_label}] Generating timestamps: {title[:50]}")
                    log.info("[%s] Generating timestamps for '%s' via %s (%s)...", profile_id, title[:50], gid, provider_label)
                    try:
                        raw_resp = _run_single_video_on_page(
                            page=active_page,
                            target_url=target_url,
                            preferred_model=pref_model,
                            prompt_text=prompt_text,
                            transcript_block=transcript_block,
                            video_id=vid,
                            logger=log,
                            provider=active_provider,
                        )
                    except GeminiRateLimitError as rl_exc:
                        try:
                            err_shot = LOG_DIR / f"gemini_limit_{gid}_{int(time.time())}.png"
                            active_page.screenshot(path=str(err_shot))
                        except Exception:
                            pass
                        log.warning("[%s] Profile '%s' hit %s rate limit (%s). Cooling down & rotating...", profile_id, gid, provider_label, rl_exc)
                        if not notified_error:
                            notify_macos(f"{provider_label} Error", "Rate limit hit — rotating profile.")
                            notified_error = True
                        set_gemini_profile_cooldown(gid, minutes=180)
                        exhausted_gids.add(gid)
                        _close_active(status="error", message=f"Rate limited: {str(rl_exc)[:160]}")
                        continue
                    except GeminiAuthError as auth_exc:
                        log.warning("[%s] Profile '%s' needs %s login (%s). Trying next profile...", profile_id, gid, provider_label, auth_exc)
                        if not notified_error:
                            notify_macos(f"{provider_label} Error", f"{provider_label} login needed — open Chrome profile to sign in.")
                            notified_error = True
                        exhausted_gids.add(gid)
                        _close_active(status="needs_login", message=f"Login needed: {str(auth_exc)[:160]}")
                        continue
                    except Exception as exc:
                        try:
                            err_shot = LOG_DIR / f"gemini_error_{gid}_{int(time.time())}.png"
                            if active_page:
                                active_page.screenshot(path=str(err_shot))
                        except Exception:
                            pass
                        log.error("[%s] Failed on '%s' via %s (%s): %s", profile_id, title[:45], gid, provider_label, exc)
                        _update_idea_item_timestamps(profile_id, vid, status="error", error_message=str(exc)[:240])
                        failed += 1
                        done_this_video = True
                        break

                    clean_ts, clip_count = extract_clean_timestamp_lines(raw_resp)
                    if clip_count == 0:
                        msg = f"{provider_label} returned no valid HH:MM:SS - HH:MM:SS lines. Snippet: {raw_resp[:220]}"
                        log.error("[%s] %s", profile_id, msg)
                        _update_idea_item_timestamps(profile_id, vid, status="error", error_message=msg[:240])
                        failed += 1
                        done_this_video = True
                        break

                    gen_tag = f"{gid}:{active_provider}"
                    mark_gemini_profile_used(gid)
                    _update_idea_item_timestamps(
                        profile_id,
                        vid,
                        timestamps_text=clean_ts,
                        status="done",
                        generated_by=gen_tag,
                    )
                    upsert_channel_queue_item(
                        profile_id=profile_id,
                        video_id=vid,
                        url=url,
                        title=title,
                        timestamps=clean_ts,
                        generated_by=gen_tag,
                        status="ready",
                    )
                    log.info("[%s] + Extracted %d clip timestamp(s) for '%s' via %s (%s).", profile_id, clip_count, title[:45], gid, provider_label)
                    succeeded += 1
                    done_this_video = True
                    break

                if abort_all:
                    break

                if not done_this_video:
                    msg = f"All enabled {provider_label} Chrome profiles hit rate limit or need login."
                    log.error("[%s] %s", profile_id, msg)
                    _update_idea_item_timestamps(profile_id, vid, status="error", error_message=msg)
                    failed += 1
                    break

                if item_idx < len(targets) - 1:
                    wait_s = delay_sec + random.uniform(1.5, 6.5)
                    log.info("[%s] Pacing delay: waiting %.1fs before next video...", profile_id, wait_s)
                    time.sleep(wait_s)
        finally:
            _close_active(status="done" if failed == 0 else "error", message=f"Done ({succeeded} ok, {failed} failed)")
            if failed > 0 and not notified_error:
                notify_macos(f"{provider_label} Error", f"Failed on {failed} video(s) ({succeeded} succeeded). Check log.")

    if sync_to_mycliper and succeeded > 0:
        push_channel_queue_to_mycliper(profile_id)
        log.info("[%s] Synced channel queue to mycliper/queue_state.json.", profile_id)

    return {
        "ok": failed == 0,
        "provider": active_provider,
        "processed": succeeded + failed,
        "succeeded": succeeded,
        "failed": failed,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Claude / Gemini Chrome Timestamp Generator & Channel Queue Bridge")
    parser.add_argument("--generate", action="store_true", help="Generate timestamps for approved videos")
    parser.add_argument("--profile", type=str, help="Idea/channel profile ID (e.g. scraper_1)")
    parser.add_argument("--videos", type=str, default="", help="Comma-separated video IDs")
    parser.add_argument("--gemini-profile", type=str, default="", help="Preferred AI Chrome profile ID")
    parser.add_argument("--provider", type=str, default="", choices=("", "claude", "gemini"), help="AI provider (claude or gemini); defaults to last used")
    parser.add_argument("--no-sync", action="store_true", help="Do not auto-push to mycliper/queue_state.json")
    parser.add_argument("--sync-mycliper", action="store_true", help="Push channel queue to mycliper/queue_state.json")
    parser.add_argument("--status", action="store_true", help="Show AI profiles and channel queues")
    args = parser.parse_args()

    log = setup_gemini_logging()
    if args.status:
        print(json.dumps({"gemini": load_gemini_config(), "queues": load_channel_queues()}, indent=2))
        return

    if args.sync_mycliper:
        if not args.profile:
            parser.error("--sync-mycliper requires --profile")
        res = push_channel_queue_to_mycliper(args.profile)
        print(json.dumps(res, indent=2))
        return

    if args.generate:
        if not args.profile:
            parser.error("--generate requires --profile")
        vids = [v.strip() for v in args.videos.split(",") if v.strip()] if args.videos else None
        res = generate_timestamps_for_channel(
            profile_id=args.profile,
            video_ids=vids,
            gemini_profile_id=args.gemini_profile or None,
            provider=args.provider or None,
            sync_to_mycliper=not args.no_sync,
            logger=log,
        )
        log.info("Finished %s run: %s", provider_display_name(res.get("provider")), res)
        if not res.get("ok") and res.get("succeeded", 0) == 0:
            sys.exit(1)
        return

    parser.print_help()


if __name__ == "__main__":
    main()
