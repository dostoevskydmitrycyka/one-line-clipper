#!/usr/bin/env python3
"""
Shared primitives for all multi-platform uploaders.
"""

from __future__ import annotations

import re
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

VIDEO_EXTENSIONS = {".mp4", ".mov", ".mkv", ".avi", ".webm", ".m4v"}


@dataclass
class UploadItem:
    video_path: Path
    title: str
    description: str = ""
    niche_id: str = ""
    niche_name: str = ""
    extra: dict[str, Any] = field(default_factory=dict)

    @property
    def caption(self) -> str:
        t = (self.title or "").strip()
        d = (self.description or "").strip()
        if t and d and d.lower() not in t.lower():
            return f"{t}\n\n{d}"
        return t or d or self.video_path.stem


@dataclass
class UploadResult:
    ok: bool
    platform: str
    method: str  # "api" | "browser" | "existing" | "relay" | "dry_run"
    message: str = ""
    post_url: str = ""
    remote_id: str = ""
    error: str = ""
    duration_seconds: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "platform": self.platform,
            "method": self.method,
            "message": self.message,
            "post_url": self.post_url,
            "remote_id": self.remote_id,
            "error": self.error,
            "duration_seconds": round(self.duration_seconds, 2),
        }


def clean_title_from_filename(video_path: Path, max_len: int = 100) -> str:
    """Turn a clip filename into a clean readable title without extra rewriting."""
    stem = video_path.stem
    stem = re.sub(r"[_]+", " ", stem)
    stem = re.sub(r"\s+", " ", stem).strip()
    if len(stem) > max_len:
        stem = stem[: max_len - 1].rstrip() + "…"
    return stem or "Clip"


def list_clips_in_folder(
    folder: Path,
    sort_order: str = "oldest_first",
    extensions: set[str] | None = None,
) -> list[Path]:
    if not folder.exists() or not folder.is_dir():
        return []
    exts = {e.lower() for e in (extensions or VIDEO_EXTENSIONS)}
    files = [
        p
        for p in folder.iterdir()
        if p.is_file() and not p.name.startswith(".") and p.suffix.lower() in exts
    ]
    if sort_order == "newest_first":
        files.sort(key=lambda p: p.stat().st_mtime, reverse=True)
    elif sort_order == "alphabetical":
        files.sort(key=lambda p: p.name.lower())
    else:
        files.sort(key=lambda p: p.stat().st_mtime)
    return files


def timed_call(fn: Callable[[], UploadResult]) -> UploadResult:
    start = time.monotonic()
    try:
        res = fn()
        res.duration_seconds = time.monotonic() - start
        return res
    except Exception as exc:
        return UploadResult(
            ok=False,
            platform="unknown",
            method="error",
            error=f"{type(exc).__name__}: {exc}",
            duration_seconds=time.monotonic() - start,
        )


def ensure_profile_dir(profile_dir: str | Path) -> Path:
    p = Path(profile_dir).expanduser()
    p.mkdir(parents=True, exist_ok=True)
    return p
