#!/usr/bin/env python3
"""
Platform uploader registry and metadata for the 50-Niche Multi-Platform Hub.

Every platform declares:
- id: canonical short key
- label: display name
- mode: "api" (free official API), "browser" (isolated Playwright profile),
        "existing" (reuses studio_uploader.py / meta_uploader.py),
        or "relay" (US-region Vercel serverless relay for TikTok)
- fallback_mode: optional "browser" if user has no API token yet
- api_free: whether official API posting is free
- note: concise setup/risk note shown in AutoHub UI
"""

from __future__ import annotations

from typing import Any

PLATFORMS: list[dict[str, Any]] = [
    {
        "id": "youtube",
        "label": "YouTube Shorts",
        "mode": "existing",
        "fallback_mode": "",
        "api_free": False,
        "note": "Reuses existing studio_uploader.py + channels.json profile",
        "config_fields": ["channel_id"],
    },
    {
        "id": "meta",
        "label": "Instagram + Facebook Reels",
        "mode": "existing",
        "fallback_mode": "",
        "api_free": False,
        "note": "Reuses existing meta_uploader.py with post_to='both' (auto-crossposts FB Reels)",
        "config_fields": ["meta_account_id", "post_to"],
    },
    {
        "id": "telegram",
        "label": "Telegram Channel",
        "mode": "api",
        "fallback_mode": "",
        "api_free": True,
        "note": "Free Bot API (sendVideo). Add bot as admin in your channel.",
        "config_fields": ["bot_token", "chat_id"],
    },
    {
        "id": "bluesky",
        "label": "Bluesky",
        "mode": "api",
        "fallback_mode": "",
        "api_free": True,
        "note": "Free open ATProto API. Use handle + App Password.",
        "config_fields": ["handle", "app_password"],
    },
    {
        "id": "threads",
        "label": "Threads",
        "mode": "api",
        "fallback_mode": "browser",
        "api_free": True,
        "note": "Free official Threads API (needs public video URL or token) + Playwright fallback.",
        "config_fields": ["user_id", "access_token", "public_video_base_url", "profile_dir"],
    },
    {
        "id": "dailymotion",
        "label": "Dailymotion",
        "mode": "api",
        "fallback_mode": "",
        "api_free": True,
        "note": "Free Dailymotion Data API (OAuth access_token).",
        "config_fields": ["access_token", "channel_slug", "private"],
    },
    {
        "id": "linkedin",
        "label": "LinkedIn",
        "mode": "api",
        "fallback_mode": "browser",
        "api_free": True,
        "note": "Free Videos API (author_urn + access_token) + Playwright fallback.",
        "config_fields": ["access_token", "author_urn", "profile_dir"],
    },
    {
        "id": "pinterest",
        "label": "Pinterest",
        "mode": "api",
        "fallback_mode": "browser",
        "api_free": True,
        "note": "Free API v5 (board_id + access_token) + Playwright fallback.",
        "config_fields": ["access_token", "board_id", "profile_dir"],
    },
    {
        "id": "tiktok",
        "label": "TikTok (US Vercel Relay)",
        "mode": "relay",
        "fallback_mode": "",
        "api_free": True,
        "note": "Sends upload job to your US-hosted Vercel relay (vercel_tiktok_relay/).",
        "config_fields": ["relay_url", "relay_secret", "tiktok_access_token", "privacy_level"],
    },
    {
        "id": "x",
        "label": "X (Twitter)",
        "mode": "browser",
        "fallback_mode": "",
        "api_free": False,
        "note": "Isolated Playwright profile (free X API restricts video uploads).",
        "config_fields": ["profile_dir"],
    },
    {
        "id": "moj",
        "label": "Moj",
        "mode": "browser",
        "fallback_mode": "",
        "api_free": False,
        "note": "Isolated Playwright profile (Moj Creator Web).",
        "config_fields": ["profile_dir"],
    },
    {
        "id": "sharechat",
        "label": "ShareChat",
        "mode": "browser",
        "fallback_mode": "",
        "api_free": False,
        "note": "Isolated Playwright profile (ShareChat Creator Web).",
        "config_fields": ["profile_dir"],
    },
    {
        "id": "josh",
        "label": "Josh",
        "mode": "browser",
        "fallback_mode": "",
        "api_free": False,
        "note": "Isolated Playwright profile (Josh Creator Web).",
        "config_fields": ["profile_dir"],
    },
    {
        "id": "rumble",
        "label": "Rumble",
        "mode": "browser",
        "fallback_mode": "",
        "api_free": False,
        "note": "Isolated Playwright profile (Rumble web uploader).",
        "config_fields": ["profile_dir"],
    },
    {
        "id": "whatsapp",
        "label": "WhatsApp Channel",
        "mode": "browser",
        "fallback_mode": "",
        "api_free": False,
        "note": "WhatsApp Web Playwright (no official public Channels API; higher session/ban risk).",
        "config_fields": ["profile_dir", "channel_name"],
    },
]

PLATFORM_MAP: dict[str, dict[str, Any]] = {p["id"]: p for p in PLATFORMS}
ALL_PLATFORM_IDS: list[str] = [p["id"] for p in PLATFORMS]


def get_platform_meta(platform_id: str) -> dict[str, Any] | None:
    return PLATFORM_MAP.get(platform_id)


def list_platforms() -> list[dict[str, Any]]:
    return [dict(p) for p in PLATFORMS]
