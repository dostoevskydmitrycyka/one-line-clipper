#!/usr/bin/env python3
"""
TikTok US Vercel Relay client adapter.

Because TikTok is restricted in India, this adapter sends upload requests
to your US-hosted Vercel serverless function (vercel_tiktok_relay/), which
executes the TikTok Content Posting API call from a US region (iad1).
"""

from __future__ import annotations

import base64
from typing import Any

import requests

from .base import UploadItem, UploadResult


def upload_tiktok_via_relay(item: UploadItem, cfg: dict[str, Any]) -> UploadResult:
    relay_url = str(cfg.get("relay_url", "")).rstrip("/")
    relay_secret = str(cfg.get("relay_secret", "")).strip()
    tiktok_token = str(cfg.get("tiktok_access_token", "")).strip()
    privacy_level = str(cfg.get("privacy_level", "PUBLIC_TO_EVERYONE")).strip() or "PUBLIC_TO_EVERYONE"

    if not relay_url:
        return UploadResult(
            ok=False,
            platform="tiktok",
            method="relay",
            error="Missing tiktok relay_url (deploy vercel_tiktok_relay/ to your US Vercel account).",
        )
    if not tiktok_token:
        return UploadResult(
            ok=False,
            platform="tiktok",
            method="relay",
            error="Missing tiktok_access_token.",
        )

    size_mb = item.video_path.stat().st_size / (1024 * 1024)
    # Vercel Hobby/Pro serverless request body limit is ~4.5 MB for JSON payloads;
    # for larger clips, pass a public_video_url so the relay pulls it via PULL_FROM_URL.
    public_base = str(cfg.get("public_video_base_url", "")).rstrip("/")
    headers = {"Content-Type": "application/json"}
    if relay_secret:
        headers["x-relay-secret"] = relay_secret

    payload: dict[str, Any] = {
        "access_token": tiktok_token,
        "title": item.caption[:2200],
        "privacy_level": privacy_level,
        "filename": item.video_path.name,
        "niche_id": item.niche_id,
    }
    if public_base:
        payload["source"] = "PULL_FROM_URL"
        payload["video_url"] = f"{public_base}/{item.video_path.name}"
    elif size_mb <= 3.0:
        payload["source"] = "FILE_UPLOAD"
        payload["video_base64"] = base64.b64encode(item.video_path.read_bytes()).decode("ascii")
    else:
        return UploadResult(
            ok=False,
            platform="tiktok",
            method="relay",
            error=(
                f"Clip is {size_mb:.1f} MB (>3 MB Vercel body limit). "
                "Set public_video_base_url so Vercel relay can use TikTok PULL_FROM_URL."
            ),
        )

    endpoint = relay_url if relay_url.endswith("/api/upload") else f"{relay_url}/api/upload"
    resp = requests.post(endpoint, headers=headers, json=payload, timeout=120)
    data = resp.json() if resp.headers.get("content-type", "").startswith("application/json") else {}
    if not resp.ok or not data.get("ok"):
        return UploadResult(
            ok=False,
            platform="tiktok",
            method="relay",
            error=data.get("error") or f"Relay HTTP {resp.status_code}: {resp.text[:250]}",
        )
    return UploadResult(
        ok=True,
        platform="tiktok",
        method="relay",
        message="Submitted to TikTok via US Vercel relay",
        remote_id=str(data.get("publish_id", "")),
    )
