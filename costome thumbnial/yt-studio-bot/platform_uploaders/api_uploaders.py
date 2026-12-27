#!/usr/bin/env python3
"""
Free Official API Uploaders.

Covers:
- Telegram Channel (Bot API sendVideo — completely free)
- Bluesky (ATProto — completely free, video blob upload)
- Dailymotion (Data API — free OAuth upload)
- Threads (Official Threads Graph API — free; requires public_video_base_url)
- LinkedIn (Official Videos API — free)
- Pinterest (Official API v5 — free)
"""

from __future__ import annotations

import mimetypes
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import quote

import requests

from .base import UploadItem, UploadResult
from . import storage_pool

DEFAULT_TIMEOUT = 180


def _guess_mime(video_path: Path) -> str:
    return mimetypes.guess_type(str(video_path))[0] or "video/mp4"


def upload_telegram(item: UploadItem, cfg: dict[str, Any]) -> UploadResult:
    """Upload a video directly to a Telegram Channel using the free Bot API."""
    bot_token = str(cfg.get("bot_token", "")).strip()
    chat_id = str(cfg.get("chat_id", "")).strip()
    if not bot_token or not chat_id:
        return UploadResult(
            ok=False,
            platform="telegram",
            method="api",
            error="Missing telegram bot_token or chat_id",
        )

    size_mb = item.video_path.stat().st_size / (1024 * 1024)
    if size_mb > 50.0:
        return UploadResult(
            ok=False,
            platform="telegram",
            method="api",
            error=f"File is {size_mb:.1f} MB (standard Telegram Bot API limit is 50 MB).",
        )

    url = f"https://api.telegram.org/bot{bot_token}/sendVideo"
    caption = item.caption[:1024]
    with item.video_path.open("rb") as fh:
        resp = requests.post(
            url,
            data={
                "chat_id": chat_id,
                "caption": caption,
                "supports_streaming": "true",
            },
            files={"video": (item.video_path.name, fh, _guess_mime(item.video_path))},
            timeout=DEFAULT_TIMEOUT,
        )
    data = resp.json() if resp.headers.get("content-type", "").startswith("application/json") else {}
    if not resp.ok or not data.get("ok"):
        return UploadResult(
            ok=False,
            platform="telegram",
            method="api",
            error=data.get("description") or f"HTTP {resp.status_code}: {resp.text[:250]}",
        )
    msg = data.get("result", {})
    msg_id = str(msg.get("message_id", ""))
    post_url = ""
    if chat_id.startswith("@") and msg_id:
        post_url = f"https://t.me/{chat_id.lstrip('@')}/{msg_id}"
    return UploadResult(
        ok=True,
        platform="telegram",
        method="api",
        message="Uploaded to Telegram Channel",
        remote_id=msg_id,
        post_url=post_url,
    )


def upload_bluesky(item: UploadItem, cfg: dict[str, Any]) -> UploadResult:
    """Upload a video clip to Bluesky via free ATProto API."""
    handle = str(cfg.get("handle", "")).strip()
    app_password = str(cfg.get("app_password", "")).strip()
    pds = str(cfg.get("pds_url", "https://bsky.social")).rstrip("/")
    if not handle or not app_password:
        return UploadResult(
            ok=False,
            platform="bluesky",
            method="api",
            error="Missing bluesky handle or app_password",
        )

    # 1. Create session
    s_resp = requests.post(
        f"{pds}/xrpc/com.atproto.server.createSession",
        json={"identifier": handle, "password": app_password},
        timeout=30,
    )
    if not s_resp.ok:
        return UploadResult(
            ok=False,
            platform="bluesky",
            method="api",
            error=f"Bluesky login failed ({s_resp.status_code}): {s_resp.text[:250]}",
        )
    session = s_resp.json()
    did = session["did"]
    access_jwt = session["accessJwt"]
    headers = {"Authorization": f"Bearer {access_jwt}"}

    # 2. Upload video blob
    mime = _guess_mime(item.video_path)
    with item.video_path.open("rb") as fh:
        b_resp = requests.post(
            f"{pds}/xrpc/com.atproto.repo.uploadBlob",
            headers={**headers, "Content-Type": mime},
            data=fh.read(),
            timeout=DEFAULT_TIMEOUT,
        )
    if not b_resp.ok:
        return UploadResult(
            ok=False,
            platform="bluesky",
            method="api",
            error=f"Bluesky blob upload failed ({b_resp.status_code}): {b_resp.text[:250]}",
        )
    blob = b_resp.json().get("blob")
    if not blob:
        return UploadResult(
            ok=False,
            platform="bluesky",
            method="api",
            error="Bluesky did not return video blob metadata.",
        )

    # 3. Create post record with video embed
    record = {
        "$type": "app.bsky.feed.post",
        "text": item.caption[:300],
        "createdAt": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "embed": {
            "$type": "app.bsky.embed.video",
            "video": blob,
            "alt": item.title[:300],
        },
    }
    p_resp = requests.post(
        f"{pds}/xrpc/com.atproto.repo.createRecord",
        headers=headers,
        json={"repo": did, "collection": "app.bsky.feed.post", "record": record},
        timeout=30,
    )
    if not p_resp.ok:
        return UploadResult(
            ok=False,
            platform="bluesky",
            method="api",
            error=f"Bluesky post failed ({p_resp.status_code}): {p_resp.text[:250]}",
        )
    pdata = p_resp.json()
    uri = str(pdata.get("uri", ""))
    rkey = uri.rsplit("/", 1)[-1] if "/" in uri else ""
    post_url = f"https://bsky.app/profile/{handle}/post/{rkey}" if rkey else ""
    return UploadResult(
        ok=True,
        platform="bluesky",
        method="api",
        message="Uploaded to Bluesky",
        remote_id=uri,
        post_url=post_url,
    )


def upload_dailymotion(item: UploadItem, cfg: dict[str, Any]) -> UploadResult:
    """Upload a video to Dailymotion via free Data API."""
    access_token = str(cfg.get("access_token", "")).strip()
    if not access_token:
        return UploadResult(
            ok=False,
            platform="dailymotion",
            method="api",
            error="Missing dailymotion access_token",
        )
    headers = {"Authorization": f"Bearer {access_token}"}

    # 1. Request upload URL
    u_resp = requests.get("https://api.dailymotion.com/file/upload", headers=headers, timeout=30)
    if not u_resp.ok:
        return UploadResult(
            ok=False,
            platform="dailymotion",
            method="api",
            error=f"Dailymotion upload URL error ({u_resp.status_code}): {u_resp.text[:250]}",
        )
    upload_url = u_resp.json().get("upload_url")
    if not upload_url:
        return UploadResult(
            ok=False,
            platform="dailymotion",
            method="api",
            error="Dailymotion did not return upload_url.",
        )

    # 2. Upload file bytes
    with item.video_path.open("rb") as fh:
        f_resp = requests.post(
            upload_url,
            files={"file": (item.video_path.name, fh, _guess_mime(item.video_path))},
            timeout=DEFAULT_TIMEOUT,
        )
    if not f_resp.ok:
        return UploadResult(
            ok=False,
            platform="dailymotion",
            method="api",
            error=f"Dailymotion file upload failed ({f_resp.status_code}): {f_resp.text[:250]}",
        )
    file_url = f_resp.json().get("url")
    if not file_url:
        return UploadResult(
            ok=False,
            platform="dailymotion",
            method="api",
            error="Dailymotion did not return uploaded file url.",
        )

    # 3. Publish video object
    payload = {
        "url": file_url,
        "title": item.title[:255],
        "description": item.description[:3000],
        "published": "true",
        "private": "true" if cfg.get("private") else "false",
    }
    channel_slug = str(cfg.get("channel_slug", "")).strip()
    if channel_slug:
        payload["channel"] = channel_slug

    v_resp = requests.post("https://api.dailymotion.com/me/videos", headers=headers, data=payload, timeout=30)
    if not v_resp.ok:
        return UploadResult(
            ok=False,
            platform="dailymotion",
            method="api",
            error=f"Dailymotion publish failed ({v_resp.status_code}): {v_resp.text[:250]}",
        )
    vid = str(v_resp.json().get("id", ""))
    return UploadResult(
        ok=True,
        platform="dailymotion",
        method="api",
        message="Uploaded to Dailymotion",
        remote_id=vid,
        post_url=f"https://www.dailymotion.com/video/{vid}" if vid else "",
    )


def _publish_threads_video_url(
    *,
    user_id: str,
    access_token: str,
    video_url: str,
    caption: str,
    via_label: str = "Graph API",
) -> UploadResult:
    c_resp = requests.post(
        f"https://graph.threads.net/v1.0/{user_id}/threads",
        data={
            "media_type": "VIDEO",
            "video_url": video_url,
            "text": caption[:500],
            "access_token": access_token,
        },
        timeout=60,
    )
    if not c_resp.ok:
        return UploadResult(
            ok=False,
            platform="threads",
            method="api",
            error=f"Threads container error ({c_resp.status_code}): {c_resp.text[:250]}",
        )
    creation_id = str(c_resp.json().get("id", ""))
    if not creation_id:
        return UploadResult(ok=False, platform="threads", method="api", error="Missing creation_id from Threads.")

    # Poll until Meta finishes fetching & processing the video
    finished = False
    last_status = ""
    for _ in range(36):
        st = requests.get(
            f"https://graph.threads.net/v1.0/{creation_id}",
            params={"fields": "status,error_message", "access_token": access_token},
            timeout=20,
        )
        if st.ok:
            sdata = st.json()
            status = str(sdata.get("status", "")).upper()
            last_status = status
            if status == "FINISHED":
                finished = True
                break
            if status in ("ERROR", "EXPIRED"):
                return UploadResult(
                    ok=False,
                    platform="threads",
                    method="api",
                    error=f"Threads processing failed: {sdata.get('error_message', status)}",
                )
        time.sleep(5)

    if not finished:
        return UploadResult(
            ok=False,
            platform="threads",
            method="api",
            error=f"Threads video processing timed out (last status: {last_status or 'unknown'}).",
        )

    pub = requests.post(
        f"https://graph.threads.net/v1.0/{user_id}/threads_publish",
        data={"creation_id": creation_id, "access_token": access_token},
        timeout=30,
    )
    if not pub.ok:
        return UploadResult(
            ok=False,
            platform="threads",
            method="api",
            error=f"Threads publish error ({pub.status_code}): {pub.text[:250]}",
        )
    post_id = str(pub.json().get("id", ""))
    return UploadResult(
        ok=True,
        platform="threads",
        method="api",
        message=f"Uploaded to Threads via {via_label}",
        remote_id=post_id,
    )


def upload_threads_api(item: UploadItem, cfg: dict[str, Any]) -> UploadResult:
    """
    Upload a video to Threads via official Graph API.
    Uses `public_video_base_url` if set; otherwise auto-stages via `storage_pool`
    (Backblaze B2 / S3-compatible) with a temporary signed URL and auto-deletes after publish.
    """
    user_id = str(cfg.get("user_id", "")).strip()
    access_token = str(cfg.get("access_token", "")).strip()
    base_url = str(cfg.get("public_video_base_url", "")).rstrip("/")
    if not (user_id and access_token):
        return UploadResult(
            ok=False,
            platform="threads",
            method="api",
            error="Threads API requires user_id and access_token.",
        )

    if base_url:
        video_url = f"{base_url}/{quote(item.video_path.name)}"
        return _publish_threads_video_url(
            user_id=user_id,
            access_token=access_token,
            video_url=video_url,
            caption=item.caption,
            via_label="Graph API",
        )

    if not storage_pool.is_configured():
        return UploadResult(
            ok=False,
            platform="threads",
            method="api",
            error="Threads API needs public_video_base_url or a configured .storage_config.json bucket.",
        )

    try:
        with storage_pool.staged_public_url(
            item.video_path,
            tag=f"threads_{item.niche_id or 'clip'}",
        ) as (signed_url, stored):
            return _publish_threads_video_url(
                user_id=user_id,
                access_token=access_token,
                video_url=signed_url,
                caption=item.caption,
                via_label=f"Graph API ({stored.provider_id} temp stage)",
            )
    except Exception as exc:
        return UploadResult(
            ok=False,
            platform="threads",
            method="api",
            error=f"Threads storage staging failed: {exc}",
        )


def upload_linkedin_api(item: UploadItem, cfg: dict[str, Any]) -> UploadResult:
    """Upload a video clip to LinkedIn using the free Videos + Posts API."""
    access_token = str(cfg.get("access_token", "")).strip()
    author_urn = str(cfg.get("author_urn", "")).strip()
    if not access_token or not author_urn:
        return UploadResult(
            ok=False,
            platform="linkedin",
            method="api",
            error="Missing linkedin access_token or author_urn",
        )
    headers = {
        "Authorization": f"Bearer {access_token}",
        "X-Restli-Protocol-Version": "2.0.0",
        "LinkedIn-Version": "202401",
    }
    file_size = item.video_path.stat().st_size

    # 1. Initialize upload
    init_resp = requests.post(
        "https://api.linkedin.com/rest/videos?action=initializeUpload",
        headers={**headers, "Content-Type": "application/json"},
        json={
            "initializeUploadRequest": {
                "owner": author_urn,
                "fileSizeBytes": file_size,
                "uploadCaptions": False,
                "uploadThumbnail": False,
            }
        },
        timeout=30,
    )
    if not init_resp.ok:
        return UploadResult(
            ok=False,
            platform="linkedin",
            method="api",
            error=f"LinkedIn init failed ({init_resp.status_code}): {init_resp.text[:250]}",
        )
    val = init_resp.json().get("value", {})
    video_urn = str(val.get("video", ""))
    instructions = val.get("uploadInstructions", [])
    upload_token = val.get("uploadToken", "")
    if not video_urn or not instructions:
        return UploadResult(ok=False, platform="linkedin", method="api", error="LinkedIn returned empty upload instructions.")

    # 2. Upload chunks
    etags: list[str] = []
    with item.video_path.open("rb") as fh:
        for part in instructions:
            first_byte = int(part["firstByte"])
            last_byte = int(part["lastByte"])
            fh.seek(first_byte)
            chunk = fh.read(last_byte - first_byte + 1)
            put_resp = requests.put(
                part["uploadUrl"],
                data=chunk,
                headers={"Content-Type": "application/octet-stream"},
                timeout=DEFAULT_TIMEOUT,
            )
            if not put_resp.ok:
                return UploadResult(
                    ok=False,
                    platform="linkedin",
                    method="api",
                    error=f"LinkedIn chunk upload failed ({put_resp.status_code})",
                )
            etag = put_resp.headers.get("ETag", "").strip('"')
            if etag:
                etags.append(etag)

    # 3. Finalize upload
    fin_resp = requests.post(
        "https://api.linkedin.com/rest/videos?action=finalizeUpload",
        headers={**headers, "Content-Type": "application/json"},
        json={
            "finalizeUploadRequest": {
                "video": video_urn,
                "uploadToken": upload_token,
                "uploadedPartIds": etags,
            }
        },
        timeout=30,
    )
    if not fin_resp.ok:
        return UploadResult(
            ok=False,
            platform="linkedin",
            method="api",
            error=f"LinkedIn finalize failed ({fin_resp.status_code}): {fin_resp.text[:250]}",
        )

    # 4. Create post
    post_resp = requests.post(
        "https://api.linkedin.com/rest/posts",
        headers={**headers, "Content-Type": "application/json"},
        json={
            "author": author_urn,
            "commentary": item.caption[:3000],
            "visibility": "PUBLIC",
            "distribution": {"feedDistribution": "MAIN_FEED"},
            "content": {"media": {"title": item.title[:200], "id": video_urn}},
            "lifecycleState": "PUBLISHED",
        },
        timeout=30,
    )
    if not post_resp.ok:
        return UploadResult(
            ok=False,
            platform="linkedin",
            method="api",
            error=f"LinkedIn post failed ({post_resp.status_code}): {post_resp.text[:250]}",
        )
    post_id = post_resp.headers.get("x-restli-id", "")
    return UploadResult(
        ok=True,
        platform="linkedin",
        method="api",
        message="Uploaded to LinkedIn",
        remote_id=post_id or video_urn,
    )


def upload_pinterest_api(item: UploadItem, cfg: dict[str, Any]) -> UploadResult:
    """Upload a video Pin via free Pinterest API v5."""
    access_token = str(cfg.get("access_token", "")).strip()
    board_id = str(cfg.get("board_id", "")).strip()
    if not access_token or not board_id:
        return UploadResult(
            ok=False,
            platform="pinterest",
            method="api",
            error="Missing pinterest access_token or board_id",
        )
    headers = {"Authorization": f"Bearer {access_token}"}

    # 1. Register video media
    reg_resp = requests.post(
        "https://api.pinterest.com/v5/media",
        headers={**headers, "Content-Type": "application/json"},
        json={"media_type": "video"},
        timeout=30,
    )
    if not reg_resp.ok:
        return UploadResult(
            ok=False,
            platform="pinterest",
            method="api",
            error=f"Pinterest media register failed ({reg_resp.status_code}): {reg_resp.text[:250]}",
        )
    reg = reg_resp.json()
    media_id = str(reg.get("media_id", ""))
    upload_url = str(reg.get("upload_url", ""))
    upload_params = reg.get("upload_parameters") or {}

    # 2. Upload file to S3 presigned URL
    with item.video_path.open("rb") as fh:
        s3_resp = requests.post(
            upload_url,
            data=upload_params,
            files={"file": (item.video_path.name, fh, _guess_mime(item.video_path))},
            timeout=DEFAULT_TIMEOUT,
        )
    if s3_resp.status_code not in (200, 201, 204):
        return UploadResult(
            ok=False,
            platform="pinterest",
            method="api",
            error=f"Pinterest S3 upload failed ({s3_resp.status_code}): {s3_resp.text[:250]}",
        )

    # 3. Poll media processing
    for _ in range(20):
        st = requests.get(f"https://api.pinterest.com/v5/media/{media_id}", headers=headers, timeout=20)
        if st.ok:
            status = str(st.json().get("status", "")).lower()
            if status == "succeeded":
                break
            if status == "failed":
                return UploadResult(ok=False, platform="pinterest", method="api", error="Pinterest video processing failed.")
        time.sleep(5)

    # 4. Create video pin
    pin_resp = requests.post(
        "https://api.pinterest.com/v5/pins",
        headers={**headers, "Content-Type": "application/json"},
        json={
            "board_id": board_id,
            "title": item.title[:100],
            "description": item.description[:500],
            "media_source": {"source_type": "video_id", "media_id": media_id},
        },
        timeout=30,
    )
    if not pin_resp.ok:
        return UploadResult(
            ok=False,
            platform="pinterest",
            method="api",
            error=f"Pinterest pin create failed ({pin_resp.status_code}): {pin_resp.text[:250]}",
        )
    pin_id = str(pin_resp.json().get("id", ""))
    return UploadResult(
        ok=True,
        platform="pinterest",
        method="api",
        message="Uploaded to Pinterest",
        remote_id=pin_id,
        post_url=f"https://www.pinterest.com/pin/{pin_id}/" if pin_id else "",
    )


API_UPLOADER_MAP = {
    "telegram": upload_telegram,
    "bluesky": upload_bluesky,
    "dailymotion": upload_dailymotion,
    "threads": upload_threads_api,
    "linkedin": upload_linkedin_api,
    "pinterest": upload_pinterest_api,
}
