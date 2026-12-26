#!/usr/bin/env python3
"""
Isolated Persistent Browser Uploaders (Playwright).

Matches the same isolated Chrome profile approach used by studio_uploader.py
and meta_uploader.py so each of the 50 niches keeps its own cookies/session.

Covers:
- X (Twitter)
- Moj
- ShareChat
- Josh
- Rumble
- WhatsApp Channels (WhatsApp Web — higher session/ban risk)
- Fallbacks for Threads, LinkedIn, and Pinterest when API tokens aren't set.
"""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

from .base import UploadItem, UploadResult, ensure_profile_dir

PLATFORM_URLS: dict[str, str] = {
    "x": "https://x.com/compose/post",
    "threads": "https://www.threads.net/",
    "linkedin": "https://www.linkedin.com/feed/",
    "pinterest": "https://www.pinterest.com/pin-creation-tool/",
    "moj": "https://mojapp.in/",
    "sharechat": "https://sharechat.com/",
    "josh": "https://www.myjosh.in/",
    "rumble": "https://rumble.com/upload.php",
    "whatsapp": "https://web.whatsapp.com/",
}


def _launch_context(playwright: Any, profile_dir: Path, browser_channel: str, headless: bool) -> Any:
    ensure_profile_dir(profile_dir)
    kwargs: dict[str, Any] = {
        "user_data_dir": str(profile_dir),
        "headless": headless,
        "viewport": {"width": 1280, "height": 860},
        "args": [
            "--disable-blink-features=AutomationControlled",
            "--no-first-run",
            "--no-default-browser-check",
        ],
    }
    if browser_channel:
        kwargs["channel"] = browser_channel
    try:
        return playwright.chromium.launch_persistent_context(**kwargs)
    except Exception:
        kwargs.pop("channel", None)
        return playwright.chromium.launch_persistent_context(**kwargs)


def open_login_browser(
    platform_id: str,
    profile_dir: str | Path,
    browser_channel: str = "chrome",
    wait_seconds: int = 300,
) -> dict[str, Any]:
    """Open a visible isolated browser window so the user can log in once."""
    url = PLATFORM_URLS.get(platform_id)
    if not url:
        return {"ok": False, "error": f"No browser login URL configured for '{platform_id}'"}

    from playwright.sync_api import sync_playwright

    prof = ensure_profile_dir(profile_dir)
    with sync_playwright() as p:
        ctx = _launch_context(p, prof, browser_channel, headless=False)
        page = ctx.pages[0] if ctx.pages else ctx.new_page()
        page.goto(url, wait_until="domcontentloaded", timeout=60000)
        start = time.monotonic()
        try:
            while time.monotonic() - start < wait_seconds:
                if not ctx.pages:
                    break
                time.sleep(1.0)
        finally:
            try:
                ctx.close()
            except Exception:
                pass
    return {"ok": True, "platform": platform_id, "profile_dir": str(prof)}


def _fill_first(page: Any, selectors: list[str], text: str) -> bool:
    for sel in selectors:
        try:
            loc = page.locator(sel).first
            if loc.count() > 0 and loc.is_visible(timeout=2000):
                loc.click(timeout=3000)
                try:
                    loc.fill(text, timeout=4000)
                except Exception:
                    page.keyboard.insert_text(text)
                return True
        except Exception:
            continue
    return False


def _click_first(page: Any, selectors: list[str], timeout_ms: int = 4000) -> bool:
    for sel in selectors:
        try:
            loc = page.locator(sel).first
            if loc.count() > 0 and loc.is_visible(timeout=timeout_ms):
                loc.click(timeout=timeout_ms)
                return True
        except Exception:
            continue
    return False


def _attach_video_first(page: Any, video_path: Path, selectors: list[str] | None = None) -> bool:
    candidates = selectors or ["input[type='file'][accept*='video']", "input[type='file']"]
    for sel in candidates:
        try:
            loc = page.locator(sel).first
            if loc.count() > 0:
                loc.set_input_files(str(video_path), timeout=20000)
                return True
        except Exception:
            continue
    return False


def _upload_generic_browser(
    platform_id: str,
    item: UploadItem,
    cfg: dict[str, Any],
    *,
    headless: bool = True,
    browser_channel: str = "chrome",
    pre_click_selectors: list[str] | None = None,
    file_selectors: list[str] | None = None,
    caption_selectors: list[str] | None = None,
    title_selectors: list[str] | None = None,
    submit_selectors: list[str] | None = None,
    wait_after_attach_sec: float = 8.0,
    wait_after_submit_sec: float = 8.0,
) -> UploadResult:
    profile_dir = str(cfg.get("profile_dir", "")).strip()
    if not profile_dir:
        return UploadResult(
            ok=False,
            platform=platform_id,
            method="browser",
            error=f"Missing profile_dir for {platform_id}",
        )
    url = str(cfg.get("upload_url") or PLATFORM_URLS[platform_id])

    from playwright.sync_api import sync_playwright

    with sync_playwright() as p:
        ctx = _launch_context(p, Path(profile_dir), browser_channel, headless=headless)
        try:
            page = ctx.pages[0] if ctx.pages else ctx.new_page()
            page.goto(url, wait_until="domcontentloaded", timeout=60000)
            time.sleep(3.0)

            # Simple login-gate check
            cur_url = page.url.lower()
            if any(tok in cur_url for tok in ("/login", "/signin", "i/flow/login", "/accounts/login")):
                return UploadResult(
                    ok=False,
                    platform=platform_id,
                    method="browser",
                    error=f"Not logged in on {platform_id}. Use 'Login Browser' for this niche first.",
                )

            if pre_click_selectors:
                _click_first(page, pre_click_selectors, timeout_ms=4000)
                time.sleep(1.5)

            if platform_id == "whatsapp":
                ch_name = str(cfg.get("channel_name", "")).strip()
                if ch_name:
                    _click_first(page, ["div[aria-label='Channels']", "span:has-text('Channels')"], timeout_ms=5000)
                    time.sleep(1.5)
                    _click_first(page, [f"span[title='{ch_name}']", f"text={ch_name}"], timeout_ms=5000)
                    time.sleep(1.5)
                _click_first(page, ["div[title='Attach']", "button[aria-label='Attach']"], timeout_ms=4000)
                time.sleep(1.0)

            if not _attach_video_first(page, item.video_path, file_selectors):
                return UploadResult(
                    ok=False,
                    platform=platform_id,
                    method="browser",
                    error=f"Could not find video file input on {platform_id} ({page.url}). Login or selector update may be needed.",
                )

            time.sleep(wait_after_attach_sec)

            if title_selectors:
                _fill_first(page, title_selectors, item.title[:100])
            if caption_selectors:
                _fill_first(page, caption_selectors, item.caption[:500])

            time.sleep(1.5)
            clicked = _click_first(page, submit_selectors or [], timeout_ms=8000)
            if not clicked:
                return UploadResult(
                    ok=False,
                    platform=platform_id,
                    method="browser",
                    error=f"Attached video on {platform_id}, but could not find Post/Publish button.",
                )
            time.sleep(wait_after_submit_sec)
            return UploadResult(
                ok=True,
                platform=platform_id,
                method="browser",
                message=f"Submitted via isolated browser profile on {platform_id}",
                post_url=page.url,
            )
        finally:
            try:
                ctx.close()
            except Exception:
                pass


def upload_x_browser(item: UploadItem, cfg: dict[str, Any], headless: bool = True, browser_channel: str = "chrome") -> UploadResult:
    return _upload_generic_browser(
        "x",
        item,
        cfg,
        headless=headless,
        browser_channel=browser_channel,
        file_selectors=["input[data-testid='fileInput']", "input[type='file']"],
        caption_selectors=["div[data-testid='tweetTextarea_0']", "div[role='textbox']"],
        submit_selectors=["button[data-testid='tweetButton']", "button[data-testid='tweetButtonInline']"],
        wait_after_attach_sec=10.0,
    )


def upload_threads_browser(item: UploadItem, cfg: dict[str, Any], headless: bool = True, browser_channel: str = "chrome") -> UploadResult:
    return _upload_generic_browser(
        "threads",
        item,
        cfg,
        headless=headless,
        browser_channel=browser_channel,
        pre_click_selectors=["div[role='button']:has-text('Create')", "svg[aria-label='Create']", "button:has-text('Post')"],
        caption_selectors=["div[role='textbox']", "textarea"],
        submit_selectors=["div[role='button']:has-text('Post')", "button:has-text('Post')"],
        wait_after_attach_sec=8.0,
    )


def upload_linkedin_browser(item: UploadItem, cfg: dict[str, Any], headless: bool = True, browser_channel: str = "chrome") -> UploadResult:
    return _upload_generic_browser(
        "linkedin",
        item,
        cfg,
        headless=headless,
        browser_channel=browser_channel,
        pre_click_selectors=["button:has-text('Start a post')", "button:has-text('Video')"],
        caption_selectors=["div[role='textbox']", "div.ql-editor"],
        submit_selectors=["button.share-actions__primary-action", "button:has-text('Post')"],
        wait_after_attach_sec=8.0,
    )


def upload_pinterest_browser(item: UploadItem, cfg: dict[str, Any], headless: bool = True, browser_channel: str = "chrome") -> UploadResult:
    return _upload_generic_browser(
        "pinterest",
        item,
        cfg,
        headless=headless,
        browser_channel=browser_channel,
        title_selectors=["input[id*='storyboard-selector-title']", "input[placeholder*='title' i]"],
        caption_selectors=["div[role='textbox']", "textarea[placeholder*='description' i]"],
        submit_selectors=["button:has-text('Publish')", "div[data-test-id='board-dropdown-save-button'] button"],
        wait_after_attach_sec=10.0,
    )


def upload_moj_browser(item: UploadItem, cfg: dict[str, Any], headless: bool = True, browser_channel: str = "chrome") -> UploadResult:
    return _upload_generic_browser(
        "moj",
        item,
        cfg,
        headless=headless,
        browser_channel=browser_channel,
        pre_click_selectors=["button:has-text('Upload')", "a:has-text('Upload')"],
        caption_selectors=["textarea", "div[contenteditable='true']"],
        submit_selectors=["button:has-text('Post')", "button:has-text('Publish')", "button:has-text('Upload')"],
        wait_after_attach_sec=8.0,
    )


def upload_sharechat_browser(item: UploadItem, cfg: dict[str, Any], headless: bool = True, browser_channel: str = "chrome") -> UploadResult:
    return _upload_generic_browser(
        "sharechat",
        item,
        cfg,
        headless=headless,
        browser_channel=browser_channel,
        pre_click_selectors=["button:has-text('Upload')", "a:has-text('Upload')", "div:has-text('Create')"],
        caption_selectors=["textarea", "div[contenteditable='true']"],
        submit_selectors=["button:has-text('Post')", "button:has-text('Publish')"],
        wait_after_attach_sec=8.0,
    )


def upload_josh_browser(item: UploadItem, cfg: dict[str, Any], headless: bool = True, browser_channel: str = "chrome") -> UploadResult:
    return _upload_generic_browser(
        "josh",
        item,
        cfg,
        headless=headless,
        browser_channel=browser_channel,
        pre_click_selectors=["button:has-text('Upload')", "a:has-text('Upload')"],
        caption_selectors=["textarea", "div[contenteditable='true']"],
        submit_selectors=["button:has-text('Post')", "button:has-text('Publish')"],
        wait_after_attach_sec=8.0,
    )


def upload_rumble_browser(item: UploadItem, cfg: dict[str, Any], headless: bool = True, browser_channel: str = "chrome") -> UploadResult:
    return _upload_generic_browser(
        "rumble",
        item,
        cfg,
        headless=headless,
        browser_channel=browser_channel,
        file_selectors=["input[type='file'][name='Filedata']", "input[type='file']"],
        title_selectors=["input[name='title']", "input#title"],
        caption_selectors=["textarea[name='description']", "textarea#description"],
        submit_selectors=["button[type='submit']:has-text('Upload')", "input[type='submit']"],
        wait_after_attach_sec=10.0,
    )


def upload_whatsapp_browser(item: UploadItem, cfg: dict[str, Any], headless: bool = True, browser_channel: str = "chrome") -> UploadResult:
    return _upload_generic_browser(
        "whatsapp",
        item,
        cfg,
        headless=headless,
        browser_channel=browser_channel,
        file_selectors=["input[accept*='video']", "input[type='file']"],
        caption_selectors=["div[aria-label='Add a caption']", "div[contenteditable='true']"],
        submit_selectors=["div[aria-label='Send']", "span[data-icon='send']"],
        wait_after_attach_sec=6.0,
    )


BROWSER_UPLOADER_MAP = {
    "x": upload_x_browser,
    "threads": upload_threads_browser,
    "linkedin": upload_linkedin_browser,
    "pinterest": upload_pinterest_browser,
    "moj": upload_moj_browser,
    "sharechat": upload_sharechat_browser,
    "josh": upload_josh_browser,
    "rumble": upload_rumble_browser,
    "whatsapp": upload_whatsapp_browser,
}
