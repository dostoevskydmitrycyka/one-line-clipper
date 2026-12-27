"""
pipeline/sigma_editor.py - Sigma / Aura Edit Renderer (FFmpeg + libass + OpenCV)

Produces viral-style 4:5 or 9:16 edits matching reference styles:
  - OpenCV smoothed face-tracked framing (tracks speaker & snaps on scene cuts)
  - Topaz-style HDR clarity color grade (denoise + crisp unsharp + deep contrast + vignette)
  - Two-layer neon-glow cycling bold italic uppercase captions (ASS/libass)
      * Layer 0: thick blurred neon outer glow cycling through niche palette
      * Layer 1: crisp white core text with scale-pop & fade animation
  - Phonk / Brazilian funk beat-drop climax:
      * Quiet speech-ducked bed -> tension riser -> brief silence cutout -> loud bass drop
      * White flash hit on drop timestamp
      * Beat-synced damped camera shake (via dynamic crop on overscaled drop segment)
      * Dramatic aura slow-mo ramp on post-drop payoff
      * Glossy aura/meme sticker PNG overlay pulsing in on the drop
  - Configurable watermark/handle overlay (cleanly omitted when empty)
"""

from __future__ import annotations

import json
import math
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import cv2
import numpy as np

from pipeline.assets import FONTS_DIR, ensure_caption_font, ensure_sticker
from pipeline.phonk_synth import analyze_custom_track, download_custom_music, synthesize_sigma_track
from pipeline.transcribe import transcribe_clip

GRADE_FILTERS: Dict[str, str] = {
    "topaz_hdr": (
        "hqdn3d=1.2:1.2:4:4,"
        "eq=contrast=1.24:brightness=-0.03:saturation=1.08:gamma=0.92,"
        "unsharp=5:5:1.15:5:5:0.0,"
        "colorbalance=rs=0.02:gs=0.00:bs=0.04:rh=0.03:gh=0.01:bh=-0.02"
    ),
    "dark_noir": (
        "hqdn3d=1.4:1.4:5:5,"
        "eq=contrast=1.34:brightness=-0.06:saturation=0.78:gamma=0.88,"
        "unsharp=5:5:1.20:5:5:0.0,"
        "colorbalance=rs=-0.03:gs=-0.01:bs=0.06"
    ),
    "aura_cyan": (
        "hqdn3d=1.1:1.1:4:4,"
        "eq=contrast=1.22:brightness=-0.02:saturation=1.16:gamma=0.94,"
        "unsharp=5:5:1.10:5:5:0.0,"
        "colorbalance=rs=-0.04:gs=0.03:bs=0.08:rh=0.02:gh=0.03:bh=0.06"
    ),
    "crimson_rage": (
        "hqdn3d=1.2:1.2:4:4,"
        "eq=contrast=1.30:brightness=-0.04:saturation=1.12:gamma=0.90,"
        "unsharp=5:5:1.25:5:5:0.0,"
        "colorbalance=rs=0.08:gs=-0.03:bs=-0.02:rh=0.06:gh=-0.01:bh=-0.01"
    ),
}


def _hex_to_ass_bgr(hex_color: str, alpha: str = "00") -> str:
    h = hex_color.strip().lstrip("#")
    if len(h) != 6:
        h = "38BDF8"
    rr, gg, bb = h[0:2], h[2:4], h[4:6]
    return f"&H{alpha}{bb.upper()}{gg.upper()}{rr.upper()}&"


def _fmt_ass_time(sec: float) -> str:
    sec = max(0.0, sec)
    h = int(sec // 3600)
    m = int((sec % 3600) // 60)
    s = int(sec % 60)
    cs = min(99, int(round((sec - int(sec)) * 100)))
    return f"{h}:{m:02d}:{s:02d}.{cs:02d}"


def _escape_ass_text(text: str) -> str:
    return text.replace("\\", "").replace("{", "(").replace("}", ")").replace("\n", " ").strip()


def _escape_ffmpeg_path(p: str) -> str:
    return p.replace("\\", "/").replace(":", "\\:").replace("'", "\\'")


def _target_dims(aspect_ratio: str) -> Tuple[int, int]:
    ar = (aspect_ratio or "4:5").strip()
    if ar == "4:5":
        return 1080, 1350
    if ar == "1:1":
        return 1080, 1080
    if ar == "16:9":
        return 1920, 1080
    return 1080, 1920  # Default 9:16


def probe_media(path: str) -> Dict[str, Any]:
    cmd = [
        "ffprobe",
        "-v",
        "error",
        "-show_format",
        "-show_streams",
        "-of",
        "json",
        path,
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
    if res.returncode != 0:
        return {"width": 1280, "height": 720, "duration": 0.0, "has_audio": True, "fps": 30.0}
    data = json.loads(res.stdout)
    w, h, fps = 1280, 720, 30.0
    has_audio = False
    for s in data.get("streams", []):
        if s.get("codec_type") == "video" and w == 1280 and s.get("width"):
            w = int(s.get("width", 1280))
            h = int(s.get("height", 720))
            rfr = s.get("r_frame_rate", "30/1")
            try:
                num, den = rfr.split("/")
                fps = float(num) / max(1.0, float(den))
            except Exception:
                fps = 30.0
        elif s.get("codec_type") == "audio":
            has_audio = True
    dur = float((data.get("format") or {}).get("duration") or 0.0)
    return {"width": w, "height": h, "duration": dur, "has_audio": has_audio, "fps": min(60.0, max(15.0, fps))}


def detect_face_box(video_path: str, sample_limit: int = 24) -> Tuple[float, float, float, float, bool]:
    """
    Returns normalized `(center_x, center_y, face_w_norm, face_h_norm, found)`
    for the dominant speaker face using median across sampled frames.
    """
    try:
        cap = cv2.VideoCapture(video_path)
        if not cap.isOpened():
            return 0.5, 0.38, 0.0, 0.0, False
        total_frames = int(cap.get(cv2.CAP_PROP_FRAME_COUNT) or 0)
        w = int(cap.get(cv2.CAP_PROP_FRAME_WIDTH) or 1280)
        h = int(cap.get(cv2.CAP_PROP_FRAME_HEIGHT) or 720)
        cascade = cv2.CascadeClassifier(cv2.data.haarcascades + "haarcascade_frontalface_default.xml")

        step = max(1, total_frames // sample_limit) if total_frames > sample_limit else 15
        xs: List[float] = []
        ys: List[float] = []
        ws: List[float] = []
        hs: List[float] = []
        idx = 0
        while idx < max(total_frames, 1) and len(xs) < sample_limit:
            cap.set(cv2.CAP_PROP_POS_FRAMES, idx)
            ok, frame = cap.read()
            if not ok or frame is None:
                break
            small = cv2.resize(frame, (0, 0), fx=0.5, fy=0.5)
            gray = cv2.cvtColor(small, cv2.COLOR_BGR2GRAY)
            faces = cascade.detectMultiScale(gray, scaleFactor=1.15, minNeighbors=5, minSize=(30, 30))
            if len(faces) > 0:
                fx, fy, fw, fh = max(faces, key=lambda b: b[2] * b[3])
                xs.append(((fx + fw * 0.5) * 2.0) / max(1, w))
                ys.append(((fy + fh * 0.5) * 2.0) / max(1, h))
                ws.append((fw * 2.0) / max(1, w))
                hs.append((fh * 2.0) / max(1, h))
            idx += step
        cap.release()
        if xs:
            return (
                float(np.clip(np.median(xs), 0.15, 0.85)),
                float(np.clip(np.median(ys), 0.18, 0.65)),
                float(np.clip(np.median(ws), 0.04, 0.95)),
                float(np.clip(np.median(hs), 0.04, 0.95)),
                True,
            )
    except Exception as exc:
        print(f"[sigma_editor] Face tracking fallback: {exc}", file=sys.stderr)
    return 0.5, 0.38, 0.0, 0.0, False


def detect_face_center_x(video_path: str, sample_limit: int = 24) -> Tuple[float, float]:
    """Backwards-compatible wrapper returning normalized (center_x, center_y)."""
    cx, cy, _fw, _fh, _found = detect_face_box(video_path, sample_limit=sample_limit)
    return cx, cy


def _build_neon_glow_ass(
    chunks: List[Dict[str, Any]],
    out_ass_path: str,
    out_w: int,
    out_h: int,
    font_name: str,
    glow_palette: List[str],
    drop_time_sec: float,
    watermark_text: str = "",
    watermark_position: str = "bottom_center",
    watermark_opacity: float = 0.72,
    uppercase: bool = True,
    caption_anim: str = "clean_fade",
    margin_v_override: Optional[int] = None,
    keep_captions_past_drop: bool = False,
) -> bool:
    """
    Writes a 2-layer ASS subtitle file with clean glowing captions (no jarring zoom bounce):
      - Glow layer: soft blurred neon colored outline behind text
      - Core layer: razor-sharp white foreground text
      - Optional watermark layer: clean bold handle
    """
    palette = glow_palette or ["#3B82F6", "#EC4899", "#F97316", "#06B6D4", "#EAB308", "#22C55E", "#A855F7"]
    font_size = int(round(out_w * 0.062))  # ~67px at 1080 wide
    glow_bord = max(6, int(round(out_w * 0.0075)))
    margin_v = int(margin_v_override) if margin_v_override is not None else int(round(out_h * 0.24))

    wm_alpha_hex = f"{max(0, min(255, int(round((1.0 - watermark_opacity) * 255)))):02X}"
    wm_font_size = int(round(out_w * 0.032))

    header = f"""[Script Info]
Title: Sigma Aura Neon Captions
ScriptType: v4.00+
WrapStyle: 0
ScaledBorderAndShadow: yes
YCbCr Matrix: TV.709
PlayResX: {out_w}
PlayResY: {out_h}

[V4+ Styles]
Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding
Style: NeonGlow,{font_name},{font_size},&H00FFFFFF&,&H00FFFFFF&,&H00FF8800&,&HFF000000&,-1,0,0,0,100,100,1.0,0,1,{glow_bord},0,2,72,72,{margin_v},1
Style: NeonCore,{font_name},{font_size},&H00FFFFFF&,&H00FFFFFF&,&H00000000&,&HFF000000&,-1,0,0,0,100,100,1.0,0,1,2.0,0,2,72,72,{margin_v},1
Style: Watermark,{font_name},{wm_font_size},&H{wm_alpha_hex}FFFFFF&,&H00FFFFFF&,&H{wm_alpha_hex}000000&,&HFF000000&,-1,0,0,0,100,100,2.0,0,1,2.6,0,2,40,40,56,1

[Events]
Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text
"""
    events: List[str] = []

    for idx, ch in enumerate(chunks):
        st = float(ch.get("start", 0.0))
        en = float(ch.get("end", st + 0.5))
        if not keep_captions_past_drop:
            if st >= drop_time_sec - 0.15:
                continue
            en = min(en, drop_time_sec - 0.08)
        if en <= st + 0.1:
            continue

        raw_txt = _escape_ass_text(ch.get("text", ""))
        if not raw_txt:
            continue
        txt = raw_txt.upper() if uppercase else raw_txt
        neon_hex = palette[idx % len(palette)]
        neon_bgr = _hex_to_ass_bgr(neon_hex, "10")
        neon_solid = _hex_to_ass_bgr(neon_hex, "00")

        t_s = _fmt_ass_time(st)
        t_e = _fmt_ass_time(en)

        if caption_anim == "gentle_pop":
            anim = r"\fscx96\fscy96\t(0,75,\fscx100\fscy100)\fad(65,90)"
        else:
            # Clean fade only — zero distracting zoom-in/zoom-out bouncing
            anim = r"\fad(80,100)"

        glow_tags = rf"{{{anim}\1c{neon_solid}\3c{neon_bgr}\bord{glow_bord + 3}\blur12\alpha&H40&}}"
        core_tags = rf"{{{anim}\1c&H00FFFFFF&\3c{neon_solid}\bord1.6\blur0.5}}"

        events.append(f"Dialogue: 0,{t_s},{t_e},NeonGlow,,0,0,0,,{glow_tags}{txt}")
        events.append(f"Dialogue: 1,{t_s},{t_e},NeonCore,,0,0,0,,{core_tags}{txt}")

    # Optional customizable watermark (user will provide their handle later!)
    if watermark_text and watermark_text.strip():
        wm_clean = _escape_ass_text(watermark_text.strip()).upper()
        align_map = {
            "bottom_center": (2, 40, 40, 52),
            "bottom_right": (3, 40, 48, 52),
            "top_left": (7, 48, 40, 52),
            "top_right": (9, 40, 48, 52),
            "center_low": (2, 40, 40, int(out_h * 0.14)),
        }
        al, ml, mr, mv = align_map.get(watermark_position, align_map["bottom_center"])
        wm_end = _fmt_ass_time(999.0)
        events.append(
            f"Dialogue: 2,0:00:00.00,{wm_end},Watermark,,{ml},{mr},{mv},,{{\\an{al}}}{wm_clean}"
        )

    Path(out_ass_path).parent.mkdir(parents=True, exist_ok=True)
    Path(out_ass_path).write_text(header + "\n".join(events) + "\n", encoding="utf-8")
    return True


def _even(n: float) -> int:
    v = int(round(n))
    return max(2, v - (v % 2))


def _compute_static_crop(in_w: int, in_h: int, out_w: int, out_h: int, cx: float, cy: float) -> Tuple[int, int, int, int]:
    in_ar = in_w / max(1.0, float(in_h))
    out_ar = out_w / max(1.0, float(out_h))
    if in_ar > out_ar:
        ch = in_h
        cw = int(round(in_h * out_ar))
    else:
        cw = in_w
        ch = int(round(in_w / out_ar))
    cw = max(64, cw - (cw % 2))
    ch = max(64, ch - (ch % 2))
    ox = int(round(cx * in_w - cw * 0.5))
    oy = int(round(cy * in_h - ch * 0.5))
    ox = max(0, min(in_w - cw, ox - (ox % 2)))
    oy = max(0, min(in_h - ch, oy - (oy % 2)))
    return cw, ch, ox, oy


def _compute_fit_layout(
    in_w: int,
    in_h: int,
    out_w: int,
    out_h: int,
    cx: float,
    cy: float,
    face_h_norm: float,
    face_found: bool,
    *,
    frame_mode: str = "fit_blur",
    foreground_scale: float = 0.88,
    max_face_height_ratio: float = 0.26,
    target_box_ar: Optional[float] = None,
) -> Dict[str, Any]:
    """
    Computes a comfortable face-in-frame layout on the canvas so the speaker's
    face, head, and shoulders fit cleanly without blowing up to fill the frame.
    """
    in_ar = in_w / max(1.0, float(in_h))
    out_ar = out_w / max(1.0, float(out_h))

    # Decide crop box inside the source frame
    if frame_mode == "crop":
        cw, ch, ox, oy = _compute_static_crop(in_w, in_h, out_w, out_h, cx, cy)
        return {
            "mode": "crop",
            "cw": cw, "ch": ch, "ox": ox, "oy": oy,
            "fg_w": out_w, "fg_h": out_h, "fg_x": 0, "fg_y": 0,
            "caption_margin_v": int(round(out_h * 0.22)),
        }

    # For smart_fit / fit_blur:
    # - For wide landscape sources (>= 1.45), softly trim outer dead edges to 4:3 (1.33)
    #   ONLY when the detected face isn't already large; otherwise keep the full source width!
    # - For vertical/square sources, keep the full source frame intact and scale down cleanly.
    use_box_ar = in_ar
    if target_box_ar and target_box_ar > 0:
        use_box_ar = min(in_ar, float(target_box_ar))
    elif in_ar > 1.45 and (not face_found or face_h_norm <= 0.36):
        use_box_ar = 1.333  # balanced 4:3 keeps shoulders, hands & generous headroom

    if in_ar > use_box_ar:
        ch = in_h
        cw = _even(in_h * use_box_ar)
    else:
        cw = in_w
        ch = _even(in_w / max(0.2, use_box_ar))
    # Bias vertical center slightly below cy so headroom above the hair stays generous
    ox = int(round(cx * in_w - cw * 0.5))
    oy = int(round((cy + 0.04) * in_h - ch * 0.5))
    ox = max(0, min(in_w - cw, ox - (ox % 2)))
    oy = max(0, min(in_h - ch, oy - (oy % 2)))

    # Initial shrunk foreground size (leaves ambient blurred margin around the video)
    eff_scale = max(0.55, min(0.96, float(foreground_scale)))
    if in_ar <= 0.85:
        # Already vertical 9:16/4:5 source — shrink slightly further so close-up faces breathe
        eff_scale = min(eff_scale, 0.80)

    fg_w = _even(out_w * eff_scale)
    fg_h = _even(fg_w / max(0.2, cw / max(1.0, float(ch))))
    max_fg_h = _even(out_h * 0.72) if out_ar < 0.7 else _even(out_h * 0.84)
    if fg_h > max_fg_h:
        fg_h = max_fg_h
        fg_w = _even(fg_h * (cw / max(1.0, float(ch))))

    # Face-size guard: shrink foreground further if the face would still be too big!
    if face_found and face_h_norm > 0.05:
        face_px_in_crop = face_h_norm * in_h
        proj_face_h = face_px_in_crop * (fg_h / max(1.0, float(ch)))
        allowed_face_h = max_face_height_ratio * out_h
        if proj_face_h > allowed_face_h:
            shrink = max(0.62, allowed_face_h / max(1.0, proj_face_h))
            fg_w = _even(max(out_w * 0.56, fg_w * shrink))
            fg_h = _even(fg_w / max(0.2, cw / max(1.0, float(ch))))

    # Center horizontally; place slightly above center so captions sit cleanly BELOW the face
    fg_x = _even((out_w - fg_w) * 0.5)
    target_center_y = out_h * (0.43 if out_ar < 0.7 else 0.46)
    fg_y = _even(max(out_h * 0.06, min(out_h - fg_h - out_h * 0.14, target_center_y - fg_h * 0.5)))

    bottom_gap = max(0, out_h - (fg_y + fg_h))
    if bottom_gap >= int(out_h * 0.18):
        # Put captions comfortably in the clean dark blurred area BELOW the video frame
        caption_margin_v = int(round(bottom_gap * 0.56))
    else:
        caption_margin_v = int(round(out_h * 0.14))

    return {
        "mode": "fit_blur",
        "cw": cw, "ch": ch, "ox": ox, "oy": oy,
        "fg_w": fg_w, "fg_h": fg_h, "fg_x": fg_x, "fg_y": fg_y,
        "caption_margin_v": max(110, caption_margin_v),
    }


def _build_shake_expr(drop_beat_times: List[float], amp_px: int, freq_hz: float, is_x: bool) -> str:
    """Builds a smooth decaying sinusoidal camera shake expression driven by beat hits."""
    if not drop_beat_times:
        return "0"
    # Keep first 6 drop beats to avoid excessive expression length
    terms = []
    for bt in drop_beat_times[:6]:
        phase = "sin" if is_x else "cos"
        # Relative to the drop segment start (t=0 inside post-drop segment)
        dt = max(0.0, bt)
        terms.append(
            f"if(between(t,{dt:.2f},{dt + 0.34:.2f}),"
            f"{amp_px}*exp(-8.5*(t-{dt:.2f}))*{phase}(2*PI*{freq_hz:.1f}*(t-{dt:.2f})),0)"
        )
    return "+".join(terms)


def render_sigma_edit(
    source_video_path: str,
    start_sec: float,
    end_sec: float,
    drop_offset_sec: float,
    output_mp4_path: str,
    output_thumb_path: str,
    niche: Dict[str, Any],
    work_dir: Path,
    watermark_override: Optional[str] = None,
    sticker_override: Optional[str] = None,
    music_override: Optional[str] = None,
    chunks_override: Optional[List[Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    """
    Renders one complete sigma/aura edit MP4 + thumbnail and returns rich metadata.
    """
    work_dir.mkdir(parents=True, exist_ok=True)
    aspect_ratio = niche.get("aspect_ratio", "4:5")
    out_w, out_h = _target_dims(aspect_ratio)
    grade_key = niche.get("grade_preset", "topaz_hdr")
    grade_filter = GRADE_FILTERS.get(grade_key, GRADE_FILTERS["topaz_hdr"])
    caption_lang = niche.get("caption_language", "hinglish")
    glow_palette = niche.get("glow_palette") or ["#3B82F6", "#EC4899", "#F97316", "#06B6D4", "#22C55E"]
    sticker_pack = sticker_override if sticker_override not in (None, "") else niche.get("sticker_pack", "aura_blue_emoji")
    music_style = music_override if music_override not in (None, "") else niche.get("music_style", "phonk_hard")
    watermark_text = watermark_override if watermark_override is not None else niche.get("watermark_text", "")
    watermark_pos = niche.get("watermark_position", "bottom_center")
    watermark_opacity = float(niche.get("watermark_opacity", 0.72))

    # Ensure font & sticker assets exist
    font_name = ensure_caption_font()
    sticker_path = ensure_sticker(sticker_pack)

    # 1. Trim clean base segment first for reliable timestamps, face tracking, and Whisper
    raw_seg = str(work_dir / "segment_raw.mp4")
    clip_dur = max(4.0, end_sec - start_sec)
    trim_cmd = [
        "ffmpeg",
        "-y",
        "-hide_banner",
        "-loglevel",
        "error",
        "-ss",
        f"{start_sec:.3f}",
        "-i",
        source_video_path,
        "-t",
        f"{clip_dur:.3f}",
        "-r",
        "30",
        "-c:v",
        "libx264",
        "-preset",
        "veryfast",
        "-crf",
        "18",
        "-pix_fmt",
        "yuv420p",
        "-c:a",
        "aac",
        "-ar",
        "44100",
        "-ac",
        "2",
        "-b:a",
        "192k",
        raw_seg,
    ]
    subprocess.run(trim_cmd, check=True, timeout=180)

    seg_info = probe_media(raw_seg)
    seg_dur = seg_info["duration"] or clip_dur
    in_w, in_h = seg_info["width"], seg_info["height"]
    has_audio = seg_info["has_audio"]

    # Clamp drop offset cleanly inside segment
    drop_t = max(2.2, min(seg_dur - 2.2, drop_offset_sec))
    pre_dur = drop_t
    post_src_dur = max(1.6, seg_dur - drop_t)
    # Gentle slow-mo on motivation edits; slightly deeper on aura edits
    slowmo_factor = float(niche.get("slowmo_factor", 1.14 if niche.get("frame_mode") == "fit_blur" else 1.24))
    slowmo_factor = max(1.0, min(1.5, slowmo_factor))
    post_out_dur = post_src_dur * slowmo_factor
    total_out_dur = pre_dur + post_out_dur

    # 2. Face-box detection & shrunk face-in-frame layout (no blown-up face!)
    cx, cy, fw_norm, fh_norm, face_found = detect_face_box(raw_seg)
    frame_mode = str(niche.get("frame_mode", "fit_blur")).strip().lower()
    fg_scale = float(niche.get("foreground_scale", 0.88))
    max_face_h = float(niche.get("max_face_height_ratio", 0.26))
    target_box_ar = niche.get("target_box_ar")
    layout = _compute_fit_layout(
        in_w,
        in_h,
        out_w,
        out_h,
        cx,
        cy,
        fh_norm,
        face_found,
        frame_mode="fit_blur" if frame_mode in ("fit_blur", "smart_fit") else "crop",
        foreground_scale=fg_scale,
        max_face_height_ratio=max_face_h,
        target_box_ar=float(target_box_ar) if target_box_ar else None,
    )
    cw, ch, ox, oy = layout["cw"], layout["ch"], layout["ox"], layout["oy"]
    fg_w, fg_h, fg_x, fg_y = layout["fg_w"], layout["fg_h"], layout["fg_x"], layout["fg_y"]

    # 3. Transcribe & build clean glowing ASS captions (placed below the video frame in fit_blur mode)
    chunks = (
        chunks_override
        if chunks_override is not None
        else (transcribe_clip(raw_seg, caption_language=caption_lang, model_size="base") if has_audio else [])
    )
    ass_path = str(work_dir / "neon_captions.ass")
    caption_anim = str(niche.get("caption_anim", "clean_fade")).strip().lower()
    keep_past_drop = bool(niche.get("keep_captions_past_drop", frame_mode == "fit_blur" and sticker_pack == "none"))
    _build_neon_glow_ass(
        chunks=chunks,
        out_ass_path=ass_path,
        out_w=out_w,
        out_h=out_h,
        font_name=font_name,
        glow_palette=glow_palette,
        drop_time_sec=drop_t,
        watermark_text=watermark_text,
        watermark_position=watermark_pos,
        watermark_opacity=watermark_opacity,
        caption_anim=caption_anim,
        margin_v_override=layout["caption_margin_v"],
        keep_captions_past_drop=keep_past_drop,
    )

    # 4. Prepare phonk / sigma / custom music synced cleanly to drop_t
    music_info: Dict[str, Any]
    custom_urls = [u for u in (niche.get("music_urls") or []) if u and u.strip()]
    custom_path = None
    if custom_urls and music_style == "custom_url":
        custom_path = download_custom_music(custom_urls[0], str(work_dir / "music"))
    if custom_path:
        music_info = analyze_custom_track(custom_path, desired_drop_sec=drop_t)
    else:
        wav_path = str(work_dir / "sigma_track.wav")
        music_info = synthesize_sigma_track(
            out_wav_path=wav_path,
            total_duration=total_out_dur + 0.5,
            drop_time_sec=drop_t,
            style=music_style if music_style != "custom_url" else "phonk_hard",
        )

    rel_drop_beats = [max(0.0, t - drop_t) for t in music_info.get("drop_beat_times", [])]
    if not rel_drop_beats:
        rel_drop_beats = [0.0, 0.45, 0.9, 1.35, 1.8]

    # 5. Build clean visual FX graph (NO jarring jump-zoom / out-of-place zoom-in-zoom-out!)
    shake_intensity = str(niche.get("shake_intensity", "none")).strip().lower()
    use_subtle_shake = shake_intensity == "subtle"
    if use_subtle_shake:
        pad_scale_w = _even(fg_w * 1.02)
        pad_scale_h = _even(fg_h * 1.02)
        margin_x = (pad_scale_w - fg_w) // 2
        margin_y = (pad_scale_h - fg_h) // 2
        amp_x = max(2, min(4, int(round(fg_w * 0.004))))
        amp_y = max(2, min(3, int(round(fg_h * 0.003))))
        shake_x = _build_shake_expr(rel_drop_beats, amp_x, 11.0, is_x=True)
        shake_y = _build_shake_expr(rel_drop_beats, amp_y, 9.0, is_x=False)
        post_motion = (
            f"scale={pad_scale_w}:{pad_scale_h}:flags=lanczos,"
            f"crop={fg_w}:{fg_h}:x='max(0,min({pad_scale_w - fg_w},{margin_x}+{shake_x}))'"
            f":y='max(0,min({pad_scale_h - fg_h},{margin_y}+{shake_y}))'"
        )
    else:
        # Locked, steady scale matching vpre exactly — zero jump-zoom!
        post_motion = f"scale={fg_w}:{fg_h}:flags=lanczos"

    # Soft cinematic brightness kiss on beat drop (instead of harsh whiteout flash)
    flash_peak = float(niche.get("drop_flash_peak", 0.16 if frame_mode == "fit_blur" else 0.28))
    post_flash = (
        f"eq=brightness='if(lt(t,0.12),{flash_peak:.2f}*(1-t/0.12),0)'"
        f":contrast='if(lt(t,0.12),1.08,1.02)'"
        f":saturation='if(lt(t,0.12),0.92,1.04)':eval=frame"
    )

    escaped_ass = _escape_ffmpeg_path(ass_path)
    escaped_fonts = _escape_ffmpeg_path(str(FONTS_DIR))
    ass_filter = f"ass='{escaped_ass}':fontsdir='{escaped_fonts}'"

    pre_flash = ""
    if niche.get("edit_mode") == "montage_flash":
        pre_flash = ",eq=brightness='if(lt(mod(t,3.4),0.08),0.18,0)':eval=frame"

    # Background cover crop dimensions for fit_blur ambient backdrop
    bg_cw, bg_ch, bg_ox, bg_oy = _compute_static_crop(in_w, in_h, out_w, out_h, cx, cy)

    fc_parts: List[str] = []
    if layout["mode"] == "fit_blur":
        border_px = 4
        fc_parts.extend([
            f"[0:v]split=2[vsrc1][vsrc2];",
            f"[vsrc1]trim=0:{pre_dur:.3f},setpts=PTS-STARTPTS,split=2[pre_bg_in][pre_fg_in];",
            f"[pre_bg_in]crop={bg_cw}:{bg_ch}:{bg_ox}:{bg_oy},scale={out_w}:{out_h}:flags=bilinear,"
            f"gblur=sigma=28,eq=brightness=-0.22:saturation=0.68:contrast=1.08,vignette=PI/4.0,setsar=1[pre_bg];",
            f"[pre_fg_in]crop={cw}:{ch}:{ox}:{oy},scale={fg_w}:{fg_h}:flags=lanczos,"
            f"{grade_filter}{pre_flash},pad={fg_w + border_px * 2}:{fg_h + border_px * 2}:{border_px}:{border_px}:color=0x1E293B@0.75,setsar=1[pre_fg];",
            f"[pre_bg][pre_fg]overlay={fg_x - border_px}:{fg_y - border_px}[vpre];",
            f"[vsrc2]trim={drop_t:.3f}:{seg_dur:.3f},setpts={slowmo_factor:.2f}*(PTS-STARTPTS),split=2[post_bg_in][post_fg_in];",
            f"[post_bg_in]crop={bg_cw}:{bg_ch}:{bg_ox}:{bg_oy},scale={out_w}:{out_h}:flags=bilinear,"
            f"gblur=sigma=28,eq=brightness=-0.22:saturation=0.68:contrast=1.08,vignette=PI/3.8,setsar=1[post_bg];",
            f"[post_fg_in]crop={cw}:{ch}:{ox}:{oy},{post_motion},"
            f"{grade_filter},{post_flash},pad={fg_w + border_px * 2}:{fg_h + border_px * 2}:{border_px}:{border_px}:color=0x38BDF8@0.55,setsar=1[post_fg];",
            f"[post_bg][post_fg]overlay={fg_x - border_px}:{fg_y - border_px}[vpost_base];",
        ])
    else:
        fc_parts.extend([
            f"[0:v]split=2[vsrc1][vsrc2];",
            f"[vsrc1]trim=0:{pre_dur:.3f},setpts=PTS-STARTPTS,"
            f"crop={cw}:{ch}:{ox}:{oy},scale={out_w}:{out_h}:flags=lanczos,"
            f"{grade_filter}{pre_flash},vignette=PI/4.6,setsar=1[vpre];",
            f"[vsrc2]trim={drop_t:.3f}:{seg_dur:.3f},setpts={slowmo_factor:.2f}*(PTS-STARTPTS),"
            f"crop={cw}:{ch}:{ox}:{oy},{post_motion},"
            f"{grade_filter},{post_flash},vignette=PI/3.9,setsar=1[vpost_base];",
        ])

    inputs = ["-i", raw_seg, "-i", music_info["path"]]
    if sticker_path and os.path.exists(sticker_path):
        inputs.extend(["-loop", "1", "-i", sticker_path])
        stk_w = int(round(out_w * 0.24))
        stk_y = int(round(min(out_h * 0.72, fg_y + fg_h + 24))) if layout["mode"] == "fit_blur" else int(round(out_h * 0.54))
        fc_parts.append(
            f"[2:v]format=rgba,scale={stk_w}:-1,"
            f"fade=t=in:st=0.08:d=0.25:alpha=1,"
            f"trim=0:{post_out_dur:.3f},setpts=PTS-STARTPTS[stk];"
            f"[vpost_base][stk]overlay=x='(W-w)/2':"
            f"y='{stk_y}':shortest=1:format=auto[vpost];"
        )
    else:
        fc_parts.append("[vpost_base]null[vpost];")

    fc_parts.append(
        f"[vpre][vpost]concat=n=2:v=1:a=0,fps=30,{ass_filter},format=yuv420p[vout];"
    )

    # Audio filtergraph:
    #   - Speech runs crisp & clear during motivation build-up, softens gently after drop
    music_bed = 0.16 if layout["mode"] == "fit_blur" else 0.22
    music_drop = 0.62 if keep_past_drop else 0.92
    music_gain_expr = f"if(lt(t,{drop_t - 0.24:.3f}),{music_bed:.2f},if(lt(t,{drop_t:.3f}),0.02,{music_drop:.2f}))"
    fade_out_st = max(0.5, total_out_dur - 0.7)
    if has_audio:
        speech_post = 0.85 if keep_past_drop else 0.24
        speech_gain_expr = f"if(lt(t,{drop_t:.3f}),1.08,{speech_post:.2f})"
        fc_parts.append(
            f"[0:a]aresample=44100,volume='{speech_gain_expr}':eval=frame,"
            f"apad=whole_dur={total_out_dur:.3f},atrim=0:{total_out_dur:.3f}[speech];"
            f"[1:a]aresample=44100,volume='{music_gain_expr}':eval=frame,"
            f"atrim=0:{total_out_dur:.3f},afade=t=out:st={fade_out_st:.3f}:d=0.7[music];"
            f"[speech][music]amix=inputs=2:duration=longest:dropout_transition=0:normalize=0,"
            f"alimiter=limit=0.95[aout]"
        )
    else:
        fc_parts.append(
            f"[1:a]aresample=44100,volume='{music_gain_expr}':eval=frame,"
            f"atrim=0:{total_out_dur:.3f},afade=t=out:st={fade_out_st:.3f}:d=0.7,"
            f"alimiter=limit=0.95[aout]"
        )

    filter_complex = "".join(fc_parts)

    Path(output_mp4_path).parent.mkdir(parents=True, exist_ok=True)
    cmd = (
        ["ffmpeg", "-y", "-hide_banner", "-loglevel", "warning"]
        + inputs
        + [
            "-filter_complex",
            filter_complex,
            "-map",
            "[vout]",
            "-map",
            "[aout]",
            "-t",
            f"{total_out_dur:.3f}",
            "-c:v",
            "libx264",
            "-preset",
            "veryfast",
            "-crf",
            "20",
            "-pix_fmt",
            "yuv420p",
            "-c:a",
            "aac",
            "-b:a",
            "192k",
            "-movflags",
            "+faststart",
            output_mp4_path,
        ]
    )
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=420)
    if res.returncode != 0 or not os.path.exists(output_mp4_path):
        raise RuntimeError(f"FFmpeg render failed ({res.returncode}): {res.stderr[-800:]}")

    # 6. Extract crisp thumbnail (right around peak caption or drop payoff)
    thumb_t = min(max(1.2, drop_t * 0.45), total_out_dur - 0.5)
    Path(output_thumb_path).parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        [
            "ffmpeg",
            "-y",
            "-hide_banner",
            "-loglevel",
            "error",
            "-ss",
            f"{thumb_t:.2f}",
            "-i",
            output_mp4_path,
            "-vframes",
            "1",
            "-q:v",
            "2",
            output_thumb_path,
        ],
        check=False,
        timeout=30,
    )

    # Extract transcript snippet for auto-caption / SEO description
    transcript_preview = " ".join(c["text"] for c in chunks[:10]).strip()
    return {
        "duration": round(total_out_dur, 2),
        "drop_time_sec": round(drop_t, 2),
        "width": out_w,
        "height": out_h,
        "aspect_ratio": aspect_ratio,
        "bpm": music_info["bpm"],
        "music_style": music_info["style"],
        "music_source": music_info["source"],
        "sticker_pack": sticker_pack,
        "grade_preset": grade_key,
        "watermark_text": watermark_text,
        "caption_language": caption_lang,
        "captions_count": len(chunks),
        "transcript_preview": transcript_preview,
        "face_center": [round(cx, 3), round(cy, 3)],
        "face_box_height_ratio": round(fh_norm, 3),
        "frame_mode": layout["mode"],
        "fg_rect": [fg_x, fg_y, fg_w, fg_h],
        "zoom_mode": "none",
        "shake_intensity": shake_intensity,
        "file_size_bytes": os.path.getsize(output_mp4_path),
    }
