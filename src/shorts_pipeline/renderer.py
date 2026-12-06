"""FFmpeg 9:16 vertical Shorts/Reels renderer with smart subject crop & ASS captions."""

from __future__ import annotations

import logging
import subprocess
from pathlib import Path
from typing import Optional

import cv2
import numpy as np

from shorts_pipeline.config import PipelineSettings
from shorts_pipeline.models import HighlightCandidate, RenderMode, TranscriptWord
from shorts_pipeline.utils import ensure_ffmpeg_on_path

logger = logging.getLogger(__name__)


def _probe_video_dimensions(video_path: Path) -> tuple[int, int]:
    cmd = [
        "ffprobe",
        "-v",
        "error",
        "-select_streams",
        "v:0",
        "-show_entries",
        "stream=width,height",
        "-of",
        "csv=s=x:p=0",
        str(video_path),
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
    w_str, h_str = proc.stdout.strip().splitlines()[0].split("x")
    return int(w_str), int(h_str)


def detect_subject_center_x(
    video_path: Path,
    start_sec: float,
    end_sec: float,
) -> Optional[float]:
    """Return normalized [0.0..1.0] horizontal face center if reliably detected."""
    cascade_cls = getattr(cv2, "CascadeClassifier", None)
    data_mod = getattr(cv2, "data", None)
    if cascade_cls is None or data_mod is None or not hasattr(data_mod, "haarcascades"):
        logger.debug("OpenCV Haar cascade unavailable (cv2 %s); using blur_bg fallback.", cv2.__version__)
        return None

    cascade_path = data_mod.haarcascades + "haarcascade_frontalface_default.xml"
    face_cascade = cascade_cls(cascade_path)
    if face_cascade.empty():
        return None

    cap = cv2.VideoCapture(str(video_path))
    if not cap.isOpened():
        return None

    centers_x: list[float] = []
    try:
        sample_times = np.linspace(start_sec + 0.2, max(start_sec + 0.3, end_sec - 0.2), num=8)
        for t in sample_times:
            cap.set(cv2.CAP_PROP_POS_MSEC, float(t) * 1000.0)
            ok, frame = cap.read()
            if not ok or frame is None:
                continue
            h, w = frame.shape[:2]
            gray = cv2.cvtColor(frame, cv2.COLOR_BGR2GRAY)
            faces = face_cascade.detectMultiScale(
                gray, scaleFactor=1.15, minNeighbors=5, minSize=(40, 40)
            )
            if len(faces) > 0:
                # Pick largest face
                fx, _, fw, _ = max(faces, key=lambda b: b[2] * b[3])
                centers_x.append((fx + fw / 2.0) / float(w))
    finally:
        cap.release()

    if len(centers_x) < 2:
        return None
    return float(np.median(centers_x))


def _format_ass_time(seconds: float) -> str:
    seconds = max(0.0, seconds)
    hrs = int(seconds // 3600)
    mins = int((seconds % 3600) // 60)
    secs = seconds % 60.0
    return f"{hrs}:{mins:02d}:{secs:05.2f}"


def write_ass_captions(
    words: list[TranscriptWord],
    out_path: Path,
    width: int = 1080,
    height: int = 1920,
    group_size: int = 3,
) -> Path:
    """Write punchy Shorts-style ASS subtitles positioned in the platform safe zone."""
    header = f"""[Script Info]
ScriptType: v4.00+
PlayResX: {width}
PlayResY: {height}
ScaledBorderAndShadow: yes

[V4+ Styles]
Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding
Style: Default,DejaVu Sans,68,&H00FFFFFF,&H0000FFFF,&H00000000,&H80000000,-1,0,0,0,100,100,0,0,1,6,2,2,80,80,380,1

[Events]
Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text
"""
    events: list[str] = []
    for i in range(0, len(words), group_size):
        chunk = words[i : i + group_size]
        if not chunk:
            continue
        start_t = _format_ass_time(chunk[0].start)
        end_t = _format_ass_time(max(chunk[-1].end, chunk[0].start + 0.35))
        text = " ".join(w.word.upper() for w in chunk)
        # Escape ASS braces
        text = text.replace("{", "").replace("}", "")
        events.append(f"Dialogue: 0,{start_t},{end_t},Default,,0,0,0,,{text}")

    out_path.write_text(header + "\n".join(events) + "\n", encoding="utf-8")
    return out_path


def _escape_ffmpeg_filter_path(path: Path) -> str:
    """Escape path for FFmpeg libass filter argument."""
    posix = path.resolve().as_posix()
    return posix.replace(":", "\\:").replace("'", "\\'")


def build_video_filtergraph(
    src_w: int,
    src_h: int,
    out_w: int,
    out_h: int,
    mode: RenderMode,
    subject_center_x: Optional[float],
    ass_path: Optional[Path],
) -> str:
    """Build deterministic 9:16 FFmpeg filtergraph."""
    if mode == RenderMode.SMART_CROP and subject_center_x is None:
        # Preserve full-frame context (e.g., gaming/slides) when no single speaker face found
        effective_mode = RenderMode.BLUR_BG
    else:
        effective_mode = mode

    if effective_mode in (RenderMode.SMART_CROP, RenderMode.CENTER_CROP):
        crop_w = min(src_w, int(round(src_h * (out_w / out_h))))
        # Ensure even crop width for libx264
        crop_w -= crop_w % 2
        center_ratio = subject_center_x if effective_mode == RenderMode.SMART_CROP and subject_center_x is not None else 0.5
        raw_x = int(round(center_ratio * src_w - crop_w / 2.0))
        crop_x = max(0, min(src_w - crop_w, raw_x))
        base_vf = f"crop={crop_w}:{src_h}:{crop_x}:0,scale={out_w}:{out_h}:flags=lanczos"
    else:
        # 16:9 foreground centered over blurred 9:16 canvas
        base_vf = (
            f"split=2[bg][fg];"
            f"[bg]scale={out_w}:{out_h}:force_original_aspect_ratio=increase,"
            f"crop={out_w}:{out_h},boxblur=24:4,eq=brightness=-0.08[bg_blur];"
            f"[fg]scale={out_w}:-2:force_original_aspect_ratio=decrease[fg_scaled];"
            f"[bg_blur][fg_scaled]overlay=(W-w)/2:(H-h)/2"
        )

    if ass_path and ass_path.exists():
        escaped = _escape_ffmpeg_filter_path(ass_path)
        if "[bg_blur]" in base_vf:
            return f"{base_vf},ass='{escaped}'[vout]"
        return f"{base_vf},ass='{escaped}'"

    if "[bg_blur]" in base_vf:
        return f"{base_vf}[vout]"
    return base_vf


def render_vertical_short(
    source_video: Path,
    candidate: HighlightCandidate,
    output_path: Path,
    settings: PipelineSettings,
) -> Path:
    """Render a 10-15s 9:16 vertical Short MP4 ready for YouTube & Instagram."""
    ensure_ffmpeg_on_path()
    output_path.parent.mkdir(parents=True, exist_ok=True)
    src_w, src_h = _probe_video_dimensions(source_video)

    subject_x: Optional[float] = None
    if settings.render_mode == RenderMode.SMART_CROP:
        subject_x = detect_subject_center_x(
            source_video, candidate.start_sec, candidate.end_sec
        )

    ass_path: Optional[Path] = None
    if settings.enable_captions and candidate.words:
        ass_path = output_path.with_suffix(".ass")
        write_ass_captions(
            candidate.words,
            ass_path,
            width=settings.output_width,
            height=settings.output_height,
        )

    vf = build_video_filtergraph(
        src_w=src_w,
        src_h=src_h,
        out_w=settings.output_width,
        out_h=settings.output_height,
        mode=settings.render_mode,
        subject_center_x=subject_x,
        ass_path=ass_path,
    )

    cmd = [
        "ffmpeg",
        "-y",
        "-loglevel",
        "error",
        "-ss",
        f"{candidate.start_sec:.3f}",
        "-t",
        f"{candidate.duration_sec:.3f}",
        "-i",
        str(source_video),
    ]
    if "[vout]" in vf:
        cmd.extend(["-filter_complex", vf, "-map", "[vout]", "-map", "0:a?"])
    else:
        cmd.extend(["-vf", vf, "-map", "0:v:0", "-map", "0:a?"])

    cmd.extend(
        [
            "-af",
            "loudnorm=I=-14:TP=-1.5:LRA=11",
            "-c:v",
            "libx264",
            "-preset",
            "veryfast",
            "-crf",
            "22",
            "-pix_fmt",
            "yuv420p",
            "-r",
            "30",
            "-c:a",
            "aac",
            "-b:a",
            "160k",
            "-ar",
            "44100",
            "-movflags",
            "+faststart",
            str(output_path),
        ]
    )

    logger.info(
        "Rendering 9:16 Short (%.1fs, mode=%s) -> %s",
        candidate.duration_sec,
        settings.render_mode.value,
        output_path.name,
    )
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if proc.returncode != 0 or not output_path.exists():
        raise RuntimeError(f"FFmpeg vertical render failed: {proc.stderr.strip()}")
    return output_path

