"""Public YouTube live stream and VOD slice ingestion via yt-dlp + FFmpeg."""

from __future__ import annotations

import base64
import json
import logging
import shutil
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from shorts_pipeline.config import PipelineSettings
from shorts_pipeline.models import ChatMessage, StreamMetadata
from shorts_pipeline.utils import ensure_ffmpeg_on_path, get_combined_ca_bundle

logger = logging.getLogger(__name__)


@dataclass
class IngestedSlice:
    """Result of ingesting a time-bounded slice from a live stream or VOD."""

    metadata: StreamMetadata
    video_path: Path
    slice_offset_sec: float
    chat_messages: list[ChatMessage]


def _run_cmd(
    cmd: list[str],
    check: bool = True,
    timeout: Optional[int] = None,
) -> subprocess.CompletedProcess[str]:
    logger.debug("Running command: %s", " ".join(cmd))
    return subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        check=check,
        timeout=timeout,
    )


def materialize_cookies(
    cookies_b64: Optional[str],
    workdir: Path,
    cookies_file: Optional[Path] = None,
) -> Optional[Path]:
    """Return a usable Netscape cookies.txt path from b64 secret or local file."""
    if cookies_b64:
        workdir.mkdir(parents=True, exist_ok=True)
        cookies_path = workdir / "cookies.txt"
        raw = base64.b64decode(cookies_b64.strip())
        cookies_path.write_bytes(raw)
        return cookies_path
    if cookies_file and cookies_file.is_file():
        return cookies_file
    return None


def _yt_dlp_base_args(
    cookies_path: Optional[Path],
    cookies_from_browser: Optional[str] = None,
) -> list[str]:
    args = [
        sys.executable,
        "-m",
        "shorts_pipeline.ytdlp_cli",
        "--no-warnings",
        "--no-playlist",
    ]
    if shutil.which("node"):
        args.extend(["--js-runtimes", "node", "--remote-components", "ejs:github"])
    if cookies_path and cookies_path.exists():
        args.extend(["--cookies", str(cookies_path)])
    elif cookies_from_browser:
        args.extend(["--cookies-from-browser", cookies_from_browser.strip()])
    return args


def fetch_stream_metadata(
    url: str,
    cookies_path: Optional[Path] = None,
    cookies_from_browser: Optional[str] = None,
) -> StreamMetadata:
    """Fetch public YouTube stream/VOD metadata without downloading media."""
    cmd = _yt_dlp_base_args(cookies_path, cookies_from_browser) + [
        "--dump-single-json",
        url,
    ]
    proc = _run_cmd(cmd, check=False)
    if proc.returncode != 0:
        raise RuntimeError(
            f"yt-dlp metadata lookup failed ({proc.returncode}): {proc.stderr.strip()}"
        )
    data = json.loads(proc.stdout)
    return StreamMetadata(
        video_id=data["id"],
        url=data.get("webpage_url") or url,
        title=data.get("title") or "Untitled Stream",
        channel=data.get("channel") or data.get("uploader") or "",
        is_live=bool(data.get("is_live")),
        was_live=bool(data.get("was_live")),
        duration_seconds=data.get("duration"),
        live_status=data.get("live_status") or "",
    )


def resolve_stream_media_urls(
    url: str,
    cookies_path: Optional[Path] = None,
    cookies_from_browser: Optional[str] = None,
) -> list[str]:
    """Resolve direct <=720p30 H.264/MP4 CDN URLs once so multi-chunk grabs are fast."""
    cmd = _yt_dlp_base_args(cookies_path, cookies_from_browser) + [
        "-f",
        (
            "best[height<=720][fps<=30][ext=mp4]/"
            "bestvideo[height<=720][fps<=30][vcodec^=avc1]+bestaudio[ext=m4a]/"
            "best[height<=720][ext=mp4]/"
            "bestvideo[height<=720][vcodec^=avc1]+bestaudio[ext=m4a]/"
            "best[height<=1080][ext=mp4]/best[height<=720]/best"
        ),
        "-g",
        url,
    ]
    proc = _run_cmd(cmd, check=False)
    urls = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
    if proc.returncode != 0 or not urls:
        raise RuntimeError(f"Failed to resolve stream URL: {proc.stderr.strip()}")
    return urls


def _resolve_stream_media_url(
    url: str,
    cookies_path: Optional[Path] = None,
    cookies_from_browser: Optional[str] = None,
) -> str:
    return resolve_stream_media_urls(url, cookies_path, cookies_from_browser)[0]


def _parse_live_chat_json(chat_path: Path) -> list[ChatMessage]:
    """Parse yt-dlp .live_chat.json newline-delimited events into ChatMessage."""
    if not chat_path.exists():
        return []
    messages: list[ChatMessage] = []
    for line in chat_path.read_text(encoding="utf-8", errors="ignore").splitlines():
        if not line.strip():
            continue
        try:
            item = json.loads(line)
            action = item.get("replayChatItemAction") or {}
            offset_ms = float(action.get("videoOffsetTimeMsec") or 0.0)
            for sub in action.get("actions", []):
                renderer = (
                    sub.get("addChatItemAction", {})
                    .get("item", {})
                    .get("liveChatTextMessageRenderer")
                )
                if not renderer:
                    continue
                runs = renderer.get("message", {}).get("runs", [])
                text = "".join(r.get("text", "") for r in runs).strip()
                author = renderer.get("authorName", {}).get("simpleText", "")
                if text:
                    messages.append(
                        ChatMessage(
                            timestamp_sec=offset_ms / 1000.0,
                            text=text,
                            author=author,
                        )
                    )
        except Exception:
            continue
    return messages


def _try_fetch_live_chat(
    url: str,
    workdir: Path,
    video_id: str,
    cookies_path: Optional[Path],
) -> list[ChatMessage]:
    """Best-effort live chat replay download with strict timeout (non-fatal)."""
    out_tmpl = str(workdir / f"{video_id}")
    cmd = _yt_dlp_base_args(cookies_path) + [
        "--skip-download",
        "--write-subs",
        "--sub-langs",
        "live_chat",
        "-o",
        out_tmpl,
        url,
    ]
    try:
        proc = _run_cmd(cmd, check=False, timeout=20)
    except subprocess.TimeoutExpired:
        logger.info("Live chat download timed out after 20s; continuing with audio+speech scoring.")
        return []
    if proc.returncode != 0:
        logger.info("Live chat unavailable or skipped: %s", proc.stderr.strip()[:200])
        return []
    chat_file = workdir / f"{video_id}.live_chat.json"
    return _parse_live_chat_json(chat_file)


def ingest_stream_slice(
    settings: PipelineSettings,
    url: str,
    last_offset_sec: float = 0.0,
    meta_override: Optional[StreamMetadata] = None,
    chunk_end_sec: Optional[float] = None,
    cached_media_urls: Optional[list[str]] = None,
) -> IngestedSlice:
    """Download a bounded segment from a public YouTube live stream or VOD."""
    ensure_ffmpeg_on_path()
    settings.workdir.mkdir(parents=True, exist_ok=True)
    is_temp_cookie = bool(settings.yt_cookies_b64)
    cookies_path = materialize_cookies(
        settings.yt_cookies_b64, settings.workdir, settings.yt_cookies_file
    )
    browser = settings.yt_cookies_from_browser

    try:
        meta = meta_override or fetch_stream_metadata(url, cookies_path, browser)
        slice_tag = int(last_offset_sec)
        slice_path = settings.workdir / f"{meta.video_id}_slice_{slice_tag}.mp4"
        for leftover in settings.workdir.glob(f"{meta.video_id}_slice_{slice_tag}.*"):
            leftover.unlink(missing_ok=True)

        offset_sec = 0.0
        ca_bundle = get_combined_ca_bundle()
        if meta.is_live:
            # Capture a bounded live/DVR window directly via yt-dlp/ffmpeg so cloud
            # runners complete quickly within free-tier time limits.
            stream_media_url = _resolve_stream_media_url(url, cookies_path, browser)
            capture_sec = settings.live_capture_seconds
            cmd = [
                "ffmpeg",
                "-y",
                "-loglevel",
                "error",
            ]
            if ca_bundle is not None:
                cmd.extend(["-ca_file", str(ca_bundle)])
            cmd.extend([
                "-reconnect",
                "1",
                "-reconnect_streamed",
                "1",
                "-reconnect_delay_max",
                "5",
                "-rw_timeout",
                "15000000",
                "-i",
                stream_media_url,
                "-t",
                str(capture_sec),
                "-c:v",
                "libx264",
                "-preset",
                "veryfast",
                "-crf",
                "23",
                "-c:a",
                "aac",
                "-b:a",
                "128k",
                str(slice_path),
            ])
            proc = _run_cmd(cmd, check=False, timeout=capture_sec + 120)
            if proc.returncode != 0 or not slice_path.exists():
                raise RuntimeError(f"FFmpeg live capture failed: {proc.stderr.strip()}")
            offset_sec = last_offset_sec
        else:
            # Ended stream / VOD: seek directly on resolved CDN URLs (avoids repeat YT page hits)
            total_dur = meta.duration_seconds or float(settings.slice_duration_seconds)
            start_sec = min(last_offset_sec, max(0.0, total_dur - 30.0))
            default_end = min(total_dur, start_sec + settings.slice_duration_seconds)
            end_sec = min(total_dur, chunk_end_sec) if chunk_end_sec is not None else default_end
            duration_sec = max(15.0, end_sec - start_sec)
            offset_sec = start_sec

            media_urls = cached_media_urls or resolve_stream_media_urls(
                url, cookies_path, browser
            )
            cmd = ["ffmpeg", "-y", "-loglevel", "error"]
            net_opts = [
                "-reconnect",
                "1",
                "-reconnect_streamed",
                "1",
                "-reconnect_delay_max",
                "5",
                "-rw_timeout",
                "15000000",
            ]
            if ca_bundle is not None:
                net_opts.extend(["-ca_file", str(ca_bundle)])

            for media_u in media_urls[:2]:
                cmd.extend(net_opts)
                cmd.extend(["-ss", f"{start_sec:.2f}", "-t", f"{duration_sec:.2f}", "-i", media_u])

            if len(media_urls) >= 2:
                cmd.extend(["-map", "0:v:0", "-map", "1:a:0"])
            cmd.extend([
                "-c:v",
                "copy",
                "-c:a",
                "copy",
                "-avoid_negative_ts",
                "make_zero",
                "-movflags",
                "+faststart",
                str(slice_path),
            ])

            chunk_timeout = max(300, int(duration_sec * 1.5) + 120)
            try:
                proc = _run_cmd(cmd, check=False, timeout=chunk_timeout)
            except subprocess.TimeoutExpired as exc:
                raise RuntimeError(
                    f"Stream chunk download timed out after {chunk_timeout}s. Try a shorter chunk duration."
                ) from exc

            if proc.returncode != 0 or not slice_path.exists():
                raise RuntimeError(
                    f"FFmpeg chunk download failed: {proc.stderr.strip()}"
                )

        chat_messages: list[ChatMessage] = []
        if not (meta.duration_seconds and meta.duration_seconds > 5400 and settings.dry_run):
            chat_messages = _try_fetch_live_chat(
                url, settings.workdir, meta.video_id, cookies_path
            )
        else:
            logger.info(
                "Skipping full live_chat download for long %.1fh VOD during local preview.",
                meta.duration_seconds / 3600.0,
            )
        return IngestedSlice(
            metadata=meta,
            video_path=slice_path,
            slice_offset_sec=offset_sec,
            chat_messages=chat_messages,
        )
    finally:
        if is_temp_cookie and cookies_path and cookies_path.exists():
            cookies_path.unlink()

