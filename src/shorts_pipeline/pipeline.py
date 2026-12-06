"""End-to-end orchestration for single-run cloud cron & multi-chunk 100-clip batching."""

from __future__ import annotations

import logging
import math
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Callable, Optional

from shorts_pipeline.config import PipelineSettings
from shorts_pipeline.highlights import probe_duration_seconds, rank_highlights
from shorts_pipeline.ingest import (
    fetch_stream_metadata,
    ingest_stream_slice,
    materialize_cookies,
    resolve_stream_media_urls,
)
from shorts_pipeline.models import ClipStatus, HighlightCandidate, PublishedRecord, StreamMetadata
from shorts_pipeline.publishers import upload_instagram_reel, upload_youtube_short
from shorts_pipeline.renderer import render_vertical_short
from shorts_pipeline.state import StateStore, compute_clip_id
from shorts_pipeline.utils import ensure_ffmpeg_on_path

logger = logging.getLogger(__name__)
ProgressCallback = Callable[[str, str], None]
ClipReadyCallback = Callable[[PublishedRecord], None]


def set_stream(settings: PipelineSettings, url: str) -> None:
    """Register a public YouTube live stream URL in persistent state."""
    ensure_ffmpeg_on_path()
    store = StateStore(settings.state_file)
    is_temp_cookie = bool(settings.yt_cookies_b64)
    cookies = materialize_cookies(
        settings.yt_cookies_b64, settings.workdir, settings.yt_cookies_file
    )
    try:
        meta = fetch_stream_metadata(url, cookies, settings.yt_cookies_from_browser)
    finally:
        if is_temp_cookie and cookies and cookies.exists():
            cookies.unlink()

    store.set_active_stream(url=meta.url, video_id=meta.video_id)
    store.save()
    logger.info(
        "Registered active stream: %s (%s, is_live=%s)",
        meta.title,
        meta.video_id,
        meta.is_live,
    )


def clear_stream(settings: PipelineSettings) -> None:
    """Clear the active stream URL so scheduled 2-hour runs stay idle."""
    store = StateStore(settings.state_file)
    store.state.active_stream_url = None
    store.state.active_video_id = None
    store.state.last_processed_offset_sec = 0.0
    store.save()
    logger.info("Cleared active stream URL.")


def _build_chunk_windows(
    meta: StreamMetadata,
    settings: PipelineSettings,
    start_offset_sec: float,
) -> list[tuple[float, Optional[float]]]:
    """Plan rolling [start, end] chunks across the stream for multi-clip extraction."""
    if meta.is_live:
        # Live stream: capture rolling live chunks until target clips or stream ends
        max_live_chunks = max(1, math.ceil(settings.max_clips_per_run / 3))
        return [(float(i * settings.live_capture_seconds), None) for i in range(max_live_chunks)]

    total_dur = meta.duration_seconds or float(settings.slice_duration_seconds)
    # Single-clip cloud cron processes one slice per run and advances offset
    if not settings.dry_run and settings.max_clips_per_run <= 2:
        end = min(total_dur, start_offset_sec + settings.slice_duration_seconds)
        return [(start_offset_sec, end)]

    # Multi-clip batch (e.g. 100 clips from a 5h VOD): scan across the entire video
    chunk_len = float(settings.slice_duration_seconds)
    windows: list[tuple[float, Optional[float]]] = []
    pos = start_offset_sec
    while pos < total_dur - 15.0:
        end = min(total_dur, pos + chunk_len)
        windows.append((pos, end))
        pos = end
    return windows or [(0.0, total_dur)]


def _process_single_candidate(
    source_video: Path,
    cand: HighlightCandidate,
    clip_index: int,
    meta: StreamMetadata,
    settings: PipelineSettings,
) -> tuple[PublishedRecord, Path]:
    """Render one 9:16 Short and optionally upload to YouTube & Instagram."""
    clip_id = compute_clip_id(meta.video_id, cand.global_start_sec)
    if settings.dry_run:
        short_path = (
            settings.output_dir
            / meta.video_id
            / f"{clip_index:03d}_short_{clip_id}.mp4"
        )
    else:
        short_path = settings.workdir / f"short_{clip_id}.mp4"

    render_vertical_short(
        source_video=source_video,
        candidate=cand,
        output_path=short_path,
        settings=settings,
    )

    record = PublishedRecord(
        clip_id=clip_id,
        video_id=meta.video_id,
        global_start_sec=cand.global_start_sec,
        global_end_sec=cand.global_end_sec,
        hook_title=cand.hook_title,
        status=ClipStatus.RENDERED,
        output_path=str(short_path) if settings.dry_run else None,
        duration_sec=cand.duration_sec,
    )

    if settings.dry_run:
        return record, short_path

    errors: list[str] = []
    if settings.youtube_configured:
        try:
            record.youtube_id = upload_youtube_short(short_path, cand, settings)
        except Exception as exc:
            logger.exception("YouTube Short upload failed")
            errors.append(f"youtube: {exc}")
    else:
        logger.warning("Skipping YouTube upload (credentials not set).")

    if settings.instagram_configured:
        try:
            record.instagram_id = upload_instagram_reel(
                short_path, cand, clip_id, settings
            )
        except Exception as exc:
            logger.exception("Instagram Reel upload failed")
            errors.append(f"instagram: {exc}")
    else:
        logger.warning("Skipping Instagram upload (credentials/Supabase not set).")

    if record.youtube_id and record.instagram_id:
        record.status = ClipStatus.PUBLISHED
    elif record.youtube_id or record.instagram_id:
        record.status = ClipStatus.PARTIAL if errors else ClipStatus.PUBLISHED
    elif errors:
        record.status = ClipStatus.FAILED

    if errors:
        record.last_error = " | ".join(errors)

    return record, short_path


def run_once(
    settings: PipelineSettings,
    override_url: Optional[str] = None,
    progress_cb: Optional[ProgressCallback] = None,
    clip_ready_cb: Optional[ClipReadyCallback] = None,
    cancel_event: Optional[threading.Event] = None,
) -> list[PublishedRecord]:
    """Ingest chunk-by-chunk, score highlights, and render/publish clips simultaneously."""
    def _notify(stage: str, message: str) -> None:
        logger.info("[%s] %s", stage, message)
        if progress_cb is not None:
            progress_cb(stage, message)

    def _cancelled() -> bool:
        return bool(cancel_event is not None and cancel_event.is_set())

    ensure_ffmpeg_on_path()
    store = StateStore(settings.state_file)
    target_url = (
        (override_url or "").strip()
        or settings.stream_url.strip()
        or (store.state.active_stream_url or "").strip()
    )
    if not target_url:
        logger.info("No active stream URL configured; skipping this scheduled run.")
        return []

    _notify("ingesting", "Fetching stream metadata...")
    is_temp_cookie = bool(settings.yt_cookies_b64)
    cookies = materialize_cookies(
        settings.yt_cookies_b64, settings.workdir, settings.yt_cookies_file
    )
    browser = settings.yt_cookies_from_browser
    cached_media_urls: Optional[list[str]] = None
    try:
        meta = fetch_stream_metadata(target_url, cookies, browser)
        if not meta.is_live:
            cached_media_urls = resolve_stream_media_urls(target_url, cookies, browser)
    finally:
        if is_temp_cookie and cookies and cookies.exists():
            cookies.unlink()

    store.set_active_stream(meta.url, meta.video_id)
    store.mark_run()

    start_offset = 0.0 if settings.dry_run else store.state.last_processed_offset_sec
    chunk_windows = _build_chunk_windows(meta, settings, start_offset)
    total_chunks = len(chunk_windows)

    results: list[PublishedRecord] = []
    seen_clip_ids: set[str] = set()
    next_clip_num = 1

    for chunk_idx, (chunk_start, chunk_end) in enumerate(chunk_windows):
        if _cancelled() or len(results) >= settings.max_clips_per_run:
            break

        # Refresh live status after first live chunk
        if meta.is_live and chunk_idx > 0:
            cookies = materialize_cookies(settings.yt_cookies_b64, settings.workdir)
            try:
                meta = fetch_stream_metadata(target_url, cookies)
            finally:
                if cookies and cookies.exists():
                    cookies.unlink()
            if not meta.is_live:
                _notify("completed", "Live stream ended; finished clipping.")
                break

        remaining_clips = settings.max_clips_per_run - len(results)
        remaining_chunks = max(1, total_chunks - chunk_idx)
        chunk_target = min(
            remaining_clips,
            max(1, math.ceil(remaining_clips / remaining_chunks)),
        )

        chunk_label = (
            f"chunk {chunk_idx + 1}/{total_chunks} "
            f"({int(chunk_start // 60)}m-{int((chunk_end or chunk_start + settings.live_capture_seconds) // 60)}m)"
        )
        _notify(
            "ingesting",
            f"Downloading {chunk_label} ({len(results)}/{settings.max_clips_per_run} clips ready)...",
        )

        try:
            ingested = ingest_stream_slice(
                settings=settings,
                url=target_url,
                last_offset_sec=chunk_start,
                meta_override=meta,
                chunk_end_sec=chunk_end,
                cached_media_urls=cached_media_urls,
            )
        except Exception as exc:
            if not meta.is_live and cached_media_urls is not None:
                logger.warning("Chunk download failed (%s); refreshing stream URLs once...", exc)
                is_temp_cookie = bool(settings.yt_cookies_b64)
                cookies = materialize_cookies(
                    settings.yt_cookies_b64, settings.workdir, settings.yt_cookies_file
                )
                try:
                    cached_media_urls = resolve_stream_media_urls(target_url, cookies, browser)
                finally:
                    if is_temp_cookie and cookies and cookies.exists():
                        cookies.unlink()
                ingested = ingest_stream_slice(
                    settings=settings,
                    url=target_url,
                    last_offset_sec=chunk_start,
                    meta_override=meta,
                    chunk_end_sec=chunk_end,
                    cached_media_urls=cached_media_urls,
                )
            else:
                raise

        try:
            slice_dur = probe_duration_seconds(ingested.video_path)
            if not meta.is_live:
                store.state.last_processed_offset_sec = round(
                    ingested.slice_offset_sec + slice_dur, 2
                )

            if _cancelled():
                break

            _notify(
                "scoring",
                f"Scoring highlights in {chunk_label} ({len(results)}/{settings.max_clips_per_run} clips ready)...",
            )
            candidates = rank_highlights(
                video_path=ingested.video_path,
                meta=meta,
                slice_offset_sec=ingested.slice_offset_sec,
                chat_messages=ingested.chat_messages,
                settings=settings,
                max_candidates=min(25, max(chunk_target + 4, 8)),
            )

            batch: list[tuple[HighlightCandidate, int]] = []
            for cand in candidates:
                if len(batch) >= chunk_target:
                    break
                cid = compute_clip_id(meta.video_id, cand.global_start_sec)
                if cid in seen_clip_ids:
                    continue
                if not settings.dry_run and store.is_duplicate_or_overlapping(
                    video_id=meta.video_id,
                    global_start_sec=cand.global_start_sec,
                    global_end_sec=cand.global_end_sec,
                    min_gap_sec=settings.min_clip_gap_seconds,
                ):
                    continue
                seen_clip_ids.add(cid)
                batch.append((cand, next_clip_num))
                next_clip_num += 1

            if not batch:
                continue

            _notify(
                "rendering",
                f"Rendering {len(batch)} Shorts simultaneously from {chunk_label} "
                f"({len(results)}/{settings.max_clips_per_run} ready)...",
            )

            with ThreadPoolExecutor(max_workers=settings.render_workers) as pool:
                futures = [
                    pool.submit(
                        _process_single_candidate,
                        ingested.video_path,
                        cand,
                        clip_num,
                        meta,
                        settings,
                    )
                    for cand, clip_num in batch
                ]
                for fut in as_completed(futures):
                    record, short_path = fut.result()
                    results.append(record)
                    if not settings.dry_run:
                        store.upsert_record(record)
                        if short_path.exists():
                            short_path.unlink()
                    if clip_ready_cb is not None:
                        clip_ready_cb(record)
                    _notify(
                        "rendering",
                        f"Clip {len(results)}/{settings.max_clips_per_run} ready: {record.hook_title}",
                    )
        finally:
            # Free disk space immediately before moving to next 10-minute chunk
            if ingested.video_path.exists():
                ingested.video_path.unlink(missing_ok=True)

    if not settings.dry_run:
        store.save()
    return results
