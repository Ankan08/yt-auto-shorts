"""Unit tests for the automated zero-cost Shorts pipeline."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from shorts_pipeline.config import PipelineSettings
from shorts_pipeline.highlights import (
    compute_chat_scores_per_second,
    snap_window_to_bounds,
)
from shorts_pipeline.models import (
    ChatMessage,
    ClipStatus,
    HighlightCandidate,
    PublishedRecord,
    RenderMode,
    StreamMetadata,
    TranscriptSegment,
    TranscriptWord,
)
from shorts_pipeline.pipeline import _build_chunk_windows, run_once
from shorts_pipeline.publishers.instagram import upload_instagram_reel
from shorts_pipeline.renderer import (
    build_video_filtergraph,
    detect_subject_center_x,
    write_ass_captions,
)
from shorts_pipeline.state import StateStore, compute_clip_id


def test_settings_clip_bounds_validation() -> None:
    s = PipelineSettings()
    assert s.min_clip_seconds == 15.0
    assert s.max_clip_seconds == 20.0
    assert s.output_width == 1080
    assert s.output_height == 1920

    s_batch = PipelineSettings(max_clips_per_run=100)
    assert s_batch.max_clips_per_run == 100

    with pytest.raises(ValueError):
        PipelineSettings(min_clip_seconds=21.0, max_clip_seconds=18.0)


def test_state_store_dedup_and_persistence(tmp_path: Path) -> None:
    state_file = tmp_path / "state.json"
    store = StateStore(state_file)
    store.set_active_stream("https://youtube.com/watch?v=abc123", "abc123")

    clip_id = compute_clip_id("abc123", 122.0)
    assert clip_id == compute_clip_id("abc123", 121.0)

    store.upsert_record(
        PublishedRecord(
            clip_id=clip_id,
            video_id="abc123",
            global_start_sec=120.0,
            global_end_sec=134.0,
            hook_title="Clutch play #Shorts",
            status=ClipStatus.PUBLISHED,
        )
    )
    store.save()

    reloaded = StateStore(state_file)
    assert reloaded.state.active_video_id == "abc123"
    assert reloaded.is_duplicate_or_overlapping("abc123", 125.0, 138.0, min_gap_sec=90.0)
    assert not reloaded.is_duplicate_or_overlapping("abc123", 300.0, 314.0, min_gap_sec=90.0)


def test_snap_window_strictly_between_15_and_20_seconds() -> None:
    segments = [
        TranscriptSegment(start=10.0, end=14.0, text="Look at that!"),
        TranscriptSegment(start=14.2, end=27.5, text="Unbelievable clutch play."),
        TranscriptSegment(start=28.0, end=33.0, text="Chat is going wild."),
    ]
    for peak in [1.0, 15.0, 26.0, 58.0]:
        start, end = snap_window_to_bounds(
            peak_sec=peak,
            total_duration=60.0,
            segments=segments,
            min_sec=15.0,
            max_sec=20.0,
        )
        dur = end - start
        assert 15.0 <= dur <= 20.0
        assert 0.0 <= start < end <= 60.0


def test_five_hour_stream_chunks_and_incremental_callbacks(tmp_path: Path) -> None:
    meta = StreamMetadata(
        video_id="fivehour",
        url="https://www.youtube.com/watch?v=fivehour",
        title="5 Hour Stream",
        is_live=False,
        duration_seconds=18000.0,
    )
    settings = PipelineSettings(
        slice_duration_seconds=600,
        max_clips_per_run=100,
        render_workers=2,
        dry_run=True,
        workdir=tmp_path / "workdir",
        output_dir=tmp_path / "output",
        state_file=tmp_path / "state.json",
    )
    windows = _build_chunk_windows(meta, settings, 0.0)
    assert len(windows) == 30
    assert windows[0] == (0.0, 600.0)
    assert windows[-1] == (17400.0, 18000.0)

    # Verify incremental clip_ready_cb fires one by one and temporary slices clean up
    short_meta = meta.model_copy(update={"duration_seconds": 120.0})
    slice_file = tmp_path / "workdir" / "fivehour_slice_0.mp4"
    slice_file.parent.mkdir(parents=True, exist_ok=True)
    slice_file.write_bytes(b"slice")

    cands = [
        HighlightCandidate(
            start_sec=float(i * 25),
            end_sec=float(i * 25 + 17),
            global_start_sec=float(i * 25),
            global_end_sec=float(i * 25 + 17),
            score=float(10 - i),
            hook_title=f"Clip {i + 1}",
        )
        for i in range(4)
    ]

    emitted: list[str] = []
    with patch("shorts_pipeline.pipeline.fetch_stream_metadata", return_value=short_meta), \
         patch("shorts_pipeline.pipeline.resolve_stream_media_urls", return_value=["https://cdn.example/v.mp4"]), \
         patch("shorts_pipeline.pipeline.ingest_stream_slice") as mock_ingest, \
         patch("shorts_pipeline.pipeline.probe_duration_seconds", return_value=120.0), \
         patch("shorts_pipeline.pipeline.rank_highlights", return_value=cands), \
         patch("shorts_pipeline.pipeline.render_vertical_short") as mock_render:
        from shorts_pipeline.ingest import IngestedSlice

        mock_ingest.return_value = IngestedSlice(
            metadata=short_meta,
            video_path=slice_file,
            slice_offset_sec=0.0,
            chat_messages=[],
        )
        mock_render.side_effect = lambda source_video, candidate, output_path, settings: output_path

        recs = run_once(
            settings.model_copy(update={"max_clips_per_run": 4}),
            override_url=short_meta.url,
            clip_ready_cb=lambda r: emitted.append(r.clip_id),
        )
        assert len(recs) == 4
        assert len(emitted) == 4
        assert not slice_file.exists()


def test_chat_spike_scoring() -> None:
    msgs = [
        ChatMessage(timestamp_sec=105.2, text="LUL insane clutch!!"),
        ChatMessage(timestamp_sec=105.8, text="OMG no way"),
        ChatMessage(timestamp_sec=112.0, text="hello"),
    ]
    scores = compute_chat_scores_per_second(msgs, slice_offset_sec=100.0, total_seconds=20)
    assert scores[5] > scores[12]
    assert scores[5] >= 4.0


def test_renderer_filtergraph_modes(tmp_path: Path) -> None:
    ass_file = tmp_path / "captions.ass"
    write_ass_captions(
        [
            TranscriptWord(word="No", start=0.0, end=0.3),
            TranscriptWord(word="way", start=0.3, end=0.7),
            TranscriptWord(word="bro!", start=0.7, end=1.2),
        ],
        ass_file,
    )
    assert "Dialogue: 0,0:00:00.00,0:00:01.20" in ass_file.read_text(encoding="utf-8")

    # smart_crop with face falls back cleanly and includes crop + scale + ass
    vf_face = build_video_filtergraph(1920, 1080, 1080, 1920, RenderMode.SMART_CROP, 0.7, ass_file)
    assert "crop=608:1080:" in vf_face
    assert "scale=1080:1920" in vf_face
    assert "ass=" in vf_face

    # smart_crop without detected face falls back to blur_bg
    vf_no_face = build_video_filtergraph(1920, 1080, 1080, 1920, RenderMode.SMART_CROP, None, ass_file)
    assert "boxblur=" in vf_no_face
    assert "[vout]" in vf_no_face

    # detect_subject_center_x must handle missing file or OpenCV 5.x without raising
    assert detect_subject_center_x(tmp_path / "missing.mp4", 0.0, 5.0) is None


def test_instagram_upload_cleans_up_temp_storage_on_failure(tmp_path: Path) -> None:
    mp4 = tmp_path / "clip.mp4"
    mp4.write_bytes(b"fake-mp4")

    settings = PipelineSettings(
        ig_user_id="178414000000",
        ig_access_token="ig-token",
        supabase_url="https://demo.supabase.co",
        supabase_service_role_key="service-key",
    )
    cand = HighlightCandidate(
        start_sec=0.0,
        end_sec=12.0,
        global_start_sec=100.0,
        global_end_sec=112.0,
        score=2.5,
        hook_title="Test #Shorts",
    )

    with patch(
        "shorts_pipeline.publishers.instagram.SupabaseTempStorage.upload_public",
        return_value="https://demo.supabase.co/storage/v1/object/public/shorts-temp/clip123.mp4",
    ) as mock_upload, patch(
        "shorts_pipeline.publishers.instagram.SupabaseTempStorage.delete"
    ) as mock_storage_del, patch(
        "shorts_pipeline.publishers.instagram.requests.post"
    ) as mock_ig_post:

        mock_ig_post.side_effect = RuntimeError("Meta API error")

        with pytest.raises(RuntimeError, match="Meta API error"):
            upload_instagram_reel(mp4, cand, "clip123", settings)

        # Crucially, temporary public video must always be deleted
        mock_upload.assert_called_once()
        mock_storage_del.assert_called_once_with("clip123.mp4")

