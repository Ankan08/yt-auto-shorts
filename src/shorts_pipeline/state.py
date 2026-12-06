"""Atomic JSON state persistence and clip deduplication."""

from __future__ import annotations

import hashlib
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from shorts_pipeline.models import ClipStatus, PipelineState, PublishedRecord


def compute_clip_id(video_id: str, global_start_sec: float) -> str:
    """Create a deterministic idempotency key snapped to 5-second buckets."""
    bucket = int(round(global_start_sec / 5.0)) * 5
    raw = f"{video_id}:{bucket}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


class StateStore:
    """Thread/process-safe JSON state store committed back to repo or disk."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.state = self._load()

    def _load(self) -> PipelineState:
        if not self.path.exists():
            return PipelineState()
        content = self.path.read_text(encoding="utf-8").strip()
        if not content:
            return PipelineState()
        return PipelineState.model_validate_json(content)

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = self.state.model_dump_json(indent=2)
        fd, tmp_path = tempfile.mkstemp(
            dir=str(self.path.parent), prefix=".state_", suffix=".tmp"
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(payload + "\n")
            os.replace(tmp_path, self.path)
        finally:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)

    def set_active_stream(self, url: str, video_id: str) -> None:
        if self.state.active_video_id != video_id:
            self.state.active_stream_url = url
            self.state.active_video_id = video_id
            self.state.stream_started_at = datetime.now(timezone.utc).isoformat()
            self.state.last_processed_offset_sec = 0.0
        else:
            self.state.active_stream_url = url

    def mark_run(self) -> None:
        self.state.last_run_at = datetime.now(timezone.utc).isoformat()
        self.state.total_runs += 1

    def is_duplicate_or_overlapping(
        self,
        video_id: str,
        global_start_sec: float,
        global_end_sec: float,
        min_gap_sec: float,
    ) -> bool:
        """Prevent re-clipping the same or adjacent moment across 2-hour runs."""
        candidate_id = compute_clip_id(video_id, global_start_sec)
        for rec in self.state.published_clips:
            if rec.video_id != video_id:
                continue
            if rec.clip_id == candidate_id and rec.status == ClipStatus.PUBLISHED:
                return True
            if (
                global_start_sec < rec.global_end_sec + min_gap_sec
                and global_end_sec > rec.global_start_sec - min_gap_sec
            ):
                return True
        return False

    def upsert_record(self, record: PublishedRecord) -> None:
        for idx, existing in enumerate(self.state.published_clips):
            if existing.clip_id == record.clip_id:
                self.state.published_clips[idx] = record
                return
        self.state.published_clips.append(record)

