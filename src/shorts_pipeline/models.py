"""Domain models for the automated Shorts pipeline."""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from typing import Optional

from pydantic import BaseModel, Field


class RenderMode(str, Enum):
    """Supported 9:16 vertical framing strategies."""

    SMART_CROP = "smart_crop"
    BLUR_BG = "blur_bg"
    CENTER_CROP = "center_crop"


class ClipStatus(str, Enum):
    """Lifecycle states for a candidate Short."""

    CANDIDATE = "candidate"
    RENDERED = "rendered"
    PUBLISHED = "published"
    PARTIAL = "partial"
    FAILED = "failed"


class StreamMetadata(BaseModel):
    """Metadata fetched from a public YouTube stream or VOD."""

    video_id: str
    url: str
    title: str
    channel: str = ""
    is_live: bool = False
    was_live: bool = False
    duration_seconds: Optional[float] = None
    live_status: str = ""


class ChatMessage(BaseModel):
    """Normalized live-chat or replay-chat event."""

    timestamp_sec: float
    text: str
    author: str = ""


class TranscriptWord(BaseModel):
    """Word-level timestamp from ASR."""

    word: str
    start: float
    end: float


class TranscriptSegment(BaseModel):
    """Sentence/phrase segment with word timestamps."""

    start: float
    end: float
    text: str
    words: list[TranscriptWord] = Field(default_factory=list)


class HighlightCandidate(BaseModel):
    """Ranked 10-15s highlight candidate within an ingested media slice."""

    start_sec: float
    end_sec: float
    global_start_sec: float
    global_end_sec: float
    score: float
    reason: str = ""
    hook_title: str = ""
    description: str = ""
    tags: list[str] = Field(default_factory=list)
    words: list[TranscriptWord] = Field(default_factory=list)

    @property
    def duration_sec(self) -> float:
        return round(self.end_sec - self.start_sec, 3)


class PublishedRecord(BaseModel):
    """Idempotent record of a processed/published clip."""

    clip_id: str
    video_id: str
    global_start_sec: float
    global_end_sec: float
    hook_title: str
    status: ClipStatus = ClipStatus.CANDIDATE
    output_path: Optional[str] = None
    duration_sec: Optional[float] = None
    youtube_id: Optional[str] = None
    instagram_id: Optional[str] = None
    last_error: Optional[str] = None
    created_at: str = Field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )


class PipelineState(BaseModel):
    """Persistent state stored between stateless cloud runs."""

    active_stream_url: Optional[str] = None
    active_video_id: Optional[str] = None
    stream_started_at: Optional[str] = None
    last_processed_offset_sec: float = 0.0
    last_run_at: Optional[str] = None
    total_runs: int = 0
    published_clips: list[PublishedRecord] = Field(default_factory=list)

