"""Application configuration loaded from environment variables and .env."""

from __future__ import annotations

from pathlib import Path
from typing import Optional

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from shorts_pipeline.models import RenderMode


class PipelineSettings(BaseSettings):
    """Runtime settings for the zero-cost Shorts automation pipeline."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Stream & slicing
    stream_url: str = ""
    slice_duration_seconds: int = Field(default=180, ge=60, le=7200)
    live_capture_seconds: int = Field(default=180, ge=30, le=1800)
    min_clip_seconds: float = Field(default=15.0, ge=5.0, le=55.0)
    max_clip_seconds: float = Field(default=20.0, ge=5.0, le=60.0)
    min_clip_gap_seconds: float = Field(default=45.0, ge=15.0)
    max_clips_per_run: int = Field(default=1, ge=1, le=200)
    render_workers: int = Field(default=2, ge=1, le=4)

    # Rendering (9:16 vertical Shorts/Reels)
    render_mode: RenderMode = RenderMode.SMART_CROP
    output_width: int = 1080
    output_height: int = 1920
    whisper_model: str = "tiny.en"
    enable_captions: bool = True

    # Optional free-tier Gemini API for smarter hook selection & titles
    gemini_api_key: Optional[str] = None

    # YouTube Data API v3
    youtube_client_id: Optional[str] = None
    youtube_client_secret: Optional[str] = None
    youtube_refresh_token: Optional[str] = None
    youtube_privacy_status: str = "public"

    # Instagram Graph API
    ig_user_id: Optional[str] = None
    ig_access_token: Optional[str] = None

    # Free public MP4 hosting for Instagram pull (Supabase Storage free tier)
    supabase_url: Optional[str] = None
    supabase_service_role_key: Optional[str] = None
    supabase_bucket: str = "shorts-temp"

    # Optional YouTube cookies (to avoid bot-check challenges on cloud/long streams)
    yt_cookies_b64: Optional[str] = None
    yt_cookies_file: Optional[Path] = Path("cookies.txt")
    yt_cookies_from_browser: Optional[str] = None

        # Paths & execution flags
    state_file: Path = Path("state/pipeline_state.json")
    workdir: Path = Path("workdir")
    output_dir: Path = Path("output")
    dry_run: bool = False

    @field_validator("max_clip_seconds")
    @classmethod
    def _validate_clip_bounds(cls, v: float, info) -> float:
        min_clip = info.data.get("min_clip_seconds", 10.0)
        if v < min_clip:
            raise ValueError("max_clip_seconds must be >= min_clip_seconds")
        return v

    @property
    def youtube_configured(self) -> bool:
        return bool(
            self.youtube_client_id
            and self.youtube_client_secret
            and self.youtube_refresh_token
        )

    @property
    def instagram_configured(self) -> bool:
        return bool(
            self.ig_user_id
            and self.ig_access_token
            and self.supabase_url
            and self.supabase_service_role_key
        )

