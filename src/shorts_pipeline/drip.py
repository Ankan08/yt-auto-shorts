"""Persistent 2-hour drip upload scheduler for YouTube Shorts & Instagram Reels."""

from __future__ import annotations

import logging
import os
import tempfile
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Optional

from pydantic import BaseModel, Field

from shorts_pipeline.config import PipelineSettings
from shorts_pipeline.models import HighlightCandidate
from shorts_pipeline.publishers import upload_instagram_reel, upload_youtube_short

logger = logging.getLogger(__name__)


class DripItem(BaseModel):
    """Single Short queued for 2-hour drip publishing."""

    clip_id: str
    video_id: str
    file_path: str
    video_url: str
    hook_title: str
    status: str = "pending"  # pending | uploaded | failed
    youtube_id: Optional[str] = None
    instagram_id: Optional[str] = None
    error: Optional[str] = None
    uploaded_at: Optional[str] = None


class DripQueueState(BaseModel):
    """Persistent state of the auto-upload drip queue."""

    running: bool = False
    interval_seconds: int = 5400
    delete_after_upload: bool = True
    next_upload_at: Optional[str] = None
    last_message: str = "Idle"
    items: list[DripItem] = Field(default_factory=list)


def delete_local_clip_files(clip_path: Path, output_root: Optional[Path] = None) -> bool:
    """Delete a rendered Short MP4, its companion .ass file, and empty parent folder."""
    deleted = False
    if clip_path.is_file():
        clip_path.unlink(missing_ok=True)
        deleted = True
    ass_path = clip_path.with_suffix(".ass")
    if ass_path.is_file():
        ass_path.unlink(missing_ok=True)
    parent = clip_path.parent
    if (
        output_root is not None
        and parent.exists()
        and parent.resolve() != output_root.resolve()
        and not any(parent.iterdir())
    ):
        parent.rmdir()
    return deleted


class DripQueueManager:
    """Thread-safe, JSON-persisted 1-clip-every-2-hours uploader."""

    def __init__(
        self,
        queue_file: Path,
        get_settings: Callable[[], PipelineSettings],
        interval_seconds: int = 5400,
    ) -> None:
        self.queue_file = queue_file
        self._get_settings = get_settings
        self._lock = threading.Lock()
        self._wake_event = threading.Event()
        self.state = self._load(interval_seconds)
        self._thread = threading.Thread(target=self._run_loop, daemon=True)
        self._thread.start()

    def _load(self, default_interval: int) -> DripQueueState:
        if self.queue_file.exists():
            raw = self.queue_file.read_text(encoding="utf-8").strip()
            if raw:
                return DripQueueState.model_validate_json(raw)
        return DripQueueState(interval_seconds=default_interval)

    def _save_locked(self) -> None:
        self.queue_file.parent.mkdir(parents=True, exist_ok=True)
        payload = self.state.model_dump_json(indent=2) + "\n"
        fd, tmp_path = tempfile.mkstemp(
            dir=str(self.queue_file.parent), prefix=".drip_", suffix=".tmp"
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(payload)
            os.replace(tmp_path, self.queue_file)
        finally:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)

    def enqueue(
        self,
        new_items: list[DripItem],
        start_now: bool = True,
        delete_after_upload: Optional[bool] = None,
        interval_seconds: Optional[int] = None,
    ) -> int:
        added = 0
        with self._lock:
            if delete_after_upload is not None:
                self.state.delete_after_upload = delete_after_upload
            if interval_seconds is not None and interval_seconds >= 60:
                self.state.interval_seconds = interval_seconds
            known = {it.file_path for it in self.state.items}
            for item in new_items:
                if item.file_path not in known:
                    self.state.items.append(item)
                    known.add(item.file_path)
                    added += 1
            if start_now and any(it.status == "pending" for it in self.state.items):
                self.state.running = True
                self.state.next_upload_at = datetime.now(timezone.utc).isoformat()
                hrs = self.state.interval_seconds / 3600.0
                self.state.last_message = (
                    f"Queued {added} Short(s). Starting {hrs:g}-hour auto-upload..."
                )
            self._save_locked()
        if start_now:
            self._wake_event.set()
        return added

    def update_settings(
        self,
        delete_after_upload: Optional[bool] = None,
        interval_seconds: Optional[int] = None,
    ) -> None:
        with self._lock:
            if delete_after_upload is not None:
                self.state.delete_after_upload = delete_after_upload
            if interval_seconds is not None and interval_seconds >= 60:
                self.state.interval_seconds = interval_seconds
            self._save_locked()

    def cleanup_uploaded_files(self) -> int:
        """Delete local files for any clips already marked uploaded."""
        removed = 0
        out_root = self._get_settings().output_dir
        with self._lock:
            for it in self.state.items:
                if it.status == "uploaded":
                    if delete_local_clip_files(Path(it.file_path), out_root):
                        removed += 1
            self.state.last_message = f"Deleted {removed} already-uploaded local file(s)."
            self._save_locked()
        return removed

    def stop(self) -> None:
        with self._lock:
            self.state.running = False
            self.state.next_upload_at = None
            self.state.last_message = "Auto-upload paused."
            self._save_locked()
        self._wake_event.set()

    def clear_pending(self) -> None:
        with self._lock:
            self.state.running = False
            self.state.next_upload_at = None
            self.state.items = [it for it in self.state.items if it.status == "uploaded"]
            self.state.last_message = "Cleared pending queue."
            self._save_locked()
        self._wake_event.set()

    def summary(self) -> dict[str, object]:
        with self._lock:
            pending = [it for it in self.state.items if it.status == "pending"]
            uploaded = [it for it in self.state.items if it.status == "uploaded"]
            failed = [it for it in self.state.items if it.status == "failed"]
            return {
                "running": self.state.running,
                "interval_seconds": self.state.interval_seconds,
                "delete_after_upload": self.state.delete_after_upload,
                "next_upload_at": self.state.next_upload_at,
                "last_message": self.state.last_message,
                "pending_count": len(pending),
                "uploaded_count": len(uploaded),
                "failed_count": len(failed),
                "recent_uploaded": [it.model_dump() for it in uploaded[-5:][::-1]],
                "next_item": pending[0].model_dump() if pending else None,
            }

    def process_next_once(self) -> bool:
        """Upload the next pending Short. Returns True if an upload attempt ran."""
        with self._lock:
            if not self.state.running:
                return False
            pending_idx = next(
                (i for i, it in enumerate(self.state.items) if it.status == "pending"),
                None,
            )
            if pending_idx is None:
                self.state.running = False
                self.state.next_upload_at = None
                self.state.last_message = "All queued Shorts uploaded!"
                self._save_locked()
                return False
            item = self.state.items[pending_idx].model_copy()

        cfg = self._get_settings()
        clip_path = Path(item.file_path)
        if not clip_path.is_file():
            with self._lock:
                self.state.items[pending_idx].status = "failed"
                self.state.items[pending_idx].error = "File missing on disk"
                self._save_locked()
            return True

        if not (cfg.youtube_configured or cfg.instagram_configured):
            with self._lock:
                self.state.running = False
                self.state.next_upload_at = None
                self.state.last_message = "Connect YouTube or Instagram first."
                self._save_locked()
            return False

        cand = HighlightCandidate(
            start_sec=0.0,
            end_sec=18.0,
            global_start_sec=0.0,
            global_end_sec=18.0,
            score=1.0,
            hook_title=item.hook_title,
        )

        yt_id: Optional[str] = None
        ig_id: Optional[str] = None
        errs: list[str] = []
        quota_hit = False

        if cfg.youtube_configured:
            try:
                yt_id = upload_youtube_short(clip_path, cand, cfg)
            except Exception as exc:
                msg = str(exc)
                if "quotaExceeded" in msg or "uploadLimitExceeded" in msg:
                    quota_hit = True
                errs.append(f"YouTube: {msg}")

        if cfg.instagram_configured and not quota_hit:
            try:
                ig_id = upload_instagram_reel(clip_path, cand, item.clip_id, cfg)
            except Exception as exc:
                errs.append(f"Instagram: {exc}")

        with self._lock:
            target = self.state.items[pending_idx]
            if quota_hit and not yt_id and not ig_id:
                # Keep item pending so it retries automatically after quota resets
                next_at = datetime.now(timezone.utc) + timedelta(
                    seconds=self.state.interval_seconds
                )
                self.state.next_upload_at = next_at.isoformat()
                self.state.last_message = (
                    f"YouTube daily quota reached; keeping clip queued and retrying in {self.state.interval_seconds // 60}m."
                )
                self._save_locked()
                return True

            target.youtube_id = yt_id
            target.instagram_id = ig_id
            target.error = " | ".join(errs) if errs else None
            all_targets_ok = (
                (not cfg.youtube_configured or bool(yt_id))
                and (not cfg.instagram_configured or bool(ig_id))
            )
            if yt_id or ig_id:
                target.status = "uploaded"
                target.uploaded_at = datetime.now(timezone.utc).isoformat()
                deleted_note = ""
                if self.state.delete_after_upload and all_targets_ok:
                    if delete_local_clip_files(clip_path, cfg.output_dir):
                        deleted_note = " (deleted local file)"
                self.state.last_message = (
                    f"Uploaded {Path(item.file_path).name}"
                    + (f" -> https://youtube.com/shorts/{yt_id}" if yt_id else "")
                    + deleted_note
                )
            else:
                target.status = "failed"
                self.state.last_message = f"Upload failed: {target.error}"

            has_more = any(it.status == "pending" for it in self.state.items)
            if has_more and self.state.running:
                next_at = datetime.now(timezone.utc) + timedelta(
                    seconds=self.state.interval_seconds
                )
                self.state.next_upload_at = next_at.isoformat()
            else:
                self.state.running = False
                self.state.next_upload_at = None
            self._save_locked()
        return True

    def _run_loop(self) -> None:
        while True:
            self._wake_event.clear()
            with self._lock:
                running = self.state.running
                next_iso = self.state.next_upload_at
                interval = self.state.interval_seconds

            if not running:
                self._wake_event.wait(timeout=15.0)
                continue

            wait_sec = 0.0
            if next_iso:
                try:
                    due = datetime.fromisoformat(next_iso)
                    wait_sec = (due - datetime.now(timezone.utc)).total_seconds()
                except ValueError:
                    wait_sec = 0.0

            if wait_sec > 0:
                self._wake_event.wait(timeout=min(wait_sec, 60.0))
                continue

            did_work = self.process_next_once()
            if did_work:
                # Sleep until next_upload_at (handled by next loop iteration)
                self._wake_event.wait(timeout=min(float(interval), 5.0))
            else:
                self._wake_event.wait(timeout=15.0)

