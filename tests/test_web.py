"""Tests for the localhost FastAPI web UI and job API."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from shorts_pipeline.config import PipelineSettings
from shorts_pipeline.models import ClipStatus, PublishedRecord
from shorts_pipeline.web import create_app


def test_localhost_ui_and_job_lifecycle(tmp_path: Path) -> None:
    out_dir = tmp_path / "output"
    clip_dir = out_dir / "vid123"
    clip_dir.mkdir(parents=True)
    mp4 = clip_dir / "01_short_abc.mp4"
    mp4.write_bytes(b"mp4bytes")

    settings = PipelineSettings(
        output_dir=out_dir,
        workdir=tmp_path / "workdir",
        state_file=tmp_path / "state.json",
    )
    app = create_app(settings)
    client = TestClient(app)

    home = client.get("/")
    assert home.status_code == 200
    assert "YT Live -> 9:16 Shorts Batch Cutter" in home.text

    health = client.get("/api/health")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"

    fake_record = PublishedRecord(
        clip_id="abc",
        video_id="vid123",
        global_start_sec=10.0,
        global_end_sec=27.5,
        hook_title="Epic Moment #Shorts",
        status=ClipStatus.RENDERED,
        output_path=str(mp4),
        duration_sec=17.5,
    )

    def _fake_run_once(job_settings, override_url=None, progress_cb=None, clip_ready_cb=None, cancel_event=None):
        if clip_ready_cb:
            clip_ready_cb(fake_record)
        return [fake_record]

    with patch("shorts_pipeline.web.run_once", side_effect=_fake_run_once):
        resp = client.post(
            "/api/jobs",
            json={"url": "https://www.youtube.com/watch?v=vid123", "max_clips": 100},
        )
        assert resp.status_code == 202
        job_id = resp.json()["job_id"]

        # Executor runs quickly in-process; poll until completed
        for _ in range(20):
            poll = client.get(f"/api/jobs/{job_id}")
            assert poll.status_code == 200
            data = poll.json()
            if data["status"] == "completed":
                break

        assert data["status"] == "completed"
        assert len(data["clips"]) == 1
        assert data["clips"][0]["video_url"] == "/outputs/vid123/01_short_abc.mp4"
        assert data["clips"][0]["duration_sec"] == 17.5

        cancel_resp = client.post(f"/api/jobs/{job_id}/cancel")
        assert cancel_resp.status_code == 200

        video_resp = client.get("/outputs/vid123/01_short_abc.mp4")
        assert video_resp.status_code == 200
        assert video_resp.content == b"mp4bytes"

