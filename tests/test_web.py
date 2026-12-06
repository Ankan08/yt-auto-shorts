"""Tests for the localhost FastAPI web UI, connected accounts, and publishing APIs."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from shorts_pipeline.config import PipelineSettings
from shorts_pipeline.drip import DripItem, DripQueueManager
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
        youtube_client_id=None,
        youtube_client_secret=None,
        youtube_refresh_token=None,
        ig_user_id=None,
        ig_access_token=None,
        supabase_url=None,
        supabase_service_role_key=None,
    )
    app = create_app(
        settings,
        env_path=tmp_path / ".env",
        client_secret_path=tmp_path / "client_secret.json",
    )
    client = TestClient(app)

    home = client.get("/")
    assert home.status_code == 200
    assert "YT Live -> 9:16 Shorts Studio" in home.text

    health = client.get("/api/health")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"

    outputs = client.get("/api/outputs")
    assert outputs.status_code == 200
    assert len(outputs.json()) == 1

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


def test_accounts_connection_and_clip_publish(tmp_path: Path) -> None:
    out_dir = tmp_path / "output"
    clip_dir = out_dir / "vid123"
    clip_dir.mkdir(parents=True)
    mp4 = clip_dir / "01_short_abc.mp4"
    mp4.write_bytes(b"mp4bytes")

    env_file = tmp_path / ".env"
    settings = PipelineSettings(
        output_dir=out_dir,
        workdir=tmp_path / "workdir",
        state_file=tmp_path / "state.json",
        youtube_client_id=None,
        youtube_client_secret=None,
        youtube_refresh_token=None,
        ig_user_id=None,
        ig_access_token=None,
        supabase_url=None,
        supabase_service_role_key=None,
    )
    app = create_app(
        settings,
        env_path=env_file,
        client_secret_path=tmp_path / "client_secret.json",
    )
    client = TestClient(app)

    acc = client.get("/api/accounts").json()
    assert acc["youtube"]["connected"] is False
    assert acc["instagram"]["connected"] is False

    # Connect YouTube manually
    yt_res = client.post(
        "/api/accounts/youtube/manual",
        json={
            "client_id": "cid-12345",
            "client_secret": "csec-12345",
            "refresh_token": "rtok-12345",
            "privacy_status": "public",
        },
    )
    assert yt_res.status_code == 200
    assert client.get("/api/accounts").json()["youtube"]["connected"] is True
    assert "YOUTUBE_REFRESH_TOKEN=rtok-12345" in env_file.read_text(encoding="utf-8")

    # Connect Instagram
    ig_res = client.post(
        "/api/accounts/instagram",
        json={
            "ig_user_id": "1784140000",
            "ig_access_token": "ig-token-12345",
            "supabase_url": "https://demo.supabase.co",
            "supabase_service_role_key": "supa-key-12345",
        },
    )
    assert ig_res.status_code == 200
    assert client.get("/api/accounts").json()["instagram"]["connected"] is True

    # Publish clip to YouTube & Instagram
    with patch("shorts_pipeline.web.upload_youtube_short", return_value="yt_xyz"), \
         patch("shorts_pipeline.web.upload_instagram_reel", return_value="ig_999"):
        pub = client.post(
            "/api/clips/publish",
            json={
                "video_url": "/outputs/vid123/01_short_abc.mp4",
                "clip_id": "abc",
                "hook_title": "Clutch #Shorts",
                "targets": ["youtube", "instagram"],
            },
        )
        assert pub.status_code == 200
        assert pub.json()["youtube_id"] == "yt_xyz"
        assert pub.json()["instagram_id"] == "ig_999"

    # Path traversal blocked
    bad_pub = client.post(
        "/api/clips/publish",
        json={
            "video_url": "/outputs/../.env",
            "clip_id": "abc",
            "targets": ["youtube"],
        },
    )
    assert bad_pub.status_code == 404

    # Disconnect both
    assert client.delete("/api/accounts/youtube").status_code == 200
    assert client.delete("/api/accounts/instagram").status_code == 200
    acc_after = client.get("/api/accounts").json()
    assert acc_after["youtube"]["connected"] is False
    assert acc_after["instagram"]["connected"] is False


def test_drip_queue_enqueue_quota_retry_and_persistence(tmp_path: Path) -> None:
    out_dir = tmp_path / "output"
    clip_dir = out_dir / "vid123"
    clip_dir.mkdir(parents=True)
    mp4_1 = clip_dir / "001_short_a.mp4"
    mp4_2 = clip_dir / "002_short_b.mp4"
    ass_1 = clip_dir / "001_short_a.ass"
    mp4_1.write_bytes(b"clip1")
    mp4_2.write_bytes(b"clip2")
    ass_1.write_text("[Script Info]\n", encoding="utf-8")

    settings = PipelineSettings(
        output_dir=out_dir,
        workdir=tmp_path / "workdir",
        state_file=tmp_path / "state.json",
        youtube_client_id="cid",
        youtube_client_secret="csec",
        youtube_refresh_token="rtok",
        ig_user_id=None,
        ig_access_token=None,
        supabase_url=None,
        supabase_service_role_key=None,
    )

    qfile = tmp_path / "drip_queue.json"
    mgr = DripQueueManager(queue_file=qfile, get_settings=lambda: settings, interval_seconds=5400)
    items = [
        DripItem(
            clip_id="a",
            video_id="vid123",
            file_path=str(mp4_1),
            video_url="/outputs/vid123/001_short_a.mp4",
            hook_title="Clip 1 #Shorts",
        ),
        DripItem(
            clip_id="b",
            video_id="vid123",
            file_path=str(mp4_2),
            video_url="/outputs/vid123/002_short_b.mp4",
            hook_title="Clip 2 #Shorts",
        ),
    ]
    assert mgr.enqueue(items, start_now=False) == 2
    assert mgr.enqueue(items, start_now=False) == 0  # deduplicated
    mgr.state.running = True

    with patch("shorts_pipeline.drip.upload_youtube_short", return_value="yt_1"):
        assert mgr.process_next_once() is True
    summary = mgr.summary()
    assert summary["uploaded_count"] == 1
    assert summary["pending_count"] == 1
    assert summary["next_upload_at"] is not None
    # Auto-delete removes local MP4 and companion .ass after successful upload
    assert not mp4_1.exists()
    assert not ass_1.exists()
    assert mp4_2.exists()

    # Quota exceeded keeps the pending clip queued and file intact instead of deleting
    with patch("shorts_pipeline.drip.upload_youtube_short", side_effect=RuntimeError("quotaExceeded")):
        assert mgr.process_next_once() is True
    assert mgr.summary()["pending_count"] == 1
    assert mp4_2.exists()
    assert "quota" in mgr.summary()["last_message"].lower()

    # Verify HTTP endpoints on create_app including delete & cleanup
    mp4_3 = clip_dir / "003_short_c.mp4"
    mp4_3.write_bytes(b"clip3")
    app = create_app(
        settings,
        env_path=tmp_path / ".env",
        client_secret_path=tmp_path / "client_secret.json",
    )
    client = TestClient(app)
    with patch("shorts_pipeline.drip.upload_youtube_short", return_value="yt_ok"):
        res = client.post(
            "/api/drip/enqueue-existing",
            json={"delete_after_upload": True, "interval_seconds": 5400},
        )
        assert res.status_code == 200
        assert res.json()["running"] is True
        assert res.json()["interval_seconds"] == 5400
        set_res = client.post("/api/drip/settings", json={"interval_seconds": 3600})
        assert set_res.status_code == 200
        assert set_res.json()["interval_seconds"] == 3600
        assert client.post("/api/drip/stop").status_code == 200
        assert client.post("/api/drip/cleanup-uploaded").status_code == 200
        assert client.post("/api/drip/clear").status_code == 200

    del_res = client.delete("/api/clips", params={"video_url": "/outputs/vid123/003_short_c.mp4"})
    assert del_res.status_code == 200
    assert not mp4_3.exists()
    assert client.delete("/api/clips", params={"video_url": "/outputs/../.env"}).status_code == 404
