"""Instagram Graph API Reels publisher using temporary public HTTPS video URL."""

from __future__ import annotations

import logging
import time
from pathlib import Path

import requests

from shorts_pipeline.config import PipelineSettings
from shorts_pipeline.models import HighlightCandidate
from shorts_pipeline.publishers.storage import SupabaseTempStorage

logger = logging.getLogger(__name__)

GRAPH_API_BASE = "https://graph.facebook.com/v21.0"


def upload_instagram_reel(
    video_path: Path,
    candidate: HighlightCandidate,
    clip_id: str,
    settings: PipelineSettings,
) -> str:
    """Publish a 9:16 10-15s video as an Instagram Reel and return the media ID."""
    if not settings.instagram_configured:
        raise RuntimeError(
            "Instagram Graph API or Supabase temp storage is not configured."
        )

    storage = SupabaseTempStorage(
        supabase_url=settings.supabase_url or "",
        service_role_key=settings.supabase_service_role_key or "",
        bucket=settings.supabase_bucket,
    )
    object_key = f"{clip_id}.mp4"
    public_url = storage.upload_public(video_path, object_key)

    try:
        tags_str = " ".join(f"#{t.lstrip('#')}" for t in (candidate.tags or ["reels", "shorts"]))
        caption = f"{candidate.hook_title}\n\n{candidate.description}\n{tags_str}".strip()[:2200]

        create_url = f"{GRAPH_API_BASE}/{settings.ig_user_id}/media"
        create_resp = requests.post(
            create_url,
            data={
                "media_type": "REELS",
                "video_url": public_url,
                "caption": caption,
                "share_to_feed": "true",
                "access_token": settings.ig_access_token,
            },
            timeout=60,
        )
        create_resp.raise_for_status()
        creation_id = create_resp.json()["id"]

        # Poll container processing status before publishing
        status_url = f"{GRAPH_API_BASE}/{creation_id}"
        for _ in range(36):  # up to 180 seconds
            time.sleep(5)
            poll = requests.get(
                status_url,
                params={
                    "fields": "status_code,status",
                    "access_token": settings.ig_access_token,
                },
                timeout=30,
            )
            poll.raise_for_status()
            payload = poll.json()
            code = payload.get("status_code")
            if code == "FINISHED":
                break
            if code in ("ERROR", "EXPIRED"):
                raise RuntimeError(f"Instagram container failed: {payload}")
        else:
            raise TimeoutError("Timed out waiting for Instagram Reel container processing.")

        publish_url = f"{GRAPH_API_BASE}/{settings.ig_user_id}/media_publish"
        pub_resp = requests.post(
            publish_url,
            data={
                "creation_id": creation_id,
                "access_token": settings.ig_access_token,
            },
            timeout=60,
        )
        pub_resp.raise_for_status()
        media_id = pub_resp.json()["id"]
        logger.info("Published Instagram Reel media_id=%s", media_id)
        return media_id
    finally:
        storage.delete(object_key)

