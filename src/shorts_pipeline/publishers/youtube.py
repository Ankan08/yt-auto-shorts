"""YouTube Data API v3 Shorts publisher using headless OAuth2 refresh token."""

from __future__ import annotations

import logging
import time
from pathlib import Path

from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
from googleapiclient.http import MediaFileUpload

from shorts_pipeline.config import PipelineSettings
from shorts_pipeline.models import HighlightCandidate

logger = logging.getLogger(__name__)

YOUTUBE_UPLOAD_SCOPE = "https://www.googleapis.com/auth/youtube.upload"
RETRIABLE_STATUS_CODES = {500, 502, 503, 504}


def upload_youtube_short(
    video_path: Path,
    candidate: HighlightCandidate,
    settings: PipelineSettings,
) -> str:
    """Upload a 9:16 10-15s video to YouTube as a Short and return the video ID."""
    if not settings.youtube_configured:
        raise RuntimeError("YouTube OAuth credentials are not configured.")

    creds = Credentials(
        token=None,
        refresh_token=settings.youtube_refresh_token,
        token_uri="https://oauth2.googleapis.com/token",
        client_id=settings.youtube_client_id,
        client_secret=settings.youtube_client_secret,
        scopes=[YOUTUBE_UPLOAD_SCOPE],
    )
    creds.refresh(Request())

    youtube = build("youtube", "v3", credentials=creds, cache_discovery=False)

    title = candidate.hook_title.strip() or "Live Stream Highlight #Shorts"
    if "#shorts" not in title.lower():
        title = f"{title[:88]} #Shorts".strip()
    title = title[:100]

    description = candidate.description.strip() or "Automated Live Highlight #Shorts"
    if "#shorts" not in description.lower():
        description = f"{description}\n\n#Shorts"

    body = {
        "snippet": {
            "title": title,
            "description": description,
            "tags": candidate.tags or ["shorts", "livestream", "highlights"],
            "categoryId": "24",
        },
        "status": {
            "privacyStatus": settings.youtube_privacy_status,
            "selfDeclaredMadeForKids": False,
        },
    }

    media = MediaFileUpload(
        str(video_path),
        mimetype="video/mp4",
        chunksize=8 * 1024 * 1024,
        resumable=True,
    )
    request = youtube.videos().insert(
        part="snippet,status",
        body=body,
        media_body=media,
    )

    response = None
    retry = 0
    while response is None:
        try:
            _, response = request.next_chunk()
        except HttpError as err:
            if err.resp.status in RETRIABLE_STATUS_CODES and retry < 5:
                retry += 1
                sleep_s = min(60, 2**retry)
                logger.warning(
                    "YouTube upload HTTP %s; retrying in %ss...",
                    err.resp.status,
                    sleep_s,
                )
                time.sleep(sleep_s)
            else:
                raise

    video_id = response["id"]
    logger.info("Published YouTube Short: https://youtube.com/shorts/%s", video_id)
    return video_id

