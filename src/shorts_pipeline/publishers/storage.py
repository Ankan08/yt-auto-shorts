"""Free temporary public HTTPS video hosting via Supabase Storage (for Instagram pull)."""

from __future__ import annotations

import logging
from pathlib import Path

import requests

logger = logging.getLogger(__name__)


class SupabaseTempStorage:
    """Uploads short clips to a public Supabase Storage bucket and cleans them up."""

    def __init__(self, supabase_url: str, service_role_key: str, bucket: str) -> None:
        self.base_url = supabase_url.rstrip("/")
        self.service_role_key = service_role_key
        self.bucket = bucket

    @property
    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self.service_role_key}",
            "apikey": self.service_role_key,
        }

    def upload_public(self, file_path: Path, object_key: str) -> str:
        """Upload MP4 and return its public HTTPS URL for Instagram Graph API."""
        upload_url = f"{self.base_url}/storage/v1/object/{self.bucket}/{object_key}"
        headers = {
            **self._headers,
            "Content-Type": "video/mp4",
            "x-upsert": "true",
        }
        with file_path.open("rb") as fh:
            resp = requests.post(upload_url, headers=headers, data=fh, timeout=120)
        if resp.status_code not in (200, 201):
            raise RuntimeError(
                f"Supabase upload failed ({resp.status_code}): {resp.text}"
            )
        public_url = (
            f"{self.base_url}/storage/v1/object/public/{self.bucket}/{object_key}"
        )
        logger.info("Uploaded temp Reel asset to %s", public_url)
        return public_url

    def delete(self, object_key: str) -> None:
        """Delete temporary MP4 after Instagram publishes to keep free quota near zero."""
        delete_url = f"{self.base_url}/storage/v1/object/{self.bucket}/{object_key}"
        resp = requests.delete(delete_url, headers=self._headers, timeout=30)
        if resp.status_code not in (200, 204, 404):
            logger.warning(
                "Failed to cleanup Supabase object %s (%s): %s",
                object_key,
                resp.status_code,
                resp.text,
            )

