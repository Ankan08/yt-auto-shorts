"""One-time helper to generate a YouTube OAuth2 refresh token for cloud use.

Run this ONCE on your local machine after downloading `client_secret.json` from
Google Cloud Console (free tier). Copy the printed YOUTUBE_CLIENT_ID,
YOUTUBE_CLIENT_SECRET, and YOUTUBE_REFRESH_TOKEN into your GitHub Repo Secrets.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

from google_auth_oauthlib.flow import InstalledAppFlow

SCOPES = ["https://www.googleapis.com/auth/youtube.upload"]


def main() -> int:
    secret_path = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("client_secret.json")
    if not secret_path.exists():
        print(f"Error: {secret_path} not found. Download OAuth Desktop client JSON from GCP.")
        return 1

    flow = InstalledAppFlow.from_client_secrets_file(str(secret_path), SCOPES)
    creds = flow.run_local_server(port=0, prompt="consent", access_type="offline")

    raw = json.loads(secret_path.read_text(encoding="utf-8"))
    client_info = raw.get("installed") or raw.get("web") or {}

    print("\n=== Add these 3 values to GitHub Actions Secrets ===")
    print(f"YOUTUBE_CLIENT_ID={client_info.get('client_id', '')}")
    print(f"YOUTUBE_CLIENT_SECRET={client_info.get('client_secret', '')}")
    print(f"YOUTUBE_REFRESH_TOKEN={creds.refresh_token}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

