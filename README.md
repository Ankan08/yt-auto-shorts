# Zero-Cost Automated YouTube Live -> 9:16 Shorts & Reels Pipeline

An automated, **$0/month cloud pipeline** that takes any public YouTube Live stream link, extracts **10–15 second** viral highlights, formats them into **9:16 vertical video (`1080x1920`)** with burned-in captions and `-14 LUFS` audio normalization, and publishes to **YouTube Shorts** and **Instagram Reels** every **2 hours**—even while your phone or PC is completely offline.

---

## Architecture ($0/Month Stack, No Credit Card Required)

| Component | Free Tool / Service | Why |
| :--- | :--- | :--- |
| **Cloud Runner & 2-Hour Cron** | **GitHub Actions** (`cron: 0 */2 * * *`) | Runs Ubuntu in the cloud every 2 hours & on-demand via mobile/web, even when your device is off. |
| **Persistent State** | `state/pipeline_state.json` (Git-backed) | Remembers active stream URL, processed timestamps, and published clip hashes across runs. |
| **Ingestion** | `yt-dlp` + `ffmpeg` | Captures bounded stream slices + YouTube Live Chat without downloading huge multi-GB files. |
| **Highlight AI ($0)** | Audio RMS + Live Chat Velocity + `faster-whisper` (`tiny.en` CPU) + optional **Gemini 2.5 Flash Free Tier** | Finds peak excitement moments and snaps boundaries cleanly to 10–15s speech segments. |
| **9:16 Video Renderer** | `ffmpeg` + OpenCV Haar face tracking | Smart face crop (auto-fallback to blurred 9:16 canvas for gaming/wide scenes) + `.ass` captions. |
| **Instagram Temp Video Host** | **Supabase Storage Free Tier** (1 GB, no card) | Gives Meta Graph API a temporary public HTTPS URL to pull the MP4, then deletes it immediately after publishing. |

> **Note on Oracle Cloud Always Free:** A `Dockerfile` is also included if you want to run continuously on an Oracle Cloud Always Free ARM VM (`4 OCPU / 24 GB RAM`).

---

## Important Platform Rules (Read First)

1. **YouTube Upload Quota & Privacy Lock:**
   * New Google Cloud projects get `10,000` YouTube Data API units/day (`1,600` units per upload = **max 6 Shorts/day**). Request a free quota increase in Google Cloud Console if you want 12/day.
   * Unverified OAuth apps using `youtube.upload` have uploaded Shorts locked to `Private` until you submit your GCP app for YouTube API audit (or use it in testing mode for personal testing).
2. **Instagram Business/Creator Requirement:**
   * Instagram Graph API only works with an **Instagram Professional (Business or Creator)** account linked to a **Facebook Page**.
3. **YouTube Bot-Check on Cloud IPs:**
   * Occasionally YouTube blocks datacenter IPs from downloading streams via `yt-dlp`. If that happens, export your browser `cookies.txt`, base64-encode it, and save it as the `YT_COOKIES_B64` GitHub Secret.

---

## Step-by-Step Setup (Free)

### 1. Push This Repo to GitHub
Create a GitHub repository and push this folder:
```bash
git init
git add .
git commit -m "feat: initial zero-cost shorts pipeline"
git branch -M main
git remote add origin https://github.com/<YOUR_USER>/<YOUR_REPO>.git
git push -u origin main
```
*(A **public** repo gets unlimited free GitHub Actions minutes; a **private** repo gets **2,000 free minutes/month**.)*

### 2. Set Up YouTube Shorts Upload (`$0`)
1. Go to [Google Cloud Console](https://console.cloud.google.com/) -> Create a free project -> Enable **YouTube Data API v3**.
2. Configure **OAuth Consent Screen** -> Add your Google account as a Test User -> Create **OAuth Client ID (Desktop App)** and download `client_secret.json`.
3. Run the one-time auth script locally (needs Python 3.11+):
   ```bash
   pip install google-auth-oauthlib
   python scripts/auth_youtube.py client_secret.json
   ```
4. Add the printed `YOUTUBE_CLIENT_ID`, `YOUTUBE_CLIENT_SECRET`, and `YOUTUBE_REFRESH_TOKEN` to **GitHub Repo -> Settings -> Secrets and variables -> Actions**.

### 3. Set Up Instagram Reels Upload (`$0`, Optional)
1. Create a free project on [Supabase](https://supabase.com/) (no credit card needed) -> **Storage** -> Create a **Public** bucket named `shorts-temp`.
2. Add GitHub Secrets:
   * `SUPABASE_URL` (e.g. `https://xyz.supabase.co`)
   * `SUPABASE_SERVICE_ROLE_KEY`
3. From Meta for Developers (with an IG Professional account linked to a FB Page), generate a long-lived token with `instagram_content_publish` & `pages_read_engagement`, and add GitHub Secrets:
   * `IG_USER_ID`
   * `IG_ACCESS_TOKEN`

### 4. Optional Free AI Title/Hook Boost (`$0`)
* Get a free API key from [Google AI Studio](https://aistudio.google.com/) and add `GEMINI_API_KEY` to GitHub Secrets. (If omitted, the pipeline automatically uses local transcript titles.)

---

## How to Use (Even From Your Phone Before Going Offline)

1. Copy any public YouTube Live stream link (e.g. `https://www.youtube.com/watch?v=...`).
2. Open your repo on GitHub (web or GitHub Mobile app) -> **Actions** -> **Automated 2-Hour Shorts Pipeline** -> **Run workflow**.
3. Paste the YouTube link into `stream_url` and tap **Run workflow**.
4. **Turn off your PC/phone.** GitHub's cloud servers will:
   * Extract a 10–15s highlight right away, format it to `1080x1920` (9:16) with captions, and upload to YouTube Shorts + Instagram Reels.
   * Automatically wake up **every 2 hours** (`0 */2 * * *`), capture the newest segment, extract a fresh non-overlapping 10–15s highlight, and publish it.
5. When you want to stop monitoring that streamer, run the workflow with `stop_stream: true` (or paste a new `stream_url`).

