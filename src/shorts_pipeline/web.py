"""Localhost web UI and job API for multi-chunk 15-20s Shorts generation & publishing."""

from __future__ import annotations

import json
import logging
import shutil
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal, Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, field_validator

from shorts_pipeline.config import PipelineSettings
from shorts_pipeline.drip import DripItem, DripQueueManager, delete_local_clip_files
from shorts_pipeline.env_store import update_env_file
from shorts_pipeline.models import HighlightCandidate, PublishedRecord, RenderMode
from shorts_pipeline.pipeline import run_once
from shorts_pipeline.publishers import upload_instagram_reel, upload_youtube_short
from shorts_pipeline.utils import ensure_ffmpeg_on_path

logger = logging.getLogger(__name__)

YOUTUBE_UPLOAD_SCOPE = "https://www.googleapis.com/auth/youtube.upload"


class CreateJobRequest(BaseModel):
    """Payload submitted from the localhost Shorts generator form."""

    url: str = Field(..., min_length=10)
    max_clips: int = Field(default=100, ge=1, le=200)
    min_clip_seconds: float = Field(default=15.0, ge=5.0, le=55.0)
    max_clip_seconds: float = Field(default=20.0, ge=5.0, le=60.0)
    render_mode: RenderMode = RenderMode.SMART_CROP
    enable_captions: bool = True
    slice_duration_seconds: int = Field(default=180, ge=60, le=1800)
    render_workers: int = Field(default=2, ge=1, le=4)
    publish_mode: Literal["preview_only", "auto_immediate", "drip_2h"] = "preview_only"
    delete_after_upload: bool = True
    interval_seconds: int = Field(default=5400, ge=60, le=86400)
    cookies_from_browser: Optional[str] = None
    cookies_txt: Optional[str] = None

    @field_validator("url")
    @classmethod
    def _validate_youtube_url(cls, v: str) -> str:
        val = v.strip()
        if not (val.startswith("http://") or val.startswith("https://")):
            raise ValueError("Please enter a valid http(s) YouTube link.")
        return val

    @field_validator("max_clip_seconds")
    @classmethod
    def _validate_durations(cls, v: float, info) -> float:
        min_s = info.data.get("min_clip_seconds", 15.0)
        if v < min_s:
            raise ValueError("max_clip_seconds must be >= min_clip_seconds")
        return v


class DripSettingsRequest(BaseModel):
    delete_after_upload: Optional[bool] = None
    interval_seconds: Optional[int] = Field(default=None, ge=60, le=86400)


class DripEnqueueRequest(BaseModel):
    delete_after_upload: bool = True
    interval_seconds: int = Field(default=5400, ge=60, le=86400)


class YouTubeManualRequest(BaseModel):
    client_id: str = Field(..., min_length=5)
    client_secret: str = Field(..., min_length=5)
    refresh_token: str = Field(..., min_length=5)
    privacy_status: Literal["public", "unlisted", "private"] = "public"


class YouTubeOAuthRequest(BaseModel):
    client_secret_json: Optional[str] = None
    privacy_status: Literal["public", "unlisted", "private"] = "public"


class InstagramConnectRequest(BaseModel):
    ig_user_id: str = Field(..., min_length=3)
    ig_access_token: str = Field(..., min_length=10)
    supabase_url: str = Field(..., min_length=10)
    supabase_service_role_key: str = Field(..., min_length=10)
    supabase_bucket: str = "shorts-temp"


class PublishClipRequest(BaseModel):
    video_url: str
    clip_id: str
    hook_title: str = "Live Stream Highlight #Shorts"
    targets: list[Literal["youtube", "instagram"]] = Field(default_factory=lambda: ["youtube"])


class ClipOutput(BaseModel):
    clip_id: str
    video_id: str
    hook_title: str
    start_sec: float
    end_sec: float
    duration_sec: float
    video_url: str
    filename: str
    youtube_id: Optional[str] = None
    instagram_id: Optional[str] = None
    publish_error: Optional[str] = None


class JobResponse(BaseModel):
    job_id: str
    url: str
    status: str  # queued | ingesting | scoring | rendering | completed | cancelled | failed
    message: str
    max_clips: int
    render_mode: RenderMode
    created_at: str
    clips: list[ClipOutput] = Field(default_factory=list)
    error: Optional[str] = None


_INDEX_HTML = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>YT Live -> 9:16 Shorts Batch Cutter</title>
  <style>
    :root {
      --bg: #0b0f17;
      --card: #131a26;
      --border: #243044;
      --text: #e8eef9;
      --muted: #93a4bf;
      --accent: #ff3b5c;
      --accent-2: #6c5ce7;
      --ok: #2ecc71;
      --warn: #f39c12;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: system-ui, -apple-system, Segoe UI, Roboto, sans-serif;
      background: radial-gradient(circle at top, #182235, var(--bg) 60%);
      color: var(--text);
      min-height: 100vh;
      padding: 24px 18px 60px;
    }
    .wrap { max-width: 1140px; margin: 0 auto; }
    header { display: flex; justify-content: space-between; align-items: center; gap: 16px; flex-wrap: wrap; margin-bottom: 20px; }
    h1 { margin: 0; font-size: 1.6rem; letter-spacing: -0.02em; }
    .badge {
      padding: 6px 12px; border-radius: 999px; font-size: 0.78rem; font-weight: 600;
      background: rgba(46, 204, 113, 0.14); color: var(--ok); border: 1px solid rgba(46, 204, 113, 0.35);
    }
    .badge.off { background: rgba(147, 164, 191, 0.12); color: var(--muted); border-color: var(--border); }
    .card {
      background: var(--card); border: 1px solid var(--border);
      border-radius: 14px; padding: 18px 20px; box-shadow: 0 14px 36px rgba(0,0,0,0.35);
      margin-bottom: 18px;
    }
    .channels-grid {
      display: grid; grid-template-columns: repeat(auto-fit, minmax(320px, 1fr)); gap: 16px;
    }
    .channel-box {
      background: #0d131d; border: 1px solid var(--border); border-radius: 12px; padding: 14px;
    }
    .channel-head { display: flex; justify-content: space-between; align-items: center; gap: 10px; margin-bottom: 10px; }
    .channel-title { font-weight: 700; font-size: 0.98rem; }
    label { display: block; font-size: 0.82rem; color: var(--muted); margin-bottom: 5px; margin-top: 8px; }
    input[type="url"], input[type="text"], input[type="password"], input[type="number"], select, textarea {
      width: 100%; padding: 10px 12px; border-radius: 9px;
      border: 1px solid var(--border); background: #0d131d; color: var(--text);
      font-size: 0.9rem; outline: none;
    }
    .channel-box input, .channel-box select, .channel-box textarea { background: #131a26; }
    input:focus, select:focus, textarea:focus { border-color: var(--accent-2); }
    .grid-controls {
      display: grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr));
      gap: 12px; margin-top: 12px; align-items: end;
    }
    .check-wrap {
      display: flex; align-items: center; gap: 8px; padding: 10px 12px;
      background: #0d131d; border: 1px solid var(--border); border-radius: 9px;
      font-size: 0.88rem;
    }
    .actions { display: flex; gap: 10px; margin-top: 14px; flex-wrap: wrap; }
    button { font-family: inherit; }
    button.primary {
      flex: 1; min-width: 220px; padding: 12px 18px; border: 0; border-radius: 10px;
      background: linear-gradient(135deg, var(--accent), var(--accent-2));
      color: #fff; font-weight: 700; font-size: 0.98rem; cursor: pointer;
    }
    button.secondary {
      padding: 9px 14px; border: 1px solid var(--border); border-radius: 9px;
      background: #1e293b; color: var(--text); font-weight: 600; font-size: 0.85rem; cursor: pointer;
    }
    button.secondary:hover { background: #29384e; }
    button.danger {
      padding: 9px 14px; border: 1px solid rgba(255, 118, 117, 0.45); border-radius: 9px;
      background: rgba(255, 118, 117, 0.14); color: #ff8e8d; font-weight: 600; font-size: 0.85rem; cursor: pointer;
    }
    button.stop-btn { display: none; padding: 12px 18px; }
    button.stop-btn.visible { display: inline-block; }
    button:disabled { opacity: 0.55; cursor: not-allowed; }
    .status-box {
      margin-top: 16px; padding: 14px 16px; border-radius: 10px;
      background: #0d131d; border: 1px solid var(--border); display: none;
    }
    .status-box.visible { display: block; }
    .status-row { display: flex; justify-content: space-between; align-items: center; gap: 12px; }
    .status-title { font-weight: 600; text-transform: uppercase; font-size: 0.78rem; color: var(--muted); }
    .status-count { font-weight: 700; font-size: 0.85rem; color: var(--ok); }
    .progress-track { width: 100%; height: 8px; border-radius: 999px; background: #1a2333; margin: 10px 0 8px; overflow: hidden; }
    .progress-fill { height: 100%; width: 0%; background: linear-gradient(90deg, var(--accent), var(--accent-2)); transition: width 0.3s ease; }
    .status-msg { font-size: 0.93rem; }
    .error-msg { color: #ff7675; margin-top: 6px; font-size: 0.88rem; white-space: pre-wrap; }
    .small-msg { font-size: 0.8rem; color: var(--muted); margin-top: 8px; }
    h2 { margin: 22px 0 12px; font-size: 1.12rem; color: var(--muted); }
    .clips-grid {
      display: grid; grid-template-columns: repeat(auto-fill, minmax(230px, 1fr)); gap: 16px;
    }
    .clip-card {
      background: var(--card); border: 1px solid var(--border); border-radius: 12px;
      overflow: hidden; display: flex; flex-direction: column;
    }
    .clip-card video {
      width: 100%; aspect-ratio: 9 / 16; background: #000; display: block; object-fit: cover;
    }
    .clip-meta { padding: 12px; display: flex; flex-direction: column; gap: 6px; flex: 1; }
    .clip-title { font-weight: 600; font-size: 0.9rem; line-height: 1.3; }
    .clip-sub { font-size: 0.78rem; color: var(--muted); }
    .clip-actions { display: flex; gap: 6px; margin-top: auto; flex-wrap: wrap; }
    .dl-btn, .pub-btn {
      flex: 1; text-align: center; padding: 8px 10px; border-radius: 8px;
      background: #1e293b; color: var(--text); text-decoration: none;
      font-size: 0.8rem; font-weight: 600; border: 1px solid var(--border); cursor: pointer;
    }
    .pub-btn.yt { border-color: rgba(255, 59, 92, 0.45); }
    .pub-btn.ig { border-color: rgba(108, 92, 231, 0.45); }
    .dl-btn:hover, .pub-btn:hover { background: #29384e; }
    .pub-status { font-size: 0.76rem; color: var(--ok); word-break: break-word; }
  </style>
</head>
<body>
  <div class="wrap">
    <header>
      <div>
        <h1>YT Live -> 9:16 Shorts Studio</h1>
        <div style="color: var(--muted); font-size: 0.88rem; margin-top: 4px;">
          Connect your YouTube &amp; Instagram channels, cut 15-20s Shorts one by one, and upload directly or every 2 hours
        </div>
      </div>
      <div class="badge" id="healthBadge">Localhost Ready</div>
    </header>

    <!-- Connected Accounts Card -->
    <div class="card">
      <div class="channels-grid">
        <!-- YouTube Channel -->
        <div class="channel-box">
          <div class="channel-head">
            <div class="channel-title">YouTube Channel</div>
            <span class="badge off" id="ytBadge">Not Connected</span>
          </div>
          <div class="small-msg" id="ytInfo">Connect via OAuth (`client_secret.json`) or paste your tokens below.</div>
          <div class="actions" style="margin-top: 10px;">
            <button type="button" class="secondary" id="ytOAuthBtn">Connect with Browser OAuth</button>
            <button type="button" class="danger" id="ytDisconnectBtn" style="display:none;">Disconnect</button>
          </div>
          <details style="margin-top: 10px; font-size: 0.82rem; color: var(--muted);">
            <summary style="cursor: pointer;">Paste YouTube tokens manually (or `client_secret.json`)</summary>
            <label for="ytPrivacy">Default Upload Visibility</label>
            <select id="ytPrivacy">
              <option value="public">Public</option>
              <option value="unlisted">Unlisted</option>
              <option value="private">Private</option>
            </select>
            <label for="ytClientId">YOUTUBE_CLIENT_ID</label>
            <input id="ytClientId" type="text" placeholder="529233...apps.googleusercontent.com" />
            <label for="ytClientSecret">YOUTUBE_CLIENT_SECRET</label>
            <input id="ytClientSecret" type="password" placeholder="GOCSPX-..." />
            <label for="ytRefreshToken">YOUTUBE_REFRESH_TOKEN</label>
            <input id="ytRefreshToken" type="password" placeholder="1//..." />
            <div class="actions" style="margin-top: 10px;">
              <button type="button" class="secondary" id="ytSaveManualBtn">Save YouTube Tokens</button>
            </div>
            <label for="ytSecretJson">Or paste `client_secret.json` content (if not saved in folder)</label>
            <textarea id="ytSecretJson" rows="2" placeholder='{"installed":{"client_id":...}}'></textarea>
          </details>
          <div class="small-msg" id="ytMsg"></div>
        </div>

        <!-- Instagram Account (Optional) -->
        <div class="channel-box">
          <div class="channel-head">
            <div class="channel-title">Instagram Account (Optional)</div>
            <span class="badge off" id="igBadge">Optional / Not Connected</span>
          </div>
          <div class="small-msg" id="igInfo">Requires IG Business/Creator linked to a FB Page + free Supabase Storage bucket.</div>
          <details style="margin-top: 10px; font-size: 0.82rem; color: var(--muted);">
            <summary style="cursor: pointer;">Configure Instagram + Supabase Temp Storage</summary>
            <label for="igUserId">IG_USER_ID</label>
            <input id="igUserId" type="text" placeholder="178414..." />
            <label for="igToken">IG_ACCESS_TOKEN</label>
            <input id="igToken" type="password" placeholder="EAAG..." />
            <label for="supaUrl">SUPABASE_URL</label>
            <input id="supaUrl" type="url" placeholder="https://xyz.supabase.co" />
            <label for="supaKey">SUPABASE_SERVICE_ROLE_KEY</label>
            <input id="supaKey" type="password" placeholder="eyJ..." />
            <label for="supaBucket">SUPABASE_BUCKET</label>
            <input id="supaBucket" type="text" value="shorts-temp" />
            <div class="actions" style="margin-top: 10px;">
              <button type="button" class="secondary" id="igSaveBtn">Save Instagram Config</button>
              <button type="button" class="danger" id="igDisconnectBtn" style="display:none;">Disconnect</button>
            </div>
          </details>
          <div class="small-msg" id="igMsg"></div>
        </div>
      </div>
    </div>

    <!-- Main Batch Cutter Form -->
    <div class="card">
      <div style="display: flex; justify-content: space-between; align-items: center; gap: 12px; flex-wrap: wrap;">
        <div>
          <div style="font-weight: 700; font-size: 0.98rem;" id="dripTitle">Auto-Upload Idle</div>
          <div class="small-msg" id="dripStats" style="margin-top: 4px;">Pending: 0 | Uploaded: 0</div>
        </div>
        <div class="actions" style="margin-top: 0; align-items: center;">
          <select id="dripInterval" style="width: auto; padding: 9px 12px; font-size: 0.84rem;">
            <option value="1800">Every 30 mins</option>
            <option value="3600">Every 1 hour</option>
            <option value="5400" selected>Every 1.5 hours (90m)</option>
            <option value="7200">Every 2 hours</option>
            <option value="14400">Every 4 hours</option>
          </select>
          <label class="check-wrap" style="padding: 8px 12px; font-size: 0.84rem;">
            <input id="dripAutoDelete" type="checkbox" checked />
            Delete local MP4 after upload
          </label>
          <button type="button" class="primary" style="min-width: auto; padding: 10px 16px; font-size: 0.9rem;" id="dripStartAllBtn">Auto-Upload All Existing Shorts</button>
          <button type="button" class="danger" id="dripStopBtn" style="display:none;">Pause Queue</button>
          <button type="button" class="secondary" id="dripCleanupBtn">Delete Already-Uploaded</button>
          <button type="button" class="secondary" id="dripClearBtn" style="display:none;">Clear Pending</button>
        </div>
      </div>
      <div class="small-msg" id="dripMsg"></div>
    </div>

    <div class="card">
      <form id="jobForm">
        <label for="ytUrl" style="margin-top: 0;">YouTube Live Stream or Long Video Link</label>
        <input id="ytUrl" type="url" required placeholder="https://www.youtube.com/watch?v=..." />

        <div class="grid-controls">
          <div>
            <label for="maxClips">Target Shorts (1 - 200)</label>
            <input id="maxClips" type="number" min="1" max="200" value="100" />
          </div>
          <div>
            <label for="clipLen">Clip Length</label>
            <select id="clipLen">
              <option value="15-20" selected>15 - 20 seconds (Recommended)</option>
              <option value="10-15">10 - 15 seconds</option>
            </select>
          </div>
          <div>
            <label for="renderMode">9:16 Framing Style</label>
            <select id="renderMode">
              <option value="smart_crop" selected>Auto Face Crop + Blur Fallback</option>
              <option value="blur_bg">16:9 Centered + Blurred 9:16 BG</option>
              <option value="center_crop">Center 9:16 Crop</option>
            </select>
          </div>
          <div>
            <label for="sliceSec">Rolling Chunk Size</label>
            <select id="sliceSec">
              <option value="180" selected>3 min chunks (Fastest first clips)</option>
              <option value="300">5 min chunks (Balanced)</option>
              <option value="600">10 min chunks</option>
            </select>
          </div>
          <div>
            <label for="workers">Simultaneous Renders</label>
            <select id="workers">
              <option value="2" selected>2 parallel workers</option>
              <option value="3">3 parallel workers</option>
              <option value="1">1 worker (Low CPU)</option>
            </select>
          </div>
          <div>
            <label for="publishMode">Upload Mode</label>
            <select id="publishMode">
              <option value="preview_only" selected>Preview Only (Manual Upload Buttons)</option>
              <option value="auto_immediate">Auto-Upload Each Clip Immediately</option>
              <option value="drip_2h">Auto-Upload 1 Clip on Interval</option>
            </select>
          </div>
          <div>
            <label for="cookieBrowser">YouTube Auth (Optional, if bot-check)</label>
            <select id="cookieBrowser">
              <option value="" selected>Auto (cookies.txt if saved / none)</option>
              <option value="chrome">Use Chrome cookies</option>
              <option value="edge">Use Edge cookies</option>
              <option value="firefox">Use Firefox cookies</option>
              <option value="brave">Use Brave cookies</option>
            </select>
          </div>
          <label class="check-wrap">
            <input id="captions" type="checkbox" checked />
            Burn-in Captions
          </label>
        </div>

        <details style="margin-top: 12px; color: var(--muted); font-size: 0.85rem;">
          <summary style="cursor: pointer;">Paste cookies.txt (optional, if YouTube asks to sign in)</summary>
          <textarea id="cookiesTxt" rows="3" placeholder="# Netscape HTTP Cookie File..." style="margin-top: 8px; font-family: monospace; font-size: 0.8rem;"></textarea>
        </details>

        <div class="actions">
          <button class="primary" id="submitBtn" type="submit">Start Cutting Shorts (One by One)</button>
          <button class="danger stop-btn" id="stopBtn" type="button">Stop Job</button>
        </div>
      </form>

      <div class="status-box" id="statusBox">
        <div class="status-row">
          <div class="status-title" id="statusStage">QUEUED</div>
          <div class="status-count" id="statusCount">0 / 100 clips</div>
        </div>
        <div class="progress-track"><div class="progress-fill" id="progressFill"></div></div>
        <div class="status-msg" id="statusMsg">Waiting to start...</div>
        <div class="error-msg" id="errorMsg"></div>
      </div>
    </div>

    <h2>Generated Shorts (<span id="clipCount">0</span>)</h2>
    <div class="clips-grid" id="clipsGrid"></div>
  </div>

  <script>
    const form = document.getElementById("jobForm");
    const submitBtn = document.getElementById("submitBtn");
    const stopBtn = document.getElementById("stopBtn");
    const statusBox = document.getElementById("statusBox");
    const statusStage = document.getElementById("statusStage");
    const statusCount = document.getElementById("statusCount");
    const progressFill = document.getElementById("progressFill");
    const statusMsg = document.getElementById("statusMsg");
    const errorMsg = document.getElementById("errorMsg");
    const clipsGrid = document.getElementById("clipsGrid");
    const clipCount = document.getElementById("clipCount");

    let pollTimer = null;
    let activeJobId = null;
    let accountState = { youtube: { connected: false }, instagram: { connected: false } };
    const renderedClipKeys = new Set();

    function fmtTime(sec) {
      const h = Math.floor(sec / 3600);
      const m = Math.floor((sec % 3600) / 60);
      const s = Math.floor(sec % 60);
      return h > 0
        ? `${h}:${String(m).padStart(2, "0")}:${String(s).padStart(2, "0")}`
        : `${m}:${String(s).padStart(2, "0")}`;
    }

    async function refreshAccounts() {
      try {
        const res = await fetch("/api/accounts");
        accountState = await res.json();

        const ytBadge = document.getElementById("ytBadge");
        const ytDisc = document.getElementById("ytDisconnectBtn");
        const ytInfo = document.getElementById("ytInfo");
        if (accountState.youtube.connected) {
          ytBadge.textContent = `Connected (${accountState.youtube.privacy_status})`;
          ytBadge.classList.remove("off");
          ytDisc.style.display = "inline-block";
          ytInfo.textContent = "Ready to upload Shorts to your connected YouTube channel.";
        } else {
          ytBadge.textContent = "Not Connected";
          ytBadge.classList.add("off");
          ytDisc.style.display = "none";
          ytInfo.textContent = accountState.youtube.has_client_secret_file
            ? "client_secret.json found! Click 'Connect with Browser OAuth' to link your channel."
            : "Connect via Browser OAuth or paste your YouTube tokens below.";
        }

        const igBadge = document.getElementById("igBadge");
        const igDisc = document.getElementById("igDisconnectBtn");
        if (accountState.instagram.connected) {
          igBadge.textContent = "Connected";
          igBadge.classList.remove("off");
          igDisc.style.display = "inline-block";
        } else {
          igBadge.textContent = "Optional / Not Connected";
          igBadge.classList.add("off");
          igDisc.style.display = "none";
        }
      } catch (_) {}
    }

    document.getElementById("ytOAuthBtn").addEventListener("click", async () => {
      const btn = document.getElementById("ytOAuthBtn");
      const msg = document.getElementById("ytMsg");
      btn.disabled = true;
      msg.textContent = "Opening browser sign-in window... complete Google login to connect.";
      try {
        const res = await fetch("/api/accounts/youtube/oauth", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            client_secret_json: document.getElementById("ytSecretJson").value.trim() || null,
            privacy_status: document.getElementById("ytPrivacy").value,
          }),
        });
        const data = await res.json();
        if (!res.ok) throw new Error(data.detail || "OAuth failed");
        msg.textContent = "YouTube channel connected and saved to .env!";
        await refreshAccounts();
      } catch (err) {
        msg.textContent = `Error: ${err.message}`;
      } finally {
        btn.disabled = false;
      }
    });

    document.getElementById("ytSaveManualBtn").addEventListener("click", async () => {
      const msg = document.getElementById("ytMsg");
      try {
        const res = await fetch("/api/accounts/youtube/manual", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            client_id: document.getElementById("ytClientId").value.trim(),
            client_secret: document.getElementById("ytClientSecret").value.trim(),
            refresh_token: document.getElementById("ytRefreshToken").value.trim(),
            privacy_status: document.getElementById("ytPrivacy").value,
          }),
        });
        const data = await res.json();
        if (!res.ok) throw new Error(data.detail || "Save failed");
        msg.textContent = "YouTube tokens saved to .env!";
        await refreshAccounts();
      } catch (err) {
        msg.textContent = `Error: ${err.message}`;
      }
    });

    document.getElementById("ytDisconnectBtn").addEventListener("click", async () => {
      await fetch("/api/accounts/youtube", { method: "DELETE" });
      document.getElementById("ytMsg").textContent = "YouTube disconnected.";
      await refreshAccounts();
    });

    document.getElementById("igSaveBtn").addEventListener("click", async () => {
      const msg = document.getElementById("igMsg");
      try {
        const res = await fetch("/api/accounts/instagram", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            ig_user_id: document.getElementById("igUserId").value.trim(),
            ig_access_token: document.getElementById("igToken").value.trim(),
            supabase_url: document.getElementById("supaUrl").value.trim(),
            supabase_service_role_key: document.getElementById("supaKey").value.trim(),
            supabase_bucket: document.getElementById("supaBucket").value.trim() || "shorts-temp",
          }),
        });
        const data = await res.json();
        if (!res.ok) throw new Error(data.detail || "Save failed");
        msg.textContent = "Instagram + Supabase config saved to .env!";
        await refreshAccounts();
      } catch (err) {
        msg.textContent = `Error: ${err.message}`;
      }
    });

    document.getElementById("igDisconnectBtn").addEventListener("click", async () => {
      await fetch("/api/accounts/instagram", { method: "DELETE" });
      document.getElementById("igMsg").textContent = "Instagram disconnected.";
      await refreshAccounts();
    });

    async function publishClip(c, target, statusEl, btn) {
      btn.disabled = true;
      statusEl.textContent = `Uploading to ${target}...`;
      try {
        const res = await fetch("/api/clips/publish", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            video_url: c.video_url,
            clip_id: c.clip_id,
            hook_title: c.hook_title,
            targets: [target],
          }),
        });
        const data = await res.json();
        if (!res.ok) throw new Error(data.detail || "Upload failed");
        const parts = [];
        if (data.youtube_id) parts.push(`YT: https://youtube.com/shorts/${data.youtube_id}`);
        if (data.instagram_id) parts.push(`IG ID: ${data.instagram_id}`);
        statusEl.textContent = parts.join(" | ") || "Uploaded!";
      } catch (err) {
        statusEl.textContent = `Error: ${err.message}`;
      } finally {
        btn.disabled = false;
      }
    }

    function appendNewClips(clips) {
      for (const c of clips) {
        const key = `${c.video_url}`;
        let card = document.querySelector(`[data-clip-key="${CSS.escape(key)}"]`);
        if (!card) {
          renderedClipKeys.add(key);
          card = document.createElement("div");
          card.className = "clip-card";
          card.dataset.clipKey = key;
          card.innerHTML = `
            <video controls preload="metadata" src="${c.video_url}"></video>
            <div class="clip-meta">
              <div class="clip-title"></div>
              <div class="clip-sub"></div>
              <div class="pub-status"></div>
              <div class="clip-actions">
                <a class="dl-btn" href="${c.video_url}" download="${c.filename}">Download</a>
                <button type="button" class="pub-btn yt">Upload YT</button>
                <button type="button" class="pub-btn ig">Upload IG</button>
                <button type="button" class="danger del-btn" style="padding: 8px 10px; font-size: 0.78rem;">Delete</button>
              </div>
            </div>
          `;
          card.querySelector(".clip-title").textContent = c.hook_title;
          card.querySelector(".clip-sub").textContent =
            c.duration_sec > 0 ? `${c.duration_sec.toFixed(1)}s | ${fmtTime(c.start_sec)} - ${fmtTime(c.end_sec)}` : c.filename;
          const statusEl = card.querySelector(".pub-status");
          const ytBtn = card.querySelector(".pub-btn.yt");
          const igBtn = card.querySelector(".pub-btn.ig");
          const delBtn = card.querySelector(".del-btn");
          ytBtn.addEventListener("click", () => publishClip(c, "youtube", statusEl, ytBtn));
          igBtn.addEventListener("click", () => publishClip(c, "instagram", statusEl, igBtn));
          delBtn.addEventListener("click", async () => {
            delBtn.disabled = true;
            const res = await fetch(`/api/clips?video_url=${encodeURIComponent(c.video_url)}`, { method: "DELETE" });
            if (res.ok) {
              renderedClipKeys.delete(key);
              card.remove();
              clipCount.textContent = renderedClipKeys.size;
            } else {
              delBtn.disabled = false;
            }
          });
          clipsGrid.appendChild(card);
        }
        const statusEl = card.querySelector(".pub-status");
        const statusParts = [];
        if (c.youtube_id) statusParts.push(`YT: https://youtube.com/shorts/${c.youtube_id}`);
        if (c.instagram_id) statusParts.push(`IG: ${c.instagram_id}`);
        if (c.publish_error) statusParts.push(`Upload err: ${c.publish_error}`);
        if (statusParts.length) statusEl.textContent = statusParts.join(" | ");
      }
      clipCount.textContent = renderedClipKeys.size;
    }

    async function loadExistingOutputs() {
      try {
        const res = await fetch("/api/outputs");
        const clips = await res.json();
        if (Array.isArray(clips) && clips.length) appendNewClips(clips);
      } catch (_) {}
    }

    async function pollJob(jobId) {
      try {
        const resp = await fetch(`/api/jobs/${jobId}`);
        const job = await resp.json();
        statusBox.classList.add("visible");
        statusStage.textContent = job.status.toUpperCase();
        statusMsg.textContent = job.message;
        errorMsg.textContent = job.error || "";

        const count = job.clips ? job.clips.length : 0;
        statusCount.textContent = `${count} / ${job.max_clips} clips`;
        const pct = Math.min(100, Math.round((count / Math.max(1, job.max_clips)) * 100));
        progressFill.style.width = `${pct}%`;

        if (job.clips && job.clips.length) {
          appendNewClips(job.clips);
        }

        if (["completed", "cancelled", "failed"].includes(job.status)) {
          clearInterval(pollTimer);
          pollTimer = null;
          activeJobId = null;
          submitBtn.disabled = false;
          stopBtn.classList.remove("visible");
          stopBtn.disabled = false;
        }
      } catch (err) {
        errorMsg.textContent = String(err);
      }
    }

    stopBtn.addEventListener("click", async () => {
      if (!activeJobId) return;
      stopBtn.disabled = true;
      await fetch(`/api/jobs/${activeJobId}/cancel`, { method: "POST" });
    });

    form.addEventListener("submit", async (e) => {
      e.preventDefault();
      if (pollTimer) clearInterval(pollTimer);

      renderedClipKeys.clear();
      clipsGrid.innerHTML = "";
      clipCount.textContent = "0";
      progressFill.style.width = "0%";
      submitBtn.disabled = true;
      stopBtn.classList.add("visible");
      stopBtn.disabled = false;
      errorMsg.textContent = "";
      statusBox.classList.add("visible");
      statusStage.textContent = "QUEUED";
      statusMsg.textContent = "Starting pipeline...";

      const [minS, maxS] = document.getElementById("clipLen").value.split("-").map(Number);
      const maxClips = Number(document.getElementById("maxClips").value) || 100;
      statusCount.textContent = `0 / ${maxClips} clips`;

      const payload = {
        url: document.getElementById("ytUrl").value.trim(),
        max_clips: maxClips,
        min_clip_seconds: minS,
        max_clip_seconds: maxS,
        render_mode: document.getElementById("renderMode").value,
        slice_duration_seconds: Number(document.getElementById("sliceSec").value),
        render_workers: Number(document.getElementById("workers").value),
        publish_mode: document.getElementById("publishMode").value,
        delete_after_upload: document.getElementById("dripAutoDelete").checked,
        interval_seconds: Number(document.getElementById("dripInterval").value),
        enable_captions: document.getElementById("captions").checked,
        cookies_from_browser: document.getElementById("cookieBrowser").value.trim() || null,
        cookies_txt: document.getElementById("cookiesTxt").value.trim() || null,
      };

      try {
        const resp = await fetch("/api/jobs", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(payload),
        });
        const data = await resp.json();
        if (!resp.ok) throw new Error(data.detail || "Failed to start job");
        activeJobId = data.job_id;
        await pollJob(data.job_id);
        pollTimer = setInterval(() => pollJob(data.job_id), 1500);
      } catch (err) {
        statusStage.textContent = "FAILED";
        errorMsg.textContent = String(err);
        submitBtn.disabled = false;
        stopBtn.classList.remove("visible");
      }
    });

    async function refreshDrip() {
      try {
        const res = await fetch("/api/drip");
        const d = await res.json();
        const titleEl = document.getElementById("dripTitle");
        const statsEl = document.getElementById("dripStats");
        const msgEl = document.getElementById("dripMsg");
        const stopBtnEl = document.getElementById("dripStopBtn");
        const clearBtnEl = document.getElementById("dripClearBtn");
        const autoDelEl = document.getElementById("dripAutoDelete");
        const intervalEl = document.getElementById("dripInterval");

        if (typeof d.delete_after_upload === "boolean") {
          autoDelEl.checked = d.delete_after_upload;
        }
        if (d.interval_seconds && [...intervalEl.options].some(o => Number(o.value) === d.interval_seconds)) {
          intervalEl.value = String(d.interval_seconds);
        }

        let nextStr = "";
        if (d.running && d.next_upload_at) {
          const secs = Math.max(0, Math.round((new Date(d.next_upload_at) - new Date()) / 1000));
          const mins = Math.floor(secs / 60);
          const hrs = Math.floor(mins / 60);
          nextStr = secs <= 5 ? " | Uploading next right now..." : ` | Next upload in ${hrs}h ${mins % 60}m`;
        }

        const hrsLabel = ((d.interval_seconds || 5400) / 3600).toFixed(1).replace(".0", "");
        titleEl.textContent = d.running ? `Auto-Upload Active (1 Short every ${hrsLabel}h)` : `Auto-Upload Idle (${hrsLabel}h interval)`;
        statsEl.textContent = `Pending: ${d.pending_count} | Uploaded: ${d.uploaded_count}${d.failed_count ? ` | Failed: ${d.failed_count}` : ""}${nextStr}`;
        msgEl.textContent = d.last_message || "";
        stopBtnEl.style.display = d.running ? "inline-block" : "none";
        clearBtnEl.style.display = d.pending_count > 0 ? "inline-block" : "none";
      } catch (_) {}
    }

    document.getElementById("dripInterval").addEventListener("change", async (e) => {
      await fetch("/api/drip/settings", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ interval_seconds: Number(e.target.value) }),
      });
      await refreshDrip();
    });

    document.getElementById("dripAutoDelete").addEventListener("change", async (e) => {
      await fetch("/api/drip/settings", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ delete_after_upload: e.target.checked }),
      });
    });

    document.getElementById("dripStartAllBtn").addEventListener("click", async () => {
      const btn = document.getElementById("dripStartAllBtn");
      const msgEl = document.getElementById("dripMsg");
      btn.disabled = true;
      try {
        const res = await fetch("/api/drip/enqueue-existing", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            delete_after_upload: document.getElementById("dripAutoDelete").checked,
            interval_seconds: Number(document.getElementById("dripInterval").value),
          }),
        });
        const data = await res.json();
        if (!res.ok) throw new Error(data.detail || "Failed to start auto-upload queue");
        await refreshDrip();
      } catch (err) {
        msgEl.textContent = `Error: ${err.message}`;
      } finally {
        btn.disabled = false;
      }
    });

    document.getElementById("dripCleanupBtn").addEventListener("click", async () => {
      const res = await fetch("/api/drip/cleanup-uploaded", { method: "POST" });
      if (res.ok) {
        renderedClipKeys.clear();
        clipsGrid.innerHTML = "";
        await loadExistingOutputs();
        await refreshDrip();
      }
    });

    document.getElementById("dripStopBtn").addEventListener("click", async () => {
      await fetch("/api/drip/stop", { method: "POST" });
      await refreshDrip();
    });

    document.getElementById("dripClearBtn").addEventListener("click", async () => {
      await fetch("/api/drip/clear", { method: "POST" });
      await refreshDrip();
    });

    const publishModeEl = document.getElementById("publishMode");
    const savedPublishMode = localStorage.getItem("shorts_publish_mode");
    if (savedPublishMode && [...publishModeEl.options].some(o => o.value === savedPublishMode)) {
      publishModeEl.value = savedPublishMode;
    }
    publishModeEl.addEventListener("change", () => {
      localStorage.setItem("shorts_publish_mode", publishModeEl.value);
    });

    fetch("/api/health").then(r => r.json()).then(d => {
      document.getElementById("healthBadge").textContent = d.ffmpeg ? "FFmpeg Ready" : "FFmpeg Missing";
    }).catch(() => {});
    refreshAccounts();
    loadExistingOutputs();
    refreshDrip();
    setInterval(refreshDrip, 5000);
  </script>
</body>
</html>
"""


def create_app(
    base_settings: Optional[PipelineSettings] = None,
    env_path: Optional[Path] = None,
    client_secret_path: Optional[Path] = None,
) -> FastAPI:
    """Create the localhost FastAPI app with channel connection & Shorts publishing."""
    ensure_ffmpeg_on_path()
    root_settings = base_settings or PipelineSettings()
    root_settings.output_dir.mkdir(parents=True, exist_ok=True)
    resolved_env_path = env_path or Path(".env")
    resolved_secret_path = client_secret_path or Path("client_secret.json")

    app = FastAPI(title="YT Live -> 9:16 Shorts Studio")
    app.mount(
        "/outputs",
        StaticFiles(directory=str(root_settings.output_dir)),
        name="outputs",
    )

    jobs: dict[str, JobResponse] = {}
    cancel_events: dict[str, threading.Event] = {}
    lock = threading.Lock()
    executor = ThreadPoolExecutor(max_workers=1)
    publish_executor = ThreadPoolExecutor(max_workers=1)

    def _current_settings() -> PipelineSettings:
        with lock:
            return root_settings

    def _reload_settings(**updates: object) -> None:
        nonlocal root_settings
        with lock:
            root_settings = root_settings.model_copy(update=updates)

    drip_manager = DripQueueManager(
        queue_file=root_settings.state_file.parent / "drip_queue.json",
        get_settings=_current_settings,
        interval_seconds=5400,
    )

    def _to_clip_output(rec: PublishedRecord) -> Optional[ClipOutput]:
        if not rec.output_path:
            return None
        out_path = Path(rec.output_path)
        rel = out_path.resolve().relative_to(root_settings.output_dir.resolve())
        return ClipOutput(
            clip_id=rec.clip_id,
            video_id=rec.video_id,
            hook_title=rec.hook_title,
            start_sec=rec.global_start_sec,
            end_sec=rec.global_end_sec,
            duration_sec=rec.duration_sec
            or round(rec.global_end_sec - rec.global_start_sec, 2),
            video_url=f"/outputs/{rel.as_posix()}",
            filename=out_path.name,
            youtube_id=rec.youtube_id,
            instagram_id=rec.instagram_id,
            publish_error=rec.last_error,
        )

    def _upload_clip_sync(
        clip_path: Path,
        cand: HighlightCandidate,
        clip_id: str,
        targets: list[str],
        cfg: PipelineSettings,
    ) -> tuple[Optional[str], Optional[str], Optional[str]]:
        yt_id: Optional[str] = None
        ig_id: Optional[str] = None
        errs: list[str] = []

        if "youtube" in targets:
            if not cfg.youtube_configured:
                errs.append("YouTube channel not connected")
            else:
                try:
                    yt_id = upload_youtube_short(clip_path, cand, cfg)
                except Exception as exc:
                    errs.append(f"YouTube: {exc}")

        if "instagram" in targets:
            if not cfg.instagram_configured:
                errs.append("Instagram + Supabase not connected")
            else:
                try:
                    ig_id = upload_instagram_reel(clip_path, cand, clip_id, cfg)
                except Exception as exc:
                    errs.append(f"Instagram: {exc}")

        return yt_id, ig_id, (" | ".join(errs) if errs else None)

    def _run_job(job_id: str, req: CreateJobRequest, cancel_ev: threading.Event) -> None:
        def _on_progress(stage: str, message: str) -> None:
            with lock:
                if job_id in jobs:
                    jobs[job_id].status = stage
                    jobs[job_id].message = message

        def _on_clip_ready(rec: PublishedRecord) -> None:
            clip = _to_clip_output(rec)
            if clip is None:
                return
            with lock:
                if job_id in jobs:
                    jobs[job_id].clips.append(clip)

            if req.publish_mode == "auto_immediate" and rec.output_path:
                cfg = _current_settings()
                cand = HighlightCandidate(
                    start_sec=0.0,
                    end_sec=rec.duration_sec or 15.0,
                    global_start_sec=rec.global_start_sec,
                    global_end_sec=rec.global_end_sec,
                    score=1.0,
                    hook_title=rec.hook_title,
                )
                targets: list[str] = []
                if cfg.youtube_configured:
                    targets.append("youtube")
                if cfg.instagram_configured:
                    targets.append("instagram")
                if targets:
                    def _bg_upload() -> None:
                        clip_file = Path(rec.output_path or "")
                        yt_id, ig_id, err = _upload_clip_sync(
                            clip_file, cand, rec.clip_id, targets, cfg
                        )
                        all_ok = (
                            ("youtube" not in targets or bool(yt_id))
                            and ("instagram" not in targets or bool(ig_id))
                        )
                        if req.delete_after_upload and all_ok and (yt_id or ig_id):
                            delete_local_clip_files(clip_file, cfg.output_dir)
                        with lock:
                            if job_id in jobs:
                                for item in jobs[job_id].clips:
                                    if item.clip_id == rec.clip_id:
                                        item.youtube_id = yt_id
                                        item.instagram_id = ig_id
                                        item.publish_error = err

                    publish_executor.submit(_bg_upload)
            elif req.publish_mode == "drip_2h" and rec.output_path:
                drip_manager.enqueue(
                    [
                        DripItem(
                            clip_id=rec.clip_id,
                            video_id=rec.video_id,
                            file_path=str(Path(rec.output_path).resolve()),
                            video_url=clip.video_url,
                            hook_title=rec.hook_title,
                        )
                    ],
                    start_now=True,
                    delete_after_upload=req.delete_after_upload,
                    interval_seconds=req.interval_seconds,
                )

        try:
            base = _current_settings()
            cookies_file_path = base.yt_cookies_file
            if req.cookies_txt and req.cookies_txt.strip():
                cookies_file_path = base.yt_cookies_file or (base.workdir / "cookies.txt")
                cookies_file_path.parent.mkdir(parents=True, exist_ok=True)
                cookies_file_path.write_text(req.cookies_txt.strip() + "\n", encoding="utf-8")

            job_settings = base.model_copy(
                update={
                    "dry_run": True,
                    "max_clips_per_run": req.max_clips,
                    "min_clip_seconds": req.min_clip_seconds,
                    "max_clip_seconds": req.max_clip_seconds,
                    "render_mode": req.render_mode,
                    "enable_captions": req.enable_captions,
                    "slice_duration_seconds": req.slice_duration_seconds,
                    "render_workers": req.render_workers,
                    "yt_cookies_from_browser": req.cookies_from_browser or base.yt_cookies_from_browser,
                    "yt_cookies_file": cookies_file_path,
                }
            )
            run_once(
                job_settings,
                override_url=req.url,
                progress_cb=_on_progress,
                clip_ready_cb=_on_clip_ready,
                cancel_event=cancel_ev,
            )

            with lock:
                count = len(jobs[job_id].clips)
                if cancel_ev.is_set():
                    jobs[job_id].status = "cancelled"
                    jobs[job_id].message = f"Stopped by user with {count} Short(s) generated."
                else:
                    jobs[job_id].status = "completed"
                    jobs[job_id].message = f"Finished! Generated {count} vertical 9:16 Short(s)."
        except Exception as exc:
            logger.exception("Localhost Shorts job %s failed", job_id)
            with lock:
                jobs[job_id].status = "failed"
                jobs[job_id].message = "Job failed. See error details below."
                jobs[job_id].error = str(exc)

    @app.get("/", response_class=HTMLResponse)
    def index() -> str:
        return _INDEX_HTML

    @app.get("/api/health")
    def health() -> dict[str, object]:
        ensure_ffmpeg_on_path()
        return {
            "status": "ok",
            "ffmpeg": bool(shutil.which("ffmpeg") and shutil.which("ffprobe")),
        }

    @app.get("/api/accounts")
    def get_accounts() -> dict[str, object]:
        cfg = _current_settings()
        return {
            "youtube": {
                "connected": cfg.youtube_configured,
                "privacy_status": cfg.youtube_privacy_status,
                "has_client_secret_file": resolved_secret_path.is_file(),
            },
            "instagram": {
                "connected": cfg.instagram_configured,
                "bucket": cfg.supabase_bucket,
            },
        }

    @app.post("/api/accounts/youtube/oauth")
    def connect_youtube_oauth(req: YouTubeOAuthRequest) -> dict[str, object]:
        if req.client_secret_json:
            resolved_secret_path.write_text(req.client_secret_json, encoding="utf-8")
        if not resolved_secret_path.is_file():
            raise HTTPException(
                status_code=400,
                detail="client_secret.json not found. Save it in the project folder or paste its JSON.",
            )

        from google_auth_oauthlib.flow import InstalledAppFlow

        flow = InstalledAppFlow.from_client_secrets_file(
            str(resolved_secret_path), [YOUTUBE_UPLOAD_SCOPE]
        )
        creds = flow.run_local_server(port=0, prompt="consent", access_type="offline")

        raw = json.loads(resolved_secret_path.read_text(encoding="utf-8"))
        client_info = raw.get("installed") or raw.get("web") or {}
        client_id = client_info.get("client_id", "")
        client_secret = client_info.get("client_secret", "")
        refresh_token = creds.refresh_token or ""
        if not (client_id and client_secret and refresh_token):
            raise HTTPException(
                status_code=400,
                detail="Google OAuth did not return a refresh token. Ensure your email is in Test Users.",
            )

        update_env_file(
            resolved_env_path,
            {
                "YOUTUBE_CLIENT_ID": client_id,
                "YOUTUBE_CLIENT_SECRET": client_secret,
                "YOUTUBE_REFRESH_TOKEN": refresh_token,
                "YOUTUBE_PRIVACY_STATUS": req.privacy_status,
            },
        )
        _reload_settings(
            youtube_client_id=client_id,
            youtube_client_secret=client_secret,
            youtube_refresh_token=refresh_token,
            youtube_privacy_status=req.privacy_status,
        )
        return {"connected": True, "privacy_status": req.privacy_status}

    @app.post("/api/accounts/youtube/manual")
    def connect_youtube_manual(req: YouTubeManualRequest) -> dict[str, object]:
        update_env_file(
            resolved_env_path,
            {
                "YOUTUBE_CLIENT_ID": req.client_id.strip(),
                "YOUTUBE_CLIENT_SECRET": req.client_secret.strip(),
                "YOUTUBE_REFRESH_TOKEN": req.refresh_token.strip(),
                "YOUTUBE_PRIVACY_STATUS": req.privacy_status,
            },
        )
        _reload_settings(
            youtube_client_id=req.client_id.strip(),
            youtube_client_secret=req.client_secret.strip(),
            youtube_refresh_token=req.refresh_token.strip(),
            youtube_privacy_status=req.privacy_status,
        )
        return {"connected": True, "privacy_status": req.privacy_status}

    @app.post("/api/accounts/instagram")
    def connect_instagram(req: InstagramConnectRequest) -> dict[str, object]:
        update_env_file(
            resolved_env_path,
            {
                "IG_USER_ID": req.ig_user_id.strip(),
                "IG_ACCESS_TOKEN": req.ig_access_token.strip(),
                "SUPABASE_URL": req.supabase_url.strip(),
                "SUPABASE_SERVICE_ROLE_KEY": req.supabase_service_role_key.strip(),
                "SUPABASE_BUCKET": req.supabase_bucket.strip() or "shorts-temp",
            },
        )
        _reload_settings(
            ig_user_id=req.ig_user_id.strip(),
            ig_access_token=req.ig_access_token.strip(),
            supabase_url=req.supabase_url.strip(),
            supabase_service_role_key=req.supabase_service_role_key.strip(),
            supabase_bucket=req.supabase_bucket.strip() or "shorts-temp",
        )
        return {"connected": True}

    @app.delete("/api/accounts/{provider}")
    def disconnect_account(provider: Literal["youtube", "instagram"]) -> dict[str, object]:
        if provider == "youtube":
            update_env_file(
                resolved_env_path,
                {
                    "YOUTUBE_CLIENT_ID": None,
                    "YOUTUBE_CLIENT_SECRET": None,
                    "YOUTUBE_REFRESH_TOKEN": None,
                },
            )
            _reload_settings(
                youtube_client_id=None,
                youtube_client_secret=None,
                youtube_refresh_token=None,
            )
        else:
            update_env_file(
                resolved_env_path,
                {
                    "IG_USER_ID": None,
                    "IG_ACCESS_TOKEN": None,
                    "SUPABASE_URL": None,
                    "SUPABASE_SERVICE_ROLE_KEY": None,
                },
            )
            _reload_settings(
                ig_user_id=None,
                ig_access_token=None,
                supabase_url=None,
                supabase_service_role_key=None,
            )
        return {"connected": False}

    @app.get("/api/outputs", response_model=list[ClipOutput])
    def list_existing_outputs() -> list[ClipOutput]:
        out_root = root_settings.output_dir.resolve()
        clips: list[ClipOutput] = []
        if not out_root.exists():
            return clips
        # Newest video folder first, clips ordered 001 -> 100 within folder
        folders = sorted(
            [p for p in out_root.iterdir() if p.is_dir()],
            key=lambda p: p.stat().st_mtime,
            reverse=True,
        )
        for folder in folders:
            for mp4 in sorted(folder.glob("*.mp4"), key=lambda p: p.name):
                rel = mp4.resolve().relative_to(out_root)
                clips.append(
                    ClipOutput(
                        clip_id=mp4.stem.split("_")[-1],
                        video_id=folder.name,
                        hook_title=f"{folder.name} - {mp4.stem} #Shorts",
                        start_sec=0.0,
                        end_sec=0.0,
                        duration_sec=0.0,
                        video_url=f"/outputs/{rel.as_posix()}",
                        filename=mp4.name,
                    )
                )
        return clips[:200]

    @app.get("/api/drip")
    def get_drip_status() -> dict[str, object]:
        return drip_manager.summary()

    @app.post("/api/drip/enqueue-existing")
    def enqueue_existing_for_drip(
        req: Optional[DripEnqueueRequest] = None,
    ) -> dict[str, object]:
        cfg = _current_settings()
        if not (cfg.youtube_configured or cfg.instagram_configured):
            raise HTTPException(
                status_code=400,
                detail="Connect your YouTube Channel or Instagram Account first.",
            )
        out_root = root_settings.output_dir.resolve()
        if not out_root.exists():
            raise HTTPException(status_code=404, detail="No generated clips found in output/.")

        items: list[DripItem] = []
        folders = sorted(
            [p for p in out_root.iterdir() if p.is_dir()],
            key=lambda p: p.stat().st_mtime,
            reverse=True,
        )
        for folder in folders:
            for mp4 in sorted(folder.glob("*.mp4"), key=lambda p: p.name):
                rel = mp4.resolve().relative_to(out_root)
                items.append(
                    DripItem(
                        clip_id=mp4.stem.split("_")[-1],
                        video_id=folder.name,
                        file_path=str(mp4.resolve()),
                        video_url=f"/outputs/{rel.as_posix()}",
                        hook_title=f"Live Highlight #{mp4.stem.split('_')[0]} #Shorts",
                    )
                )
        if not items:
            raise HTTPException(status_code=404, detail="No MP4 clips found to upload.")
        del_flag = req.delete_after_upload if req is not None else None
        interval_sec = req.interval_seconds if req is not None else None
        drip_manager.enqueue(
            items,
            start_now=True,
            delete_after_upload=del_flag,
            interval_seconds=interval_sec,
        )
        return drip_manager.summary()

    @app.post("/api/drip/settings")
    def update_drip_settings(req: DripSettingsRequest) -> dict[str, object]:
        drip_manager.update_settings(
            delete_after_upload=req.delete_after_upload,
            interval_seconds=req.interval_seconds,
        )
        return drip_manager.summary()

    @app.post("/api/drip/cleanup-uploaded")
    def cleanup_uploaded_clips() -> dict[str, object]:
        removed = drip_manager.cleanup_uploaded_files()
        return {"removed_count": removed, **drip_manager.summary()}

    @app.delete("/api/clips")
    def delete_single_clip(video_url: str) -> dict[str, object]:
        if not video_url.startswith("/outputs/"):
            raise HTTPException(status_code=400, detail="Invalid clip path.")
        rel_part = video_url.removeprefix("/outputs/")
        out_root = root_settings.output_dir.resolve()
        clip_path = (out_root / rel_part).resolve()
        if out_root not in clip_path.parents or not clip_path.is_file():
            raise HTTPException(status_code=404, detail="Clip file not found.")
        delete_local_clip_files(clip_path, out_root)
        return {"deleted": True, "video_url": video_url}

    @app.post("/api/drip/stop")
    def stop_drip() -> dict[str, object]:
        drip_manager.stop()
        return drip_manager.summary()

    @app.post("/api/drip/clear")
    def clear_drip() -> dict[str, object]:
        drip_manager.clear_pending()
        return drip_manager.summary()

    @app.post("/api/clips/publish")
    def publish_clip(req: PublishClipRequest) -> dict[str, object]:
        if not req.video_url.startswith("/outputs/"):
            raise HTTPException(status_code=400, detail="Invalid clip path.")
        rel_part = req.video_url.removeprefix("/outputs/")
        out_root = root_settings.output_dir.resolve()
        clip_path = (out_root / rel_part).resolve()
        if out_root not in clip_path.parents or not clip_path.is_file():
            raise HTTPException(status_code=404, detail="Clip file not found.")

        cfg = _current_settings()
        cand = HighlightCandidate(
            start_sec=0.0,
            end_sec=18.0,
            global_start_sec=0.0,
            global_end_sec=18.0,
            score=1.0,
            hook_title=req.hook_title,
        )
        yt_id, ig_id, err = _upload_clip_sync(
            clip_path, cand, req.clip_id, req.targets, cfg
        )
        if err and not (yt_id or ig_id):
            raise HTTPException(status_code=400, detail=err)
        return {"youtube_id": yt_id, "instagram_id": ig_id, "error": err}

    @app.post("/api/jobs", response_model=JobResponse, status_code=202)
    def create_job(req: CreateJobRequest) -> JobResponse:
        job_id = uuid.uuid4().hex[:12]
        cancel_ev = threading.Event()
        job = JobResponse(
            job_id=job_id,
            url=req.url,
            status="queued",
            message="Queued for processing...",
            max_clips=req.max_clips,
            render_mode=req.render_mode,
            created_at=datetime.now(timezone.utc).isoformat(),
        )
        with lock:
            jobs[job_id] = job
            cancel_events[job_id] = cancel_ev
        executor.submit(_run_job, job_id, req, cancel_ev)
        return job

    @app.post("/api/jobs/{job_id}/cancel", response_model=JobResponse)
    def cancel_job(job_id: str) -> JobResponse:
        with lock:
            job = jobs.get(job_id)
            ev = cancel_events.get(job_id)
            if not job or not ev:
                raise HTTPException(status_code=404, detail="Job not found")
            ev.set()
            job.message = "Stopping after current clip finishes..."
            return job

    @app.get("/api/jobs/{job_id}", response_model=JobResponse)
    def get_job(job_id: str) -> JobResponse:
        with lock:
            job = jobs.get(job_id)
            if not job:
                raise HTTPException(status_code=404, detail="Job not found")
            return job

    return app
