"""Localhost web UI and job API for multi-chunk 15-20s Shorts generation."""

from __future__ import annotations

import logging
import shutil
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, field_validator

from shorts_pipeline.config import PipelineSettings
from shorts_pipeline.models import PublishedRecord, RenderMode
from shorts_pipeline.pipeline import run_once
from shorts_pipeline.utils import ensure_ffmpeg_on_path

logger = logging.getLogger(__name__)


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


class ClipOutput(BaseModel):
    clip_id: str
    video_id: str
    hook_title: str
    start_sec: float
    end_sec: float
    duration_sec: float
    video_url: str
    filename: str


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
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: system-ui, -apple-system, Segoe UI, Roboto, sans-serif;
      background: radial-gradient(circle at top, #182235, var(--bg) 60%);
      color: var(--text);
      min-height: 100vh;
      padding: 28px 18px 60px;
    }
    .wrap { max-width: 1120px; margin: 0 auto; }
    header { display: flex; justify-content: space-between; align-items: center; gap: 16px; flex-wrap: wrap; margin-bottom: 24px; }
    h1 { margin: 0; font-size: 1.65rem; letter-spacing: -0.02em; }
    .badge {
      padding: 6px 12px; border-radius: 999px; font-size: 0.8rem;
      background: rgba(46, 204, 113, 0.14); color: var(--ok); border: 1px solid rgba(46, 204, 113, 0.35);
    }
    .card {
      background: var(--card); border: 1px solid var(--border);
      border-radius: 14px; padding: 20px; box-shadow: 0 14px 36px rgba(0,0,0,0.35);
    }
    label { display: block; font-size: 0.85rem; color: var(--muted); margin-bottom: 6px; }
    input[type="url"], input[type="number"], select {
      width: 100%; padding: 11px 13px; border-radius: 10px;
      border: 1px solid var(--border); background: #0d131d; color: var(--text);
      font-size: 0.95rem; outline: none;
    }
    input:focus, select:focus { border-color: var(--accent-2); }
    .grid-controls {
      display: grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr));
      gap: 14px; margin-top: 14px; align-items: end;
    }
    .check-wrap {
      display: flex; align-items: center; gap: 8px; padding: 11px 12px;
      background: #0d131d; border: 1px solid var(--border); border-radius: 10px;
      font-size: 0.9rem;
    }
    .actions { display: flex; gap: 12px; margin-top: 16px; flex-wrap: wrap; }
    button.primary {
      flex: 1; min-width: 220px; padding: 13px 18px; border: 0; border-radius: 10px;
      background: linear-gradient(135deg, var(--accent), var(--accent-2));
      color: #fff; font-weight: 700; font-size: 1rem; cursor: pointer;
    }
    button.danger {
      padding: 13px 20px; border: 1px solid rgba(255, 118, 117, 0.45); border-radius: 10px;
      background: rgba(255, 118, 117, 0.14); color: #ff8e8d; font-weight: 700; cursor: pointer;
      display: none;
    }
    button.danger.visible { display: inline-block; }
    button:disabled { opacity: 0.55; cursor: not-allowed; }
    .status-box {
      margin-top: 18px; padding: 14px 16px; border-radius: 10px;
      background: #0d131d; border: 1px solid var(--border); display: none;
    }
    .status-box.visible { display: block; }
    .status-row { display: flex; justify-content: space-between; align-items: center; gap: 12px; }
    .status-title { font-weight: 600; text-transform: uppercase; font-size: 0.78rem; color: var(--muted); }
    .status-count { font-weight: 700; font-size: 0.85rem; color: var(--ok); }
    .progress-track { width: 100%; height: 8px; border-radius: 999px; background: #1a2333; margin: 10px 0 8px; overflow: hidden; }
    .progress-fill { height: 100%; width: 0%; background: linear-gradient(90deg, var(--accent), var(--accent-2)); transition: width 0.3s ease; }
    .status-msg { font-size: 0.95rem; }
    .error-msg { color: #ff7675; margin-top: 6px; font-size: 0.9rem; white-space: pre-wrap; }
    h2 { margin: 28px 0 14px; font-size: 1.15rem; color: var(--muted); }
    .clips-grid {
      display: grid; grid-template-columns: repeat(auto-fill, minmax(230px, 1fr)); gap: 18px;
    }
    .clip-card {
      background: var(--card); border: 1px solid var(--border); border-radius: 12px;
      overflow: hidden; display: flex; flex-direction: column;
    }
    .clip-card video {
      width: 100%; aspect-ratio: 9 / 16; background: #000; display: block; object-fit: cover;
    }
    .clip-meta { padding: 12px; display: flex; flex-direction: column; gap: 6px; flex: 1; }
    .clip-title { font-weight: 600; font-size: 0.92rem; line-height: 1.3; }
    .clip-sub { font-size: 0.8rem; color: var(--muted); }
    .dl-btn {
      margin-top: auto; display: inline-block; text-align: center; padding: 9px 12px;
      border-radius: 8px; background: #1e293b; color: var(--text); text-decoration: none;
      font-size: 0.85rem; font-weight: 600; border: 1px solid var(--border);
    }
    .dl-btn:hover { background: #29384e; }
  </style>
</head>
<body>
  <div class="wrap">
    <header>
      <div>
        <h1>YT Live -> 9:16 Shorts Batch Cutter</h1>
        <div style="color: var(--muted); font-size: 0.9rem; margin-top: 4px;">
          Scans multi-hour live streams in rolling chunks &amp; renders 15-20s Shorts simultaneously one by one
        </div>
      </div>
      <div class="badge" id="healthBadge">Localhost Ready</div>
    </header>

    <div class="card">
      <form id="jobForm">
        <label for="ytUrl">YouTube Live Stream or Long Video Link</label>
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
          <summary style="cursor: pointer;">Paste cookies.txt (optional, if YouTube says "Sign in to confirm you're not a bot")</summary>
          <textarea id="cookiesTxt" rows="3" placeholder="# Netscape HTTP Cookie File..." style="width: 100%; margin-top: 8px; padding: 10px; border-radius: 8px; border: 1px solid var(--border); background: #0d131d; color: var(--text); font-family: monospace; font-size: 0.8rem;"></textarea>
        </details>

        <div class="actions">
          <button class="primary" id="submitBtn" type="submit">Start Cutting Shorts (One by One)</button>
          <button class="danger" id="stopBtn" type="button">Stop Job</button>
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
    const renderedClipIds = new Set();

    function fmtTime(sec) {
      const h = Math.floor(sec / 3600);
      const m = Math.floor((sec % 3600) / 60);
      const s = Math.floor(sec % 60);
      return h > 0
        ? `${h}:${String(m).padStart(2, "0")}:${String(s).padStart(2, "0")}`
        : `${m}:${String(s).padStart(2, "0")}`;
    }

    function appendNewClips(clips) {
      for (const c of clips) {
        if (renderedClipIds.has(c.clip_id)) continue;
        renderedClipIds.add(c.clip_id);
        const card = document.createElement("div");
        card.className = "clip-card";
        card.innerHTML = `
          <video controls preload="metadata" src="${c.video_url}"></video>
          <div class="clip-meta">
            <div class="clip-title"></div>
            <div class="clip-sub">${c.duration_sec.toFixed(1)}s | ${fmtTime(c.start_sec)} - ${fmtTime(c.end_sec)}</div>
            <a class="dl-btn" href="${c.video_url}" download="${c.filename}">Download MP4</a>
          </div>
        `;
        card.querySelector(".clip-title").textContent = c.hook_title;
        clipsGrid.appendChild(card);
      }
      clipCount.textContent = renderedClipIds.size;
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

      renderedClipIds.clear();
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

      const cookiesTxt = document.getElementById("cookiesTxt").value.trim();
      const cookieBrowser = document.getElementById("cookieBrowser").value.trim();

      const payload = {
        url: document.getElementById("ytUrl").value.trim(),
        max_clips: maxClips,
        min_clip_seconds: minS,
        max_clip_seconds: maxS,
        render_mode: document.getElementById("renderMode").value,
        slice_duration_seconds: Number(document.getElementById("sliceSec").value),
        render_workers: Number(document.getElementById("workers").value),
        enable_captions: document.getElementById("captions").checked,
        cookies_from_browser: cookieBrowser || null,
        cookies_txt: cookiesTxt || null,
      };

      try {
        const resp = await fetch("/api/jobs", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(payload),
        });
        const data = await resp.json();
        if (!resp.ok) {
          throw new Error(data.detail || "Failed to start job");
        }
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

    fetch("/api/health").then(r => r.json()).then(d => {
      const badge = document.getElementById("healthBadge");
      badge.textContent = d.ffmpeg ? "FFmpeg Ready" : "FFmpeg Missing";
    }).catch(() => {});
  </script>
</body>
</html>
"""


def create_app(base_settings: Optional[PipelineSettings] = None) -> FastAPI:
    """Create the localhost FastAPI app for interactive YouTube Shorts generation."""
    ensure_ffmpeg_on_path()
    root_settings = base_settings or PipelineSettings()
    root_settings.output_dir.mkdir(parents=True, exist_ok=True)

    app = FastAPI(title="YT Live -> 9:16 Shorts Batch Cutter")
    app.mount(
        "/outputs",
        StaticFiles(directory=str(root_settings.output_dir)),
        name="outputs",
    )

    jobs: dict[str, JobResponse] = {}
    cancel_events: dict[str, threading.Event] = {}
    lock = threading.Lock()
    executor = ThreadPoolExecutor(max_workers=1)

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
        )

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

        try:
            cookies_file_path = root_settings.yt_cookies_file
            if req.cookies_txt and req.cookies_txt.strip():
                cookies_file_path = root_settings.yt_cookies_file or (
                    root_settings.workdir / "cookies.txt"
                )
                cookies_file_path.parent.mkdir(parents=True, exist_ok=True)
                cookies_file_path.write_text(req.cookies_txt.strip() + "\n", encoding="utf-8")

            job_settings = root_settings.model_copy(
                update={
                    "dry_run": True,
                    "max_clips_per_run": req.max_clips,
                    "min_clip_seconds": req.min_clip_seconds,
                    "max_clip_seconds": req.max_clip_seconds,
                    "render_mode": req.render_mode,
                    "enable_captions": req.enable_captions,
                    "slice_duration_seconds": req.slice_duration_seconds,
                    "render_workers": req.render_workers,
                    "yt_cookies_from_browser": req.cookies_from_browser or root_settings.yt_cookies_from_browser,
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
