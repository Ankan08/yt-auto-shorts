"""Zero-cost multimodal highlight extraction (Audio RMS + Chat + Whisper + optional free Gemini)."""

from __future__ import annotations

import json
import logging
import re
import subprocess
from pathlib import Path
from typing import Optional

import numpy as np
import requests

from shorts_pipeline.config import PipelineSettings
from shorts_pipeline.models import (
    ChatMessage,
    HighlightCandidate,
    StreamMetadata,
    TranscriptSegment,
    TranscriptWord,
)

logger = logging.getLogger(__name__)

_HYPE_WORDS = re.compile(
    r"\b(lol|lmao|lul|omg|wtf|insane|crazy|clip|no way|bro|what|clutch|sheesh|gg|w)\b|[!?]{2,}",
    re.IGNORECASE,
)


def probe_duration_seconds(video_path: Path) -> float:
    """Return media duration in seconds using ffprobe."""
    cmd = [
        "ffprobe",
        "-v",
        "error",
        "-show_entries",
        "format=duration",
        "-of",
        "default=noprint_wrappers=1:nokey=1",
        str(video_path),
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
    return float(proc.stdout.strip())


def compute_audio_rms_per_second(video_path: Path) -> np.ndarray:
    """Extract 16kHz mono PCM via ffmpeg and compute 1-second RMS energy."""
    sample_rate = 16000
    cmd = [
        "ffmpeg",
        "-v",
        "error",
        "-i",
        str(video_path),
        "-vn",
        "-ac",
        "1",
        "-ar",
        str(sample_rate),
        "-f",
        "s16le",
        "pipe:1",
    ]
    proc = subprocess.run(cmd, capture_output=True, check=True)
    pcm = np.frombuffer(proc.stdout, dtype=np.int16).astype(np.float32)
    if pcm.size < sample_rate:
        return np.zeros(1, dtype=np.float32)

    usable = (pcm.size // sample_rate) * sample_rate
    frames = pcm[:usable].reshape(-1, sample_rate)
    rms = np.sqrt(np.mean(frames**2, axis=1) + 1e-8)
    return rms


def compute_chat_scores_per_second(
    chat_messages: list[ChatMessage],
    slice_offset_sec: float,
    total_seconds: int,
) -> np.ndarray:
    """Compute per-second chat excitement density within the ingested slice."""
    scores = np.zeros(max(1, total_seconds), dtype=np.float32)
    if not chat_messages:
        return scores
    for msg in chat_messages:
        rel_sec = int(msg.timestamp_sec - slice_offset_sec)
        if 0 <= rel_sec < total_seconds:
            weight = 1.0 + (1.5 if _HYPE_WORDS.search(msg.text) else 0.0)
            scores[rel_sec] += weight
    return scores


def transcribe_with_word_timestamps(
    video_path: Path,
    model_size: str = "tiny.en",
) -> list[TranscriptSegment]:
    """Run local CPU faster-whisper to obtain segments and word-level timestamps."""
    from faster_whisper import WhisperModel

    logger.info("Transcribing %s with faster-whisper (%s)...", video_path.name, model_size)
    model = WhisperModel(model_size, device="cpu", compute_type="int8")
    segments_iter, _ = model.transcribe(
        str(video_path),
        word_timestamps=True,
        vad_filter=True,
    )
    results: list[TranscriptSegment] = []
    for seg in segments_iter:
        words = [
            TranscriptWord(
                word=w.word.strip(),
                start=float(w.start),
                end=float(w.end),
            )
            for w in (seg.words or [])
            if w.word.strip()
        ]
        results.append(
            TranscriptSegment(
                start=float(seg.start),
                end=float(seg.end),
                text=seg.text.strip(),
                words=words,
            )
        )
    return results


def _zscore(arr: np.ndarray) -> np.ndarray:
    if arr.size == 0:
        return arr
    std = float(np.std(arr))
    if std < 1e-6:
        return np.zeros_like(arr)
    return (arr - float(np.mean(arr))) / std


def snap_window_to_bounds(
    peak_sec: float,
    total_duration: float,
    segments: list[TranscriptSegment],
    min_sec: float,
    max_sec: float,
) -> tuple[float, float]:
    """Build a [start, end] clip strictly within [min_sec, max_sec] aligned to speech."""
    target_len = (min_sec + max_sec) / 2.0
    start = max(0.0, peak_sec - target_len * 0.45)
    end = min(total_duration, start + target_len)

    # Align start to nearest segment start if close
    for seg in segments:
        if abs(seg.start - start) <= 2.0 and (end - seg.start) <= max_sec:
            start = max(0.0, seg.start - 0.15)
            break

    # Align end to a segment end within [min_sec, max_sec]
    best_end = end
    for seg in segments:
        dur = seg.end - start
        if min_sec <= dur <= max_sec:
            best_end = min(total_duration, seg.end + 0.15)
            if dur >= (min_sec + max_sec) / 2.0:
                break
    end = best_end

    # Enforce strict [min_sec, max_sec] bounds
    dur = end - start
    if dur < min_sec:
        end = min(total_duration, start + min_sec)
        if end - start < min_sec:
            start = max(0.0, end - min_sec)
    elif dur > max_sec:
        end = start + max_sec

    return round(start, 2), round(end, 2)


def _words_in_window(
    segments: list[TranscriptSegment], start_sec: float, end_sec: float
) -> tuple[list[TranscriptWord], str]:
    words: list[TranscriptWord] = []
    texts: list[str] = []
    for seg in segments:
        if seg.end < start_sec or seg.start > end_sec:
            continue
        texts.append(seg.text)
        for w in seg.words:
            if w.end >= start_sec and w.start <= end_sec:
                words.append(
                    TranscriptWord(
                        word=w.word,
                        start=max(0.0, round(w.start - start_sec, 3)),
                        end=min(end_sec - start_sec, round(w.end - start_sec, 3)),
                    )
                )
    return words, " ".join(texts).strip()


def _fallback_hook_title(transcript_text: str, meta: StreamMetadata) -> str:
    clean = re.sub(r"\s+", " ", transcript_text).strip()
    if clean:
        snippet = clean[:52].rstrip(" ,.;:-")
        if len(clean) > 52:
            snippet += "..."
        return f"{snippet} #Shorts"
    base = meta.title[:50].strip()
    return f"{base} #Shorts"


def _enrich_with_gemini_free(
    candidates: list[HighlightCandidate],
    snippets: list[str],
    meta: StreamMetadata,
    api_key: Optional[str],
) -> None:
    """Optional free Google AI Studio Gemini pass to craft viral titles & tags."""
    if not api_key or not candidates:
        return
    try:
        items = [
            {
                "index": i,
                "duration_sec": c.duration_sec,
                "score": round(c.score, 2),
                "transcript": snippets[i][:400],
            }
            for i, c in enumerate(candidates[:5])
        ]
        prompt = (
            f"Stream title: {meta.title}\nChannel: {meta.channel}\n"
            "Pick catchy YouTube Shorts / Instagram Reels metadata for each candidate clip.\n"
            "Return ONLY a JSON array of objects with keys: index (int), hook_title (<=55 chars, no quotes), "
            "description (<=150 chars), tags (array of 4 lowercase tags without #).\n"
            f"Candidates: {json.dumps(items)}"
        )
        url = (
            "https://generativelanguage.googleapis.com/v1beta/models/"
            f"gemini-2.5-flash:generateContent?key={api_key}"
        )
        resp = requests.post(
            url,
            json={"contents": [{"parts": [{"text": prompt}]}]},
            timeout=20,
        )
        resp.raise_for_status()
        raw_text = resp.json()["candidates"][0]["content"]["parts"][0]["text"]
        match = re.search(r"\[.*\]", raw_text, re.DOTALL)
        if not match:
            return
        parsed = json.loads(match.group(0))
        for entry in parsed:
            idx = int(entry.get("index", -1))
            if 0 <= idx < len(candidates):
                title = str(entry.get("hook_title") or "").strip()[:70]
                if title:
                    candidates[idx].hook_title = (
                        title if "#shorts" in title.lower() else f"{title} #Shorts"
                    )
                desc = str(entry.get("description") or "").strip()
                if desc:
                    candidates[idx].description = desc
                tags = entry.get("tags") or []
                if isinstance(tags, list) and tags:
                    candidates[idx].tags = [str(t).lstrip("#").strip() for t in tags[:6]]
    except Exception as exc:
        logger.warning("Gemini free hook enrichment skipped: %s", exc)


def rank_highlights(
    video_path: Path,
    meta: StreamMetadata,
    slice_offset_sec: float,
    chat_messages: list[ChatMessage],
    settings: PipelineSettings,
    max_candidates: int = 12,
) -> list[HighlightCandidate]:
    """Score and return non-overlapping 15-20s highlight candidates."""
    duration = probe_duration_seconds(video_path)
    if duration < settings.min_clip_seconds:
        logger.warning("Slice too short (%.1fs) to extract highlights.", duration)
        return []

    rms = compute_audio_rms_per_second(video_path)
    n_secs = len(rms)
    audio_z = _zscore(rms)
    chat_raw = compute_chat_scores_per_second(chat_messages, slice_offset_sec, n_secs)
    chat_z = _zscore(chat_raw)

    segments = transcribe_with_word_timestamps(
        video_path, model_size=settings.whisper_model
    )

    speech_bonus = np.zeros(n_secs, dtype=np.float32)
    for seg in segments:
        s_idx = max(0, min(n_secs - 1, int(seg.start)))
        e_idx = max(s_idx, min(n_secs - 1, int(seg.end)))
        bonus = 0.6 + (0.9 if _HYPE_WORDS.search(seg.text) else 0.0)
        if "?" in seg.text or "!" in seg.text:
            bonus += 0.4
        speech_bonus[s_idx : e_idx + 1] = np.maximum(
            speech_bonus[s_idx : e_idx + 1], bonus
        )

    # Combined second-by-second excitement curve smoothed with a 5s rolling window
    combined = (1.1 * audio_z) + (1.4 * chat_z) + speech_bonus
    kernel = np.ones(5, dtype=np.float32) / 5.0
    smoothed = np.convolve(combined, kernel, mode="same")

    # Greedy peak picking separated by effective gap so multi-clip runs find N clips
    order = np.argsort(-smoothed)
    chosen_peaks: list[int] = []
    target_clips = max(5, max_candidates)
    adaptive_gap = max(
        settings.max_clip_seconds + 2.0,
        duration / float(target_clips + 1),
    )
    min_gap = int(min(settings.min_clip_gap_seconds, adaptive_gap))
    for sec in order:
        sec_int = int(sec)
        if all(abs(sec_int - p) >= min_gap for p in chosen_peaks):
            chosen_peaks.append(sec_int)
        if len(chosen_peaks) >= max_candidates:
            break

    candidates: list[HighlightCandidate] = []
    snippets: list[str] = []
    for peak in chosen_peaks:
        start_sec, end_sec = snap_window_to_bounds(
            peak_sec=float(peak),
            total_duration=duration,
            segments=segments,
            min_sec=settings.min_clip_seconds,
            max_sec=settings.max_clip_seconds,
        )
        words, text = _words_in_window(segments, start_sec, end_sec)
        score = float(smoothed[peak])
        reason_parts = [f"audio_z={audio_z[peak]:.2f}"]
        if chat_raw.sum() > 0:
            reason_parts.append(f"chat_z={chat_z[peak]:.2f}")
        if text:
            reason_parts.append("speech")

        candidates.append(
            HighlightCandidate(
                start_sec=start_sec,
                end_sec=end_sec,
                global_start_sec=round(slice_offset_sec + start_sec, 2),
                global_end_sec=round(slice_offset_sec + end_sec, 2),
                score=score,
                reason=", ".join(reason_parts),
                hook_title=_fallback_hook_title(text, meta),
                description=f"Highlight from {meta.channel or 'Live Stream'} | {meta.title[:90]} #Shorts #Reels",
                tags=["shorts", "reels", "livestream", "highlights"],
                words=words,
            )
        )
        snippets.append(text)

    _enrich_with_gemini_free(candidates, snippets, meta, settings.gemini_api_key)
    candidates.sort(key=lambda c: c.score, reverse=True)
    return candidates

