"""Runtime environment helpers (e.g., Windows WinGet FFmpeg PATH discovery)."""

from __future__ import annotations

import os
import shutil
import sys
import tempfile
from pathlib import Path
from typing import Optional


def get_combined_ca_bundle() -> Optional[Path]:
    """Return a combined certifi + SSL_CERT_FILE PEM path when SSL_CERT_FILE is set."""
    extra_ca = os.environ.get("SSL_CERT_FILE", "").strip()
    if not extra_ca or not Path(extra_ca).is_file():
        return None
    target = Path(tempfile.gettempdir()) / "shorts_pipeline_combined_ca.pem"
    if Path(extra_ca).resolve() == target.resolve():
        return target
    try:
        import certifi
        base_pem = Path(certifi.where()).read_text(encoding="utf-8")
    except Exception:
        return Path(extra_ca)

    extra_pem = Path(extra_ca).read_text(encoding="utf-8")
    target.write_text(base_pem + "\n" + extra_pem + "\n", encoding="utf-8")
    return target


def ensure_ffmpeg_on_path() -> None:
    """Ensure ffmpeg, ffprobe, and venv Scripts are discoverable on PATH."""
    scripts_dir = str(Path(sys.executable).resolve().parent)
    current_path = os.environ.get("PATH", "")
    if scripts_dir not in current_path:
        os.environ["PATH"] = os.pathsep.join([scripts_dir, current_path])

    if shutil.which("ffmpeg") and shutil.which("ffprobe"):
        return

    if os.name != "nt":
        return

    local_app_data = os.environ.get("LOCALAPPDATA", "")
    candidates: list[Path] = []
    if local_app_data:
        winget_links = Path(local_app_data) / "Microsoft" / "WinGet" / "Links"
        if winget_links.exists():
            candidates.append(winget_links)
        winget_pkgs = Path(local_app_data) / "Microsoft" / "WinGet" / "Packages"
        if winget_pkgs.exists():
            for pkg in winget_pkgs.glob("Gyan.FFmpeg*"):
                for bin_dir in pkg.glob("**/bin"):
                    if (bin_dir / "ffmpeg.exe").exists():
                        candidates.append(bin_dir)

    program_files = os.environ.get("ProgramFiles", r"C:\Program Files")
    nodejs_dir = Path(program_files) / "nodejs"
    if (nodejs_dir / "node.exe").exists():
        candidates.append(nodejs_dir)

    extra_paths = [str(p) for p in candidates if str(p) not in os.environ.get("PATH", "")]
    if extra_paths:
        os.environ["PATH"] = os.pathsep.join(extra_paths + [os.environ.get("PATH", "")])

