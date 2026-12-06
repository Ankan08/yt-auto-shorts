"""Helpers for persisting connected account credentials in local .env (gitignored)."""

from __future__ import annotations

import os
import tempfile
from pathlib import Path
from typing import Optional


def update_env_file(env_path: Path, updates: dict[str, Optional[str]]) -> None:
    """Update or remove KEY=VALUE entries in a .env file atomically."""
    lines: list[str] = []
    if env_path.exists():
        lines = env_path.read_text(encoding="utf-8").splitlines()

    remaining = dict(updates)
    new_lines: list[str] = []

    for line in lines:
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in line:
            new_lines.append(line)
            continue
        key = line.split("=", 1)[0].strip()
        if key in remaining:
            val = remaining.pop(key)
            if val is not None and val != "":
                new_lines.append(f"{key}={val}")
            # If None/empty, omit line to disconnect credential
        else:
            new_lines.append(line)

    for key, val in remaining.items():
        if val is not None and val != "":
            new_lines.append(f"{key}={val}")

    env_path.parent.mkdir(parents=True, exist_ok=True)
    content = "\n".join(new_lines).rstrip("\n") + "\n"
    fd, tmp_path = tempfile.mkstemp(
        dir=str(env_path.parent), prefix=".env_", suffix=".tmp"
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(content)
        os.replace(tmp_path, env_path)
    finally:
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)

