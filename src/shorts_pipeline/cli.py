"""CLI entrypoint for local testing, Oracle Free VM, and GitHub Actions."""

from __future__ import annotations

import argparse
import logging
import sys

from shorts_pipeline.config import PipelineSettings
from shorts_pipeline.models import RenderMode
from shorts_pipeline.pipeline import clear_stream, run_once, set_stream


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    parser = argparse.ArgumentParser(
        prog="shorts-pipeline",
        description="Automated zero-cost YouTube Live -> 9:16 Shorts & Reels pipeline",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_set = sub.add_parser("set-stream", help="Set the active YouTube Live URL")
    p_set.add_argument("url", help="Public YouTube Live or VOD URL")

    sub.add_parser("clear-stream", help="Stop monitoring the current active stream")

    p_run = sub.add_parser("run", help="Ingest, extract 15-20s 9:16 highlights, and publish")
    p_run.add_argument("--url", default="", help="Optional stream URL override")
    p_run.add_argument("--max-clips", type=int, default=None, help="Max clips to generate this run (1-200)")
    p_run.add_argument("--min-clip", type=float, default=None, help="Minimum clip length in seconds (default: 15.0)")
    p_run.add_argument("--max-clip", type=float, default=None, help="Maximum clip length in seconds (default: 20.0)")
    p_run.add_argument("--workers", type=int, default=None, help="Simultaneous render workers (1-4)")
    p_run.add_argument(
        "--render-mode",
        choices=[m.value for m in RenderMode],
        default=None,
        help="9:16 framing mode (smart_crop, blur_bg, center_crop)",
    )
    p_run.add_argument("--dry-run", action="store_true", help="Render clip(s) to output/ without uploading")

    p_serve = sub.add_parser("serve", help="Run localhost web UI to paste YouTube links & cut Shorts")
    p_serve.add_argument("--host", default="127.0.0.1", help="Host to bind (default: 127.0.0.1)")
    p_serve.add_argument("--port", type=int, default=8000, help="Port to listen on (default: 8000)")

    args = parser.parse_args(argv)
    settings = PipelineSettings()

    if args.command == "set-stream":
        set_stream(settings, args.url)
        return 0

    if args.command == "clear-stream":
        clear_stream(settings)
        return 0

    if args.command == "serve":
        import uvicorn
        from shorts_pipeline.web import create_app

        app = create_app(settings)
        uvicorn.run(app, host=args.host, port=args.port, log_level="info")
        return 0

    if args.command == "run":
        if args.dry_run:
            settings.dry_run = True
        if args.max_clips is not None:
            settings.max_clips_per_run = args.max_clips
        if args.min_clip is not None:
            settings.min_clip_seconds = args.min_clip
        if args.max_clip is not None:
            settings.max_clip_seconds = args.max_clip
        if args.workers is not None:
            settings.render_workers = args.workers
        if args.render_mode is not None:
            settings.render_mode = RenderMode(args.render_mode)
        records = run_once(settings, override_url=args.url or None)
        logging.getLogger(__name__).info("Completed run with %d clip(s).", len(records))
        return 0

    return 1


if __name__ == "__main__":
    sys.exit(main())
