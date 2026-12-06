"""Wrapper around yt_dlp.main() that honors SSL_CERT_FILE alongside certifi."""

from __future__ import annotations

import os
import sys

from shorts_pipeline.utils import get_combined_ca_bundle


def main() -> None:
    import certifi
    import yt_dlp

    ca_bundle = get_combined_ca_bundle()
    if ca_bundle is not None:
        ca_str = str(ca_bundle)
        certifi.where = lambda: ca_str  # type: ignore[assignment]
        os.environ["SSL_CERT_FILE"] = ca_str
        os.environ["REQUESTS_CA_BUNDLE"] = ca_str

    yt_dlp.main(sys.argv[1:])


if __name__ == "__main__":
    main()
