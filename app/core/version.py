from __future__ import annotations

import os
import re

HEX40_PATTERN = re.compile(r"^[0-9a-fA-F]{40}$")


def get_app_git_sha() -> str:
    raw = os.environ.get("APP_GIT_SHA", "unknown").strip()
    return raw or "unknown"


def get_app_short_sha() -> str:
    sha = get_app_git_sha()
    if HEX40_PATTERN.fullmatch(sha):
        return sha[:8]
    return sha[:12] if sha else "unknown"


def get_app_build_time() -> str:
    raw = os.environ.get("APP_BUILD_TIME", "unknown").strip()
    return raw or "unknown"


def get_version_info() -> dict[str, str]:
    sha = get_app_git_sha()
    return {
        "current_sha": sha,
        "current_short_sha": get_app_short_sha(),
        "build_time": get_app_build_time(),
    }
