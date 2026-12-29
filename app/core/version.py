from __future__ import annotations

import os
import re

HEX40_PATTERN = re.compile(r"^[0-9a-fA-F]{40}$")
SEMVER_TAG_PATTERN = re.compile(r"^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$", re.ASCII)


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


def get_raw_app_version() -> str:
    raw = os.environ.get("APP_VERSION", "").strip()
    if not raw or raw.lower() == "unknown":
        return ""
    return raw


def is_exact_semver_tag(version: str) -> bool:
    return bool(SEMVER_TAG_PATTERN.fullmatch((version or "").strip()))


def get_app_version() -> str:
    raw = get_raw_app_version()
    if raw:
        return raw
    sha = get_app_git_sha()
    if HEX40_PATTERN.fullmatch(sha):
        return f"dev+{sha[:8]}"
    return "unknown"


def get_version_info() -> dict[str, str]:
    sha = get_app_git_sha()
    return {
        "current_version": get_app_version(),
        "current_sha": sha,
        "current_short_sha": get_app_short_sha(),
        "build_time": get_app_build_time(),
    }
