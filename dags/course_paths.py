from __future__ import annotations

import os
from pathlib import PurePosixPath, PureWindowsPath


def require_host_path(*parts: str) -> str:
    """Build an absolute host path suitable for a Docker SDK bind mount."""
    root = os.getenv("COURSE_HOST_ROOT", "").strip()
    if not root:
        raise RuntimeError(
            "COURSE_HOST_ROOT is missing. Start the stack through scripts/start.ps1 "
            "or export the absolute course root before running Docker Compose."
        )

    windows_root = PureWindowsPath(root)
    path_type = PureWindowsPath if windows_root.drive else PurePosixPath
    result = path_type(root).joinpath(*parts)

    if not result.is_absolute():
        raise RuntimeError(f"COURSE_HOST_ROOT must be absolute, got: {root!r}")

    return str(result)
