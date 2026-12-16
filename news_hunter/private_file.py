"""Owner-only, atomic file writes.

Shared by the modules that persist private state on the runner: the Brasil
Energia session cache (brasilenergia_auth) and the Google News guard's state
file (gnews_guard).
"""
from __future__ import annotations

import os
from pathlib import Path


def atomic_private_write(path: Path, text: str, *, private_parent: bool = False) -> None:
    """Write `text` to `path` readable by the owner only, atomically.

    The file is created 0600 from the start (os.open with a mode, never
    write-then-chmod, so there is no window where it is world-readable) under a
    temporary name, `.<name>.<pid>.tmp`, and moved into place with os.replace,
    so a reader never sees a half-written file. The parent directory is made
    0700 when this call creates it, or when `private_parent` says it is a
    dedicated directory; a shared parent (the repo root) is never chmod'ed.
    """
    parent = path.parent
    created = not parent.exists()
    if created:
        parent.mkdir(parents=True, exist_ok=True)
    if created or private_parent:
        try:
            os.chmod(parent, 0o700)
        except OSError:
            pass
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:  # a leftover tmp would keep its old mode: O_CREAT's mode only applies on creation
        os.unlink(tmp)
    except FileNotFoundError:
        pass
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
