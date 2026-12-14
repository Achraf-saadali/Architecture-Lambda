"""Filesystem helpers for publishing complete data views."""
from __future__ import annotations

import os
import shutil
from pathlib import Path


def publish_directory(tmp: Path, final: Path) -> None:
    """Publish a completed directory, restoring the previous view on failure.

    Spark writes to a sibling temporary directory. Renames are atomic on the
    same POSIX filesystem. The old view is retained until the new view is in
    place; if promotion fails, the previous view is restored.
    """
    tmp = Path(tmp)
    final = Path(final)
    old = final.with_name(final.name + ".old")

    if not tmp.is_dir():
        raise FileNotFoundError(f"Temporary publication directory is missing: {tmp}")

    final.parent.mkdir(parents=True, exist_ok=True)

    # Recover an interrupted previous run before starting another publication.
    if not final.exists() and old.exists():
        os.replace(old, final)
    elif old.exists():
        shutil.rmtree(old)

    moved_old = False
    try:
        if final.exists():
            os.replace(final, old)
            moved_old = True
        os.replace(tmp, final)
    except Exception:
        # Do not leave readers with no published directory after a failed swap.
        if moved_old and old.exists() and not final.exists():
            os.replace(old, final)
        raise
    else:
        if old.exists():
            shutil.rmtree(old, ignore_errors=True)
