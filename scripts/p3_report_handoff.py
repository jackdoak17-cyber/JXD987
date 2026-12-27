#!/usr/bin/env python3
"""Publish complete provider reports and retain failed-fetch evidence."""

from __future__ import annotations

import argparse
import json
import os
import stat
import tempfile
import time
from pathlib import Path
from typing import Any


def write_report_atomic(path: Path, report: dict[str, Any]) -> None:
    """Leave the previous complete JSON readable until the new report is ready."""
    payload = json.dumps(report, indent=2)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    temp_path = Path(temp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            if path.exists():
                os.fchmod(handle.fileno(), stat.S_IMODE(path.stat().st_mode))
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp_path, path)
    finally:
        temp_path.unlink(missing_ok=True)


def write_rejected_report(path: Path, report: dict[str, Any], reason: str) -> Path:
    """Keep the latest refused report for diagnosis, under a name no stage reuses."""
    rejected = path.with_name(f"{path.stem}.rejected{path.suffix}")
    write_report_atomic(rejected, {**report, "rejected": True, "rejection_reason": reason})
    return rejected


def archive_failed_report(path: Path) -> Path | None:
    """Fail closed after a fetch error while retaining the prior report for audit."""
    if not path.exists():
        return None
    archive = path.with_name(f"{path.name}.failed-{time.time_ns()}-{os.getpid()}")
    os.replace(path, archive)
    return archive


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive-failed", type=Path, required=True)
    args = parser.parse_args()
    archive_failed_report(args.archive_failed)


if __name__ == "__main__":
    main()
