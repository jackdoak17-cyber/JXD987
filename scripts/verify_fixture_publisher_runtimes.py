"""Validate the deployed publisher references against one approved source file."""
from __future__ import annotations

import argparse
import hashlib
from pathlib import Path
import re

CORE = "/scripts/vps/run_p3_fixture_core.sh"
DEDICATED = "/scripts/vps/run_fixture_delivery_publisher.sh"
PUBLISHER = Path("scripts/refresh_fixture_delivery.py")
MANIFEST = Path("scripts/vps/runtime_manifest.sha1")
ALGORITHM = 'PROJECTION_ALGORITHM_VERSION = "fixture-delivery-v7-strict-prematch"'


def verify_runtime(root: Path, expected: bytes) -> None:
    manifest = (root / MANIFEST).read_text().splitlines()
    entries = [line.split() for line in manifest if line.split()[-1:] == [str(PUBLISHER)]]
    actual = (root / PUBLISHER).read_bytes()
    if actual != expected or entries != [[hashlib.sha1(actual).hexdigest(), str(PUBLISHER)]]:
        raise ValueError(f"fixture publisher differs from the approved source or manifest: {root}")


def verify_cron(schedule: str, expected: bytes) -> None:
    scheduled_core, fallback_core, dedicated = [], [], []
    for line in schedule.splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        core = re.findall(r"(/[^\s=;&|'\"<>]+)" + re.escape(CORE), line)
        writer = re.findall(r"(/[^\s=;&|'\"<>]+)" + re.escape(DEDICATED), line)
        if CORE in line or DEDICATED in line:
            if len(core) != 1 or len(writer) > 1:
                raise ValueError("unrecognized fixture publisher cron reference")
            if writer:
                if f"FIXTURE_DELIVERY_RECOVERY_CORE_WRAPPER={core[0]}{CORE}" not in line:
                    raise ValueError("dedicated publisher has no explicit fallback runtime")
                dedicated.append(Path(writer[0]))
                fallback_core.append(Path(core[0]))
            else:
                scheduled_core.append(Path(core[0]))
    if len(scheduled_core) != 1 or len(dedicated) != 2:
        raise ValueError("expected one scheduled core and two dedicated entries")
    if set(fallback_core) != set(scheduled_core):
        raise ValueError("fallback core differs from the regular core runtime")
    for root in set(scheduled_core + dedicated):
        verify_runtime(root, expected)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--approved-publisher", type=Path, required=True)
    parser.add_argument("--runtime", type=Path)
    parser.add_argument("--cron", type=Path)
    options = parser.parse_args()
    if (options.runtime is None) == (options.cron is None):
        parser.error("supply exactly one of --runtime or --cron")
    expected = options.approved_publisher.read_bytes()
    if ALGORITHM.encode() not in expected.splitlines():
        raise SystemExit("approved publisher does not declare the admitted pre-match algorithm")
    if options.cron is not None:
        verify_cron(options.cron.read_text(), expected)
    else:
        verify_runtime(options.runtime, expected)
    print("Fixture publisher layout and approved bytes verified")


if __name__ == "__main__":
    main()
