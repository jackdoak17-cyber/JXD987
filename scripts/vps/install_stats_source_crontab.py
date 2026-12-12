#!/usr/bin/env python3
"""Source-only cron CAS while the bounded source and canonical locks are held."""

from contextlib import ExitStack
import fcntl
import os
from pathlib import Path
import re
import subprocess
import sys

import install_leaderboard_worker_crontab as guard


SUPERVISOR = Path("/var/lock/stats-reconciliation-supervisor.lock")
HOLD = Path("/var/lib/oddssearch/leaderboard-locks/cron-transition.hold")
SOURCE = b"run_stats_reconciliation.sh"


def validate_switch(before: bytes, after: bytes, old: Path, new: Path) -> None:
    for value in (before, after):
        if len(value) > guard.MAX_BYTES or not value.endswith(b"\n") or b"\r" in value or b"\0" in value:
            raise ValueError("invalid bounded crontab snapshot")
    left, right = before.splitlines(keepends=True), after.splitlines(keepends=True)
    if len(left) != len(right):
        raise ValueError("crontab line count changed")
    source_count = worker_count = 0
    for a, b in zip(left, right, strict=True):
        if SOURCE in a or SOURCE in b:
            first, second = guard.SOURCE_LINE.fullmatch(a), guard.SOURCE_LINE.fullmatch(b)
            if (not first or not second or first[2] != os.fsencode(old)
                    or second[2] != os.fsencode(new)
                    or first[1] != second[1] or first[3] != second[3]):
                raise ValueError("source cadence, arguments or exact root changed")
            source_count += 1
        elif a != b:
            raise ValueError("unrelated cron byte changed")
        elif guard.WORKER in a:
            if not guard.LINE.fullmatch(a):
                raise ValueError("unchanged worker entry is not canonical")
            worker_count += 1
    if (source_count, worker_count) != (1, 1):
        raise ValueError("one source and one unchanged worker entry required")


def no_source_processes(proc_root: Path = Path("/proc")) -> None:
    if not proc_root.is_dir():
        raise ValueError("process inspection unavailable")
    names = {"run_stats_reconciliation.sh", "reconcile_stats_provider_queue.py",
             "postmatch_fixture_detail_delivery.py"}
    for proc in proc_root.iterdir():
        if not proc.name.isdigit():
            continue
        try:
            args = (proc / "cmdline").read_bytes().split(b"\0")
        except FileNotFoundError:
            continue
        for arg in args[:4]:
            if arg in (b"-c", b"-m"):
                break
            if Path(os.fsdecode(arg)).name in names:
                raise ValueError("source supervisor or provider child remains active")


def marker_bytes(before_sha: str, after_sha: str) -> bytes:
    return f"source-cron {before_sha} {after_sha}\n".encode("ascii")


def write_marker(value: bytes) -> None:
    fd = os.open(HOLD, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    try:
        os.write(fd, value)
        os.fsync(fd)
    finally:
        os.close(fd)
    guard.sync_directory(HOLD)


def clear_marker(value: bytes, owner: int) -> None:
    if guard.read_private(HOLD, owner) != value:
        raise ValueError("source transition hold changed")
    HOLD.unlink()
    guard.sync_directory(HOLD)


def execute(action: str, before_sha: str, after_sha: str, reviewed: Path,
            old: Path, new: Path, *, owner=None, read=guard.read_crontab,
            write=guard.write_crontab, acquire=guard.acquire_barrier,
            process_check=no_source_processes) -> str:
    owner = os.geteuid() if owner is None else owner
    if action not in ("install", "recover") or not all(
            re.fullmatch(r"[0-9a-f]{64}", value) for value in (before_sha, after_sha)):
        raise ValueError("invalid source transition action or digests")
    if (old == new or not old.is_absolute() or not new.is_absolute()
            or old.resolve(strict=True) != old or new.resolve(strict=True) != new):
        raise ValueError("source release roots must be distinct canonical directories")
    guard.verify_endpoint(old)
    guard.verify_endpoint(new)
    value = marker_bytes(before_sha, after_sha)
    with ExitStack() as stack:
        held = acquire(stack, guard.HOST, owner)
        source_fd = guard.open_lock(stack, SUPERVISOR, owner, legacy_lock=True)
        if source_fd in held.values():
            raise ValueError("supervisor aliases a transition lock")
        fcntl.flock(source_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        guard.recheck_barrier(held, guard.HOST, owner)
        process_check()
        if action == "install":
            if HOLD.exists() or HOLD.is_symlink():
                raise ValueError("unresolved source transition hold")
            target = guard.read_private(reviewed, owner)
            frozen = read()
            if guard.digest(frozen) != before_sha or guard.digest(target) != after_sha:
                raise ValueError("reviewed cron digest changed")
            validate_switch(frozen, target, old, new)
            write_marker(value)
            if read() != frozen:
                raise ValueError("cron changed before source install; hold retained")
            status, actual = write(target)
            if status or actual != target:
                if actual == target:
                    restore_status, restored = write(frozen)
                    if restore_status == 0 and restored == frozen:
                        clear_marker(value, owner)
                elif actual == frozen:
                    clear_marker(value, owner)
                raise ValueError("source cron install failed; restored if exact, otherwise held")
            guard.recheck_barrier(held, guard.HOST, owner)
            process_check()
            if read() != target:
                raise ValueError("source cron changed after install; hold retained")
            clear_marker(value, owner)
            return "installed"
        if guard.read_private(HOLD, owner) != value:
            raise ValueError("source transition hold does not match")
        frozen = guard.read_private(reviewed, owner)
        current = read()
        if guard.digest(frozen) != before_sha:
            raise ValueError("reviewed frozen cron digest changed")
        if current != frozen:
            if guard.digest(current) != after_sha:
                raise ValueError("unrecognized source cron; hold retained")
            validate_switch(frozen, current, old, new)
            status, actual = write(frozen)
            if status or actual != frozen:
                raise ValueError("source cron recovery uncertain; hold retained")
        guard.recheck_barrier(held, guard.HOST, owner)
        process_check()
        if read() != frozen:
            raise ValueError("source cron changed during recovery; hold retained")
        clear_marker(value, owner)
        return "recovered"


if __name__ == "__main__":
    try:
        if os.geteuid() != 0 or len(sys.argv) != 7:
            raise ValueError("root and six transition arguments required")
        print(execute(sys.argv[1], sys.argv[2], sys.argv[3], Path(sys.argv[4]),
                      Path(sys.argv[5]), Path(sys.argv[6])))
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        sys.exit(f"source-only cron transition stopped: {error}")
