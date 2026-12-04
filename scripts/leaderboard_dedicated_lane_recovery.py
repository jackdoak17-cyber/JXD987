#!/usr/bin/env python3
"""Crash-safe acknowledgement for one completed dedicated-lane run."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
from pathlib import Path
import re
import stat
import tempfile


RECEIPT_ID = re.compile(r"^\d{8}T\d{6}Z-[0-9a-f]{16}$")


def read_private_json(path: Path) -> dict:
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(descriptor, encoding="utf-8") as source:
        info = os.fstat(source.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_mode & 0o077:
            raise RuntimeError(f"untrusted recovery input: {path.name}")
        value = json.load(source)
    if not isinstance(value, dict):
        raise RuntimeError(f"invalid recovery input: {path.name}")
    return value


def write_private_json(path: Path, value: dict) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        os.fchmod(descriptor, 0o600)
        with os.fdopen(descriptor, "w", encoding="utf-8") as target:
            json.dump(value, target, sort_keys=True)
            target.write("\n")
            target.flush()
            os.fsync(target.fileno())
        os.replace(temporary, path)
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass


def recover(
    *, quarantine: Path, receipt: Path, last_run: Path, receipt_id: str,
    run_id: int, release_sha: str, database_evidence: dict,
    fail_after: str | None = None,
) -> dict:
    marker = read_private_json(quarantine)
    valid_markers = (
        {"receipt_id": receipt_id, "state": "worker_started"},
        {
            "receipt_id": receipt_id, "state": "worker_completed",
            "run_id": run_id, "release_sha": release_sha,
        },
    )
    if marker not in valid_markers:
        raise RuntimeError("quarantine identity changed")
    if not RECEIPT_ID.fullmatch(receipt_id) or run_id <= 0:
        raise RuntimeError("exact receipt and run identity are required")
    run = database_evidence.get("run") or {}
    binding = database_evidence.get("receipt_binding") or {}
    allowed_failure = database_evidence.get("acknowledged_failure")
    failure_matches = (
        (run.get("failed_count") == 0 and run.get("failure_summary") is None)
        or (
            run.get("failed_count") == 1
            and isinstance(allowed_failure, str)
            and run.get("failure_summary") == allowed_failure
        )
    )
    if not (
        database_evidence.get("ok") is True
        and database_evidence.get("mode") == "recover"
        and run.get("run_id") == run_id
        and run.get("release_sha") == release_sha
        and failure_matches
        and run.get("claimed_count") == run.get("succeeded_count")
        and run.get("resource_window_finished_at")
        and binding.get("exact") is True
        and binding.get("receipt_id") == receipt_id
        and binding.get("run_id") == run_id
    ):
        raise RuntimeError("database recovery evidence does not match the completed run")
    if receipt.exists() or receipt.is_symlink():
        document = read_private_json(receipt)
        if not (
            document.get("ok") is True
            and document.get("recovered") is True
            and document.get("receipt_id") == receipt_id
            and document.get("run_id") == run_id
            and document.get("release_sha") == release_sha
            and document.get("acknowledged_failure") == allowed_failure
            and isinstance(document.get("finished_at"), str)
        ):
            raise RuntimeError("existing recovery receipt does not match this run")
        finished_at = document["finished_at"]
    else:
        finished_at = dt.datetime.now(dt.timezone.utc).isoformat().replace("+00:00", "Z")
        document = {
            "ok": True,
            "recovered": True,
            "receipt_id": receipt_id,
            "run_id": run_id,
            "release_sha": release_sha,
            "finished_at": finished_at,
            "database_recovery": database_evidence,
            "acknowledged_failure": allowed_failure,
        }
        write_private_json(receipt, document)
    if fail_after == "receipt":
        raise RuntimeError("injected crash after receipt")
    write_private_json(last_run, {
        "receipt_id": receipt_id,
        "run_id": run_id,
        "finished_at": finished_at,
        "recovered": True,
    })
    if fail_after == "last_run":
        raise RuntimeError("injected crash after last-run")

    # Re-read immediately before the final acknowledgement. A retry is safe:
    # the durable receipt and last-run files are replaced atomically, while the
    # quarantine remains the sole fence until this unlink succeeds.
    if read_private_json(quarantine) != marker:
        raise RuntimeError("quarantine changed before final acknowledgement")
    quarantine.unlink()
    directory = os.open(quarantine.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)
    return document


def recover_empty(
    *, quarantine: Path, receipt: Path, receipt_id: str,
    database_evidence: dict,
) -> dict:
    """Acknowledge only a proven pre-admission failure, leaving last-run intact."""
    marker = read_private_json(quarantine)
    if marker != {"receipt_id": receipt_id, "state": "worker_started"}:
        raise RuntimeError("pre-admission quarantine identity changed")
    binding = database_evidence.get("receipt_binding") or {}
    database = database_evidence.get("database") or {}
    if not (
        RECEIPT_ID.fullmatch(receipt_id)
        and database_evidence.get("ok") is True
        and database_evidence.get("mode") == "recover-empty"
        and binding == {"exact": True, "receipt_id": receipt_id, "run_id": None}
        and all(database.get(field) == 0 for field in (
            "open_runs", "open_windows", "open_trial_reservations",
            "open_rolling_reservations",
        ))
    ):
        raise RuntimeError("database did not prove zero admitted work")
    if receipt.exists() or receipt.is_symlink():
        document = read_private_json(receipt)
        if not (
            document.get("ok") is True
            and document.get("no_run_admitted") is True
            and document.get("receipt_id") == receipt_id
            and (document.get("database_recovery") or {}).get("receipt_binding")
                == binding
        ):
            raise RuntimeError("existing pre-admission receipt differs")
    else:
        document = {
            "ok": True,
            "no_run_admitted": True,
            "receipt_id": receipt_id,
            "finished_at": dt.datetime.now(dt.timezone.utc).isoformat().replace("+00:00", "Z"),
            "database_recovery": database_evidence,
        }
        write_private_json(receipt, document)
    if read_private_json(quarantine) != marker:
        raise RuntimeError("pre-admission quarantine changed before acknowledgement")
    quarantine.unlink()
    directory = os.open(quarantine.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)
    return document


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--quarantine", required=True)
    parser.add_argument("--receipt", required=True)
    parser.add_argument("--last-run")
    parser.add_argument("--receipt-id", required=True)
    parser.add_argument("--run-id", type=int)
    parser.add_argument("--release-sha")
    parser.add_argument("--database-evidence", required=True)
    parser.add_argument("--empty", action="store_true")
    args = parser.parse_args()
    if args.empty:
        if args.run_id is not None or args.release_sha is not None or args.last_run is not None:
            parser.error("pre-admission recovery rejects run identity and last-run")
        document = recover_empty(
            quarantine=Path(args.quarantine), receipt=Path(args.receipt),
            receipt_id=args.receipt_id,
            database_evidence=read_private_json(Path(args.database_evidence)),
        )
        print(json.dumps({
            "ok": True, "receipt_id": document["receipt_id"],
            "no_run_admitted": True,
        }, sort_keys=True))
        return 0
    if args.run_id is None or args.release_sha is None or args.last_run is None:
        parser.error("completed-run recovery requires run, release and last-run")
    document = recover(
        quarantine=Path(args.quarantine), receipt=Path(args.receipt),
        last_run=Path(args.last_run), receipt_id=args.receipt_id,
        run_id=args.run_id, release_sha=args.release_sha,
        database_evidence=read_private_json(Path(args.database_evidence)),
    )
    print(json.dumps({
        "ok": True, "receipt_id": document["receipt_id"],
        "run_id": document["run_id"], "recovered": True,
    }, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
