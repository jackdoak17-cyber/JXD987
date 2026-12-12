"""Source-only cron CAS and fail-closed rollback without host writes."""

import importlib.util
from pathlib import Path
import sys

import pytest


SCRIPTS = Path(__file__).resolve().parents[1] / "scripts/vps"
sys.path.insert(0, str(SCRIPTS))
spec = importlib.util.spec_from_file_location("source_cutover", SCRIPTS / "install_stats_source_crontab.py")
cutover = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cutover)


def schedules(old: Path, new: Path, worker: Path) -> tuple[bytes, bytes]:
    source = (
        '*/5 * * * * cd {root} && STATS_TX_URL="$(cat /etc/oddssearch/stats-export-transaction.url)"'
        ' && test -n "$STATS_TX_URL" && SUPABASE_DB_URL_SESSION="$STATS_TX_URL"'
        ' {root}/scripts/vps/run_stats_reconciliation.sh >> /var/log/stats.log 2>&1\n'
    )
    worker_line = (
        f"1-4 * * * * cd {worker} && "
        "LEADERBOARD_SHADOW_ENV_FILE=/etc/oddssearch/leaderboard-dedicated-lane.env "
        f"{worker}/scripts/vps/run_leaderboard_dedicated_lane.sh\n"
    )
    prefix = b"# unrelated byte must remain\n"
    return (prefix + source.format(root=old).encode() + worker_line.encode(),
            prefix + source.format(root=new).encode() + worker_line.encode())


def test_source_switch_changes_one_line_and_preserves_worker(tmp_path):
    old, new, worker = (tmp_path / name for name in ("old", "new", "worker"))
    for path in (old, new, worker):
        path.mkdir()
    before, after = schedules(old, new, worker)
    cutover.validate_switch(before, after, old, new)
    with pytest.raises(ValueError, match="unrelated cron byte"):
        cutover.validate_switch(before, after.replace(b"unrelated byte", b"different byte"), old, new)
    with pytest.raises(ValueError, match="cadence"):
        cutover.validate_switch(before, after.replace(b"*/5 * * * *", b"*/6 * * * *"), old, new)
    with pytest.raises(ValueError, match="one source"):
        cutover.validate_switch(before + before.splitlines(keepends=True)[1], after + after.splitlines(keepends=True)[1], old, new)


def test_failed_install_restores_exact_cron_and_clears_owned_hold(tmp_path, monkeypatch):
    old, new, worker = (tmp_path / name for name in ("old", "new", "worker"))
    for path in (old, new, worker):
        path.mkdir()
    before, after = schedules(old, new, worker)
    target = tmp_path / "reviewed"
    target.write_bytes(after)
    target.chmod(0o600)
    hold = tmp_path / "cron-transition.hold"
    monkeypatch.setattr(cutover, "HOLD", hold)
    monkeypatch.setattr(cutover.guard, "verify_endpoint", lambda _path: None)
    monkeypatch.setattr(cutover.guard, "open_lock", lambda *_args, **_kwargs: 9)
    monkeypatch.setattr(cutover.guard, "recheck_barrier", lambda *_args: None)
    monkeypatch.setattr(cutover.guard, "sync_directory", lambda *_args: None)
    monkeypatch.setattr(cutover.fcntl, "flock", lambda *_args: None)
    current = before
    writes = []

    def read():
        return current

    def write(value):
        nonlocal current
        writes.append(value)
        current = value
        return (1 if len(writes) == 1 else 0), current

    kwargs = dict(owner=tmp_path.stat().st_uid, read=read, write=write,
                  acquire=lambda *_args: {}, process_check=lambda: None)
    with pytest.raises(ValueError, match="install failed"):
        cutover.execute("install", cutover.guard.digest(before), cutover.guard.digest(after),
                        target, old, new, **kwargs)
    assert writes == [after, before]
    assert current == before
    assert not hold.exists()
    writes.clear()

    def good_write(value):
        nonlocal current
        current = value
        return 0, current

    kwargs["write"] = good_write
    assert cutover.execute("install", cutover.guard.digest(before), cutover.guard.digest(after),
                           target, old, new, **kwargs) == "installed"
    assert current == after and not hold.exists()


def test_uncertain_result_holds_cron_until_exact_recovery(tmp_path, monkeypatch):
    old, new, worker = (tmp_path / name for name in ("old", "new", "worker"))
    for path in (old, new, worker):
        path.mkdir()
    before, after = schedules(old, new, worker)
    target = tmp_path / "reviewed"
    target.write_bytes(after)
    target.chmod(0o600)
    frozen = tmp_path / "frozen"
    frozen.write_bytes(before)
    frozen.chmod(0o600)
    hold = tmp_path / "cron-transition.hold"
    monkeypatch.setattr(cutover, "HOLD", hold)
    monkeypatch.setattr(cutover.guard, "verify_endpoint", lambda _path: None)
    monkeypatch.setattr(cutover.guard, "open_lock", lambda *_args, **_kwargs: 9)
    monkeypatch.setattr(cutover.guard, "recheck_barrier", lambda *_args: None)
    monkeypatch.setattr(cutover.guard, "sync_directory", lambda *_args: None)
    monkeypatch.setattr(cutover.fcntl, "flock", lambda *_args: None)
    current = before

    def read():
        return current

    def uncertain(_value):
        nonlocal current
        current = b"unexpected crontab\n"
        return 1, current

    kwargs = dict(owner=tmp_path.stat().st_uid, read=read, write=uncertain,
                  acquire=lambda *_args: {}, process_check=lambda: None)
    with pytest.raises(ValueError, match="held"):
        cutover.execute("install", cutover.guard.digest(before), cutover.guard.digest(after),
                        target, old, new, **kwargs)
    assert hold.exists() and current == b"unexpected crontab\n"

    def restore(value):
        nonlocal current
        current = value
        return 0, current

    kwargs["write"] = restore
    with pytest.raises(ValueError, match="unrecognized source cron"):
        cutover.execute("recover", cutover.guard.digest(before), cutover.guard.digest(after),
                        frozen, old, new, **kwargs)
    assert hold.exists()
    current = after
    assert cutover.execute("recover", cutover.guard.digest(before), cutover.guard.digest(after),
                           frozen, old, new, **kwargs) == "recovered"
    assert current == before and not hold.exists()
