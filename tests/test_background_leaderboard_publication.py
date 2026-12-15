from datetime import datetime, timezone

from scripts.publish_background_leaderboards import LAUNCH_LEAGUES, protected_window, select_cohort


def row(league, *, pending=False, generation=False):
    return league, 500, datetime(2026, 12, 14, tzinfo=timezone.utc), generation, pending


def test_idle_launch_lane_and_fair_wider_scope():
    launch = [row(league) for league in LAUNCH_LEAGUES]
    waiting = [row(444, pending=True, generation=True), row(989, pending=True)]
    assert select_cohort(launch + waiting, {})[0] == (444, 500)
    attempts = {"444/500": "2026-12-15T12:00:00+00:00"}
    assert select_cohort(launch + waiting, attempts)[0] == (989, 500)
    assert select_cohort(launch, {}) == (None, "caught_up")


def test_missing_or_pending_launch_scope_blocks_extra_work():
    launch = [row(league) for league in LAUNCH_LEAGUES[:-1]]
    waiting = [row(444, pending=True)]
    assert select_cohort(launch + waiting, {}) == (None, "launch_priority")
    assert select_cohort(launch + [row(LAUNCH_LEAGUES[-1], pending=True)] + waiting, {}) == (
        None, "launch_priority"
    )


def test_background_slot_reserves_scheduled_p3_window():
    assert not protected_window(datetime(2026, 12, 15, 13, 5, tzinfo=timezone.utc))
    assert protected_window(datetime(2026, 12, 15, 13, 15, tzinfo=timezone.utc))
    assert protected_window(datetime(2026, 12, 15, 14, 3, tzinfo=timezone.utc))
    assert not protected_window(datetime(2026, 12, 15, 14, 4, tzinfo=timezone.utc))
