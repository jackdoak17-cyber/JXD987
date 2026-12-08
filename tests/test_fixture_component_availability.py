from __future__ import annotations

from datetime import timedelta

import pytest

from scripts import refresh_fixture_delivery as publisher
from tests.test_fixture_schedule_quality import NOW


def test_optional_writer_gate_defaults_off_and_requires_explicit_enable(monkeypatch):
    monkeypatch.delenv("FIXTURE_DELIVERY_ALLOW_DEGRADED_COMPONENTS", raising=False)
    assert publisher.build_parser().parse_args([]).allow_degraded_components is False
    assert publisher.build_parser().parse_args(["--allow-degraded-components"]).allow_degraded_components is True
    monkeypatch.setenv("FIXTURE_DELIVERY_ALLOW_DEGRADED_COMPONENTS", "true")
    assert publisher.build_parser().parse_args([]).allow_degraded_components is True


def test_unavailable_never_excuses_partial_rows_or_missing_schedule():
    unavailable = {"metrics": {"reason_code": "query_timeout"}}
    with pytest.raises(RuntimeError, match="partial or invalid"):
        publisher.component_manifest({"schedule": 1, "metrics": 1, "odds": 0}, unavailable)
    with pytest.raises(RuntimeError, match="partial or invalid"):
        publisher.component_manifest({"schedule": 0, "metrics": 0, "odds": 0},
                                     {"schedule": {"reason_code": "query_timeout"}})


def test_recovery_bypasses_recent_successful_schedule_throttle():
    manifest = publisher.component_manifest({"schedule": 2, "metrics": 0, "odds": 0},
                                           {"odds": {"reason_code": "lock_timeout"}})
    evidence = {"verified_at": NOW.isoformat()}
    current = {
        "release_id": "same-schedule", "pin_expires_at": NOW + timedelta(hours=2),
        "published_at": NOW, "health_checked_at": NOW,
        "metadata": {"last_source_freshness_evidence": evidence, "delivery_components": manifest},
    }
    assert publisher.publication_skip_reason(current, evidence, NOW + timedelta(hours=2),
        guarded=True, min_interval_seconds=3600, now=NOW) is None


@pytest.mark.parametrize("change", [
    lambda m: m.update(version=2),
    lambda m: m["odds"].update(rows=1),
    lambda m: m["odds"].update(reason_code="unknown"),
    lambda m: m["schedule"].update(state="unavailable"),
])
def test_unknown_or_inconsistent_component_manifests_are_not_reused(change):
    manifest = publisher.component_manifest({"schedule": 2, "metrics": 0, "odds": 0},
                                           {"odds": {"reason_code": "query_timeout"}})
    change(manifest)
    with pytest.raises(RuntimeError, match="manifest"):
        publisher.current_has_unavailable_components({"metadata": {"delivery_components": manifest}})


def test_unverified_history_has_distinct_fingerprint_from_proven_empty_history():
    from tests.test_fixture_schedule_quality import START, END, fixture
    args = ([fixture()], [], START, END, [8])
    ready = publisher.semantic_projection_fingerprint(*args)
    unavailable = publisher.semantic_projection_fingerprint(*args, metrics_history_state="unavailable")
    assert not publisher.fingerprints_match(ready, unavailable)
