"""Provider-backed eligibility for unresolved future fixture identities.

This is source-fixture policy, independent of the customer schedule release.
Unknown or stale observations never make a fixture ineligible for odds checks.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Mapping

POLICY_VERSION = "provider-placeholder-v1"
MAX_EVIDENCE_AGE = timedelta(hours=36)
MAX_PENDING_REFRESH_AGE = timedelta(hours=2)


def _utc(value: object) -> datetime | None:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    if not isinstance(value, datetime):
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def expected_unresolved_placeholder(row: Mapping[str, object], now: datetime) -> bool:
    """Allow only a fresh, future, unscored NS provider placeholder."""
    observed = _utc(row.get("provider_observed_at"))
    kickoff = _utc(row.get("starting_at"))
    now = _utc(now)
    if observed is None or kickoff is None or now is None:
        return False
    return (
        row.get("provider_placeholder") is True
        and row.get("provider_participant_placeholder") is True
        and timedelta(0) <= now - observed <= MAX_EVIDENCE_AGE
        and kickoff > now
        and str(row.get("status") or "").strip().upper().replace("-", "_").replace(" ", "_") == "NS"
        and str(row.get("status_code") or "").strip().upper().replace("-", "_").replace(" ", "_") == "NS"
        and all(row.get(field) is None for field in
                ("home_score", "away_score", "home_ht_score", "away_ht_score"))
        and not row.get("has_provider_scores")
    )


def resolved_provider_identity(row: Mapping[str, object], now: datetime) -> bool:
    """A direct provider refresh has real, unscored future participants."""
    kickoff = _utc(row.get("starting_at"))
    now = _utc(now)
    home, away = row.get("home_team_id"), row.get("away_team_id")
    return (
        kickoff is not None and now is not None and kickoff > now
        and type(home) is int and type(away) is int and home > 0 and away > 0 and home != away
        and row.get("provider_placeholder") is False
        and row.get("provider_participant_placeholder") is False
        and str(row.get("status") or "").upper() == "NS"
        and str(row.get("status_code") or "").upper() == "NS"
        and all(row.get(field) is None for field in
                ("home_score", "away_score", "home_ht_score", "away_ht_score"))
        and row.get("has_provider_scores") is False
    )
