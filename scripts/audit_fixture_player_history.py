#!/usr/bin/env python3
"""Compare retained snapshots with serving observations in one fixture at a time.

Input is private fixture envelopes as JSON Lines, sorted by fixture ID. This
program makes no network calls and produces one compact, resumable result per
fixture. Accepted source lineage and proof of serving are deliberately distinct.
"""
from __future__ import annotations

import json
import sys
from collections import Counter, defaultdict
from decimal import Decimal

from jxd.sync import _extract_stat_value


def identity(value):
    if type(value) is int and value > 0:
        return value
    return None


def snapshot_facts(lineups):
    """Keep stable provider tokens alongside player/team/type facts."""
    facts = defaultdict(set)
    stable = defaultdict(lambda: defaultdict(set))
    appearances = set()
    roster = defaultdict(set)
    for lineup in lineups or []:
        if isinstance(lineup, list):
            raw_lineup, raw_team, raw_player, details = lineup
        else:
            raw_lineup = lineup.get("id")
            raw_team = lineup.get("team_id")
            raw_player = lineup.get("player_id")
            details = lineup.get("details")
        team = identity(raw_team)
        player = identity(raw_player)
        lineup_id = identity(raw_lineup)
        if team is None:
            continue
        if lineup_id is not None:
            roster[(team, lineup_id)].add(player)
        if player is not None:
            appearances.add((team, player))
        for detail in details or []:
            if isinstance(detail, list):
                raw_id, raw_kind, nested_kind, raw_value, fallback_value = detail
            else:
                raw_id = detail.get("id")
                raw_kind = detail.get("type_id")
                nested_kind = (detail.get("type") or {}).get("id")
                raw_value = detail.get("data")
                fallback_value = detail.get("value")
            kind = identity(raw_kind or nested_kind)
            value = _extract_stat_value(raw_value if raw_value is not None else fallback_value)
            if kind is None or value is None:
                continue
            provider_id = identity(raw_id)
            number = Decimal(str(value))
            if lineup_id is not None and provider_id is not None:
                stable[(team, lineup_id, provider_id, kind)][player].add(number)
            if player is not None:
                facts[(team, player, kind)].add(number)
    return facts, stable, appearances, roster


def summarise(envelope):
    all_facts = defaultdict(set)
    disappeared = set()
    recovered = set()
    previous = {}
    counts = Counter()
    known_associations = defaultdict(lambda: defaultdict(set))
    known_lineup_associations = defaultdict(set)
    snapshots = envelope["snapshots"]
    latest_appearances = set()
    latest_stable = {}
    for snapshot in snapshots:
        facts, stable, appearances, roster = snapshot_facts(snapshot["lineups"])
        removed = previous.keys() - facts.keys()
        disappeared.update(removed)
        recovered.update(disappeared.intersection(facts))
        counts["transition_key_removals"] += len(removed)
        counts["transition_value_changes"] += sum(previous[key] != facts[key] for key in previous.keys() & facts.keys())
        for token, players in stable.items():
            for player, values in players.items():
                known_associations[token][player].update(values)
        for token, players in roster.items():
            known_lineup_associations[token].update(players)
        for key, values in facts.items():
            all_facts[key].update(values)
        previous, latest_stable, latest_appearances = facts, stable, appearances
    serving = {
        (row["team_id"], row["player_id"], row["type_id"]): Decimal(str(row["value"]))
        for row in envelope["serving"] if row["value"] is not None
    }
    absent = all_facts.keys() - serving.keys()
    null_keys = set()
    reassigned_keys = set()
    null_same_value = set()
    reassigned_same_value = set()
    for token, historical_identity_values in known_associations.items():
        team, _, _, kind = token
        nonnull = historical_identity_values.keys() - {None}
        if None in historical_identity_values and nonnull:
            counts["mixed_null_stat_identifiers"] += 1
        if len(nonnull) > 1:
            counts["conflicting_nonnull_stat_identifiers"] += 1
        latest_identity_values = latest_stable.get(token)
        if not latest_identity_values:
            continue
        for prior in nonnull - latest_identity_values.keys():
            key = (team, prior, kind)
            prior_positive = {value for value in historical_identity_values[prior] if value > 0}
            if latest_identity_values.keys() == {None}:
                null_keys.add(key)
                if latest_identity_values[None] & prior_positive:
                    null_same_value.add(key)
            else:
                reassigned_keys.add(key)
                if any(values & prior_positive for player, values in latest_identity_values.items() if player is not None):
                    reassigned_same_value.add(key)
    counts["conflicting_nonnull_lineup_identifiers"] = sum(
        len(players - {None}) > 1 for players in known_lineup_associations.values()
    )
    appearances_now = {tuple(row) for row in envelope.get("appearances", [])}
    # A candidate historical loss consists of a prior accepted positive and
    # missing serving. It still requires independent publication evidence.
    positive = {key for key in absent if any(value > 0 for value in all_facts[key])}
    latest_absent = previous.keys() - serving.keys()
    return {
        "fixture_id": envelope["fixture_id"],
        "league_id": envelope["league_id"],
        "season_id": envelope["season_id"],
        "accepted_snapshots": len(snapshots),
        "accepted_snapshot_id_at_read": envelope.get("accepted_snapshot_id_at_read"),
        "observed_at": envelope.get("observed_at"),
        "first_accepted_snapshot_id": snapshots[0]["id"] if snapshots else None,
        "last_accepted_snapshot_id": snapshots[-1]["id"] if snapshots else None,
        "published_snapshot_ids_still_referenced": sorted({
            row["snapshot_id"] for row in envelope["serving"] if row.get("snapshot_id") is not None
        }),
        "historical_missing_keys": sorted(absent),
        "historical_missing_positive_keys": sorted(positive),
        "latest_provider_keys_absent_from_serving": sorted(latest_absent),
        "eligible_null_identity_candidates": sorted(absent & null_keys),
        "conflicting_identity_candidates": sorted(absent & reassigned_keys),
        "missing_positive_value_still_supplied_without_identity": sorted(positive & null_same_value),
        "missing_positive_value_still_supplied_under_changed_identity": sorted(positive & reassigned_same_value),
        "missing_positive_value_without_matching_stable_evidence": sorted(positive - null_same_value - reassigned_same_value),
        "recovered_keys_still_served": sorted(recovered.intersection(serving)),
        "latest_serving_value_differences": sorted(
            (key, str(serving[key]), sorted(map(str, previous[key])))
            for key in previous.keys() & serving.keys() if serving[key] not in previous[key]
        ),
        "latest_appearance_gap": sorted(latest_appearances - appearances_now),
        "evidence_counts": dict(counts),
    }


def main():
    for line_number, line in enumerate(sys.stdin, 1):
        try:
            result = summarise(json.loads(line, parse_float=Decimal))
        except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
            raise ValueError(f"invalid fixture history envelope on line {line_number}") from exc
        print(json.dumps(result, separators=(",", ":")))


if __name__ == "__main__":
    main()
