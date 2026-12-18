from scripts.audit_fixture_player_history import summarise


def lineup(player_id, value):
    return {
        "id": 100, "team_id": 1, "player_id": player_id,
        "details": [{"id": 200, "type_id": 78, "data": {"value": value}}],
    }


def served(player_id, value):
    return {"team_id": 1, "player_id": player_id, "type_id": 78, "value": value}


def audit(latest_lineups, serving=()):
    return summarise({
        "fixture_id": 1000, "league_id": 12, "season_id": 5,
        "snapshots": [{"id": 1, "lineups": [lineup(123, 3)]}, {"id": 2, "lineups": latest_lineups}],
        "serving": serving,
    })


def test_exact_positive_remains_in_provider_payload_without_identity():
    result = audit([lineup(None, 3)])
    assert result["missing_positive_value_still_supplied_without_identity"] == [(1, 123, 78)]
    assert result["missing_positive_value_still_supplied_under_changed_identity"] == []


def test_same_tokens_and_value_under_new_identity_remain_a_reassignment_candidate():
    result = audit([lineup(456, 3)], [served(456, 3)])
    assert result["missing_positive_value_still_supplied_under_changed_identity"] == [(1, 123, 78)]
    assert result["missing_positive_value_without_matching_stable_evidence"] == []


def test_new_identity_with_changed_value_does_not_prove_value_continuity():
    result = audit([lineup(456, 6)], [served(456, 6)])
    assert result["missing_positive_value_still_supplied_under_changed_identity"] == []
    assert result["missing_positive_value_without_matching_stable_evidence"] == [(1, 123, 78)]


def test_explicit_zero_change_is_not_a_missing_serving_fact():
    result = audit([lineup(123, 0)], [served(123, 0)])
    assert result["historical_missing_positive_keys"] == []


def test_disappearing_token_cannot_prove_omitted_zero_or_continuity():
    result = audit([])
    assert result["missing_positive_value_without_matching_stable_evidence"] == [(1, 123, 78)]


def test_compact_provider_evidence_classifies_identically_to_full_payload():
    nested_value = {"value": 3}
    compact = audit([[100, 1, None, [[200, None, 78, nested_value, 0]]]])
    regular = audit([lineup(None, 3)])
    assert compact == regular
