#!/usr/bin/env python3
"""
Sync pre-match odds from Odds-API.io into SQLite.

- Maps Odds-API events to SportMonks fixtures in SQLite (by league + kickoff + team names).
- Fetches odds via /odds/multi for selected bookmakers.
- Normalizes markets into odds_outcomes.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import gzip
import hashlib
import json
import logging
import os
import re
import unicodedata
import difflib
import math
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Set, Tuple

from sqlalchemy import bindparam, text

from jxd import SportMonksClient, SyncService
from jxd.db import get_engine, get_session
from jxd.models import Base
from jxd.odds_api_client import OddsApiClient, OddsApiError
from scripts.odds_provider_run_metrics import summarize_fetch, write_run_metric
from scripts.p3_report_handoff import write_rejected_report, write_report_atomic
from scripts.fixture_placeholder_policy import POLICY_VERSION, MAX_PENDING_REFRESH_AGE, expected_unresolved_placeholder, resolved_provider_identity
from scripts.export_to_supabase import extract_half_time_scores
from scripts.p3_identity_isolation import (POLICY_VERSION as P3_ISOLATION_POLICY_VERSION,
                                           SCHEDULE_HOLD, certify as certify_p3_isolation, other_day_unannounced,
                                           same_day_unannounced, schedule_holds, scope_sha256)
from scripts.odds_quote_verification import (
    is_verifiable_quote_row,
    observation_from_row,
    write_observation_document,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger(__name__)

ODDS_STAGE_SCHEMA_VERSION = 1

BOOKMAKER_NAME_TO_ID = {
    "bet365": 2,
    "kambi": 3,
    "paddypower": 4,
    "unibet": 5,
    "unibetuk": 5,
    "betmgm": 8,
    "betmgmuk": 8,
    "betfairexchange": 9,
}
BOOKMAKER_CANONICAL = {
    "bet365": "Bet365",
    "kambi": "Kambi",
    "paddypower": "Paddy Power",
    "unibet": "Unibet",
    "unibetuk": "Unibet UK",
    "betmgm": "BetMGM",
    "betmgmuk": "BetMGM UK",
    "betfairexchange": "Betfair Exchange",
}
# Only these exact provider feeds may be requested by a customer-facing sync.
# The international Unibet and BetMGM feeds intentionally remain parseable for
# historical artifacts, but accepting them as live request configuration would
# silently republish non-UK prices under the UK product labels.
REQUEST_BOOKMAKER_CANONICAL = {
    "bet365": "Bet365",
    "paddypower": "Paddy Power",
    "unibetuk": "Unibet UK",
    "betmgmuk": "BetMGM UK",
    "betfairexchange": "Betfair Exchange",
}
HISTORICAL_ODDS_BASE_URL = os.environ.get("ODDS_API_HISTORICAL_BASE") or "https://api.odds-api.io/v3"
SETTLED_EVENT_STATUSES = {"settled", "finished", "final", "ended", "completed"}
MONEYLINE_MARKET_KEYS = {
    "moneyline",
    "match_result",
    "match_winner",
    "match_winner_90",
    "match_winner_90_min",
    "full_time_result",
    "full_time_result_90",
    "1x2",
    "home_draw_away",
}
MONEYLINE_SIDES = ("home", "draw", "away")

MATCHER_CONTRACT_PATH = Path(
    os.environ.get("ODDS_API_MATCHER_CONTRACT_PATH")
    or Path(__file__).resolve().parent.parent / "config" / "odds_api_matcher_contract.json"
)


def _load_matcher_contract() -> Dict[str, object]:
    try:
        contract = json.loads(MATCHER_CONTRACT_PATH.read_text(encoding="utf-8"))
    except Exception as exc:
        raise RuntimeError(f"Unable to load odds API matcher contract: {MATCHER_CONTRACT_PATH}") from exc
    if not isinstance(contract, dict) or contract.get("schemaVersion") != 1:
        raise RuntimeError(f"Unsupported odds API matcher contract: {MATCHER_CONTRACT_PATH}")
    normalization = contract.get("nameNormalization")
    matching = contract.get("matching")
    if not isinstance(normalization, dict) or not isinstance(matching, dict):
        raise RuntimeError(f"Incomplete odds API matcher contract: {MATCHER_CONTRACT_PATH}")
    aliases = normalization.get("teamAliases")
    token_drop = normalization.get("tokenDrop")
    variant_noise = normalization.get("variantNoise")
    if (
        not isinstance(aliases, dict)
        or not all(isinstance(key, str) and isinstance(value, str) and key and value for key, value in aliases.items())
        or not isinstance(token_drop, list)
        or not all(isinstance(value, str) and value for value in token_drop)
        or not isinstance(variant_noise, list)
        or not all(isinstance(value, str) and value for value in variant_noise)
    ):
        raise RuntimeError(f"Invalid name normalization in odds API matcher contract: {MATCHER_CONTRACT_PATH}")

    required_matching = (
        "upstreamEventWindowPadHours",
        "exactNameKickoffDriftHours",
        "placeholderKickoffDriftHours",
        "nearKickoffHours",
        "exactTeamScore",
        "minimumTeamScore",
        "exactCombinedScore",
        "disambiguatedCombinedScore",
        "minimumScoreMargin",
        "prefixSuffixScore",
        "prefixSuffixMinimumLength",
    )
    for key in required_matching:
        value = matching.get(key)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
            raise RuntimeError(f"Invalid matching value {key} in odds API matcher contract: {MATCHER_CONTRACT_PATH}")
    return contract


MATCHER_CONTRACT = _load_matcher_contract()
_MATCHER_NORMALIZATION = MATCHER_CONTRACT["nameNormalization"]
_MATCHER_MATCHING = MATCHER_CONTRACT["matching"]
TEAM_NAME_ALIAS = dict(_MATCHER_NORMALIZATION["teamAliases"])
TEAM_TOKEN_DROP = set(_MATCHER_NORMALIZATION["tokenDrop"])
TEAM_VARIANT_NOISE = set(_MATCHER_NORMALIZATION["variantNoise"])
UPSTREAM_EVENT_WINDOW_PAD_HOURS = int(_MATCHER_MATCHING["upstreamEventWindowPadHours"])
EXACT_NAME_KICKOFF_DRIFT_HOURS = float(_MATCHER_MATCHING["exactNameKickoffDriftHours"])
PLACEHOLDER_KICKOFF_DRIFT_HOURS = float(_MATCHER_MATCHING["placeholderKickoffDriftHours"])
NEAR_KICKOFF_HOURS = float(_MATCHER_MATCHING["nearKickoffHours"])
EXACT_TEAM_SCORE = float(_MATCHER_MATCHING["exactTeamScore"])
MINIMUM_TEAM_SCORE = float(_MATCHER_MATCHING["minimumTeamScore"])
EXACT_COMBINED_SCORE = float(_MATCHER_MATCHING["exactCombinedScore"])
DISAMBIGUATED_COMBINED_SCORE = float(_MATCHER_MATCHING["disambiguatedCombinedScore"])
MINIMUM_SCORE_MARGIN = float(_MATCHER_MATCHING["minimumScoreMargin"])
PREFIX_SUFFIX_SCORE = float(_MATCHER_MATCHING["prefixSuffixScore"])
PREFIX_SUFFIX_MINIMUM_LENGTH = int(_MATCHER_MATCHING["prefixSuffixMinimumLength"])

DEFAULT_MARKET_ALLOWLIST = {
    "moneyline",
    "double_chance",
    "draw_no_bet",
    "goals_over_under",
    "goals_over_under_first_half",
    "btts",
    "match_shots",
    "match_shots_on_target",
    "team_shots",
    "team_shots_on_target",
    "team_total_goals",
    "player_shots",
    "player_shots_on_target",
    "player_fouls_committed",
    "player_fouls_drawn",
    "player_to_score",
    "player_to_assist",
    "player_to_score_or_assist",
    "player_card",
    "player_tackles",
    "player_goalkeeper_saves",
}

# These non-player markets have deterministic selection shapes. If the
# provider supplies the market but the parser emits no rows, publishing the
# snapshot would silently turn a parser regression into a customer-facing
# empty state. Treat that mismatch as an atomic-publication coverage failure.
MARKET_PARSE_CANARY_KEYS = {
    "double_chance",
    "goals_over_under_first_half",
}

TEAM_MARKETS = {"team_shots", "team_shots_on_target", "team_total_goals"}
MATCH_MARKETS = {
    "match_shots",
    "match_shots_on_target",
    "goals_over_under",
    "goals_over_under_first_half",
    "btts",
}
BET365_SINGLE_SIDED_POSITIVE_PLAYER_MARKETS = {
    "player_fouls_committed",
    "player_fouls_drawn",
}

MARKET_NAME_MAP = {
    "ml": "moneyline",
    "moneyline": "moneyline",
    "match_result": "moneyline",
    "match_winner": "moneyline",
    "match_winner_90": "moneyline",
    "match_winner_90_min": "moneyline",
    "full_time_result": "moneyline",
    "full_time_result_90": "moneyline",
    "home_draw_away": "moneyline",
    "1x2": "moneyline",
    "h2h": "moneyline",
    "draw_no_bet": "draw_no_bet",
    "double_chance": "double_chance",
    "goals_over_under": "goals_over_under",
    "totals_ht": "goals_over_under_first_half",
    "totals_1st_half": "goals_over_under_first_half",
    "totals_first_half": "goals_over_under_first_half",
    "goals_over_under_1st_half": "goals_over_under_first_half",
    "goals_over_under_first_half": "goals_over_under_first_half",
    "totals": "goals_over_under",
    "alternative_goal_line": "goals_over_under",
    "alternative_goal_lines": "goals_over_under",
    "alternate_goal_line": "goals_over_under",
    "alternate_goal_lines": "goals_over_under",
    "both_teams_to_score": "btts",
    "btts": "btts",
    "match_shots": "match_shots",
    "match_shots_on_target": "match_shots_on_target",
    "total_shots": "match_shots",
    "total_shots_on_target": "match_shots_on_target",
    "team_shots_home": "team_shots_home",
    "team_shots_away": "team_shots_away",
    "team_shots_on_target_home": "team_shots_on_target_home",
    "team_shots_on_target_away": "team_shots_on_target_away",
    "team_total_home": "team_total_goals_home",
    "team_total_away": "team_total_goals_away",
    "team_totals_home": "team_total_goals_home",
    "team_totals_away": "team_total_goals_away",
    "total_shots_home": "team_shots_home",
    "total_shots_away": "team_shots_away",
    "total_shots_on_target_home": "team_shots_on_target_home",
    "total_shots_on_target_away": "team_shots_on_target_away",
    "player_shots": "player_shots",
    "player_shots_over_under": "player_shots",
    "player_shots_on_target": "player_shots_on_target",
    "player_shots_on_target_over_under": "player_shots_on_target",
    "player_fouls": "player_fouls_committed",
    "player_fouls_committed": "player_fouls_committed",
    "player_fouls_drawn": "player_fouls_drawn",
    "player_fouls_won": "player_fouls_drawn",
    "player_to_be_fouled": "player_fouls_drawn",
    "player_to_be_booked": "player_card",
    "player_booked": "player_card",
    "anytime_goalscorer": "player_to_score",
    "player_to_score": "player_to_score",
    "player_to_assist": "player_to_assist",
    "player_to_score_or_assist": "player_to_score_or_assist",
    "player_tackles": "player_tackles",
    "player_tackles_over_under": "player_tackles",
    "tackles": "player_tackles",
    "goalkeeper_saves": "player_goalkeeper_saves",
    "goalkeeper_saves_over_under": "player_goalkeeper_saves",
    "goalie_saves": "player_goalkeeper_saves",
    "keeper_saves": "player_goalkeeper_saves",
    "player_saves": "player_goalkeeper_saves",
    "player_saves_over_under": "player_goalkeeper_saves",
    "player_goalkeeper_saves": "player_goalkeeper_saves",
}


@dataclass
class LeagueResult:
    """
    Stage-1 fetch handoff object for Phase 3A.
    Each worker returns one object; Stage-2 writes these sequentially.
    """

    league_id: int
    league_name: str
    fixtures_fetched: int
    odds_records: List[Dict[str, object]]
    api_calls_made: int
    fetch_duration_seconds: float
    error: Exception | None
    events_returned: int = 0
    events_matched: int = 0
    unmatched_samples: List[Dict[str, object]] = field(default_factory=list)
    moneyline_coverage: List[Dict[str, object]] = field(default_factory=list)
    raw_events: List[Dict[str, object]] = field(default_factory=list)
    raw_odds_payloads: Dict[int, object] = field(default_factory=dict)
    api_calls_by_endpoint: Dict[str, int] = field(default_factory=dict)
    api_time_seconds: float = 0.0
    rate_limit_hits: int = 0
    rate_limit_sleeps: int = 0
    last_rate_limit: Optional[Dict[str, object]] = None
    alias_stats: Dict[str, Dict[str, object]] = field(default_factory=dict)
    alias_errors: Dict[str, str] = field(default_factory=dict)
    fixtures_with_odds_payload: int = 0
    settled_prequoted_fixture_ids: Set[int] = field(default_factory=set)
    same_day_kickoff_fixture_ids: Set[int] = field(default_factory=set)


def normalize_slug(value: str) -> str:
    text_val = re.sub(r"[^a-z0-9]+", "_", value.lower()).strip("_")
    return text_val or "unknown"


def normalize_name_tokens(value: str) -> List[str]:
    if not value:
        return []
    text_val = unicodedata.normalize("NFKD", value)
    text_val = "".join(ch for ch in text_val if not unicodedata.combining(ch))
    text_val = re.sub(r"[^a-z0-9]+", " ", text_val.lower()).strip()
    if not text_val:
        return []
    return [token for token in text_val.split() if token]


def normalize_name(value: str) -> str:
    tokens = normalize_name_tokens(value)
    return "".join(tokens)


def normalize_team_name(value: str) -> str:
    if not value:
        return ""
    raw = value.lower().strip()
    raw = raw.replace("&", "and")
    tokens = [token for token in normalize_name_tokens(raw) if token not in TEAM_TOKEN_DROP]
    normalized = "".join(tokens)
    normalized = TEAM_NAME_ALIAS.get(normalized, normalized)
    return normalized


def normalize_team_variants(value: str) -> List[str]:
    if not value:
        return []
    raw = value.lower().strip()
    raw = raw.replace("&", "and")
    tokens = [token for token in normalize_name_tokens(raw) if token not in TEAM_TOKEN_DROP]
    if not tokens:
        return []
    variants = {"".join(tokens)}
    if len(tokens) > 1:
        prefix = "".join(tokens[:-1])
        suffix = "".join(tokens[1:])
        if prefix:
            variants.add(prefix)
        if suffix and suffix not in TEAM_VARIANT_NOISE:
            variants.add(suffix)
    tokens_no_digits = [token for token in tokens if not token.isdigit()]
    if tokens_no_digits and tokens_no_digits != tokens:
        variants.add("".join(tokens_no_digits))
        if len(tokens_no_digits) > 1:
            prefix = "".join(tokens_no_digits[:-1])
            suffix = "".join(tokens_no_digits[1:])
            if prefix:
                variants.add(prefix)
            if suffix and suffix not in TEAM_VARIANT_NOISE:
                variants.add(suffix)
    expanded = set()
    for alias in variants:
        expanded.add(alias)
        if alias in TEAM_NAME_ALIAS:
            expanded.add(TEAM_NAME_ALIAS[alias])
    return [item for item in expanded if item and item not in TEAM_VARIANT_NOISE]


def team_aliases(value: str, short_code: Optional[str] = None) -> List[str]:
    aliases = set()
    if value:
        aliases.update(normalize_team_variants(value))
        aliases.add(normalize_team_name(value))
        aliases.add(normalize_name(value))
    if short_code:
        aliases.add(normalize_team_name(short_code))
        aliases.add(normalize_name(short_code))
    for item in list(aliases):
        if item in TEAM_NAME_ALIAS:
            aliases.add(TEAM_NAME_ALIAS[item])
    return [alias for alias in aliases if alias]


def name_variants(value: str) -> List[str]:
    tokens = normalize_name_tokens(value)
    if not tokens:
        return []
    variants: List[str] = []
    seen: Set[str] = set()

    def add(variant: str) -> None:
        if not variant or variant in seen:
            return
        seen.add(variant)
        variants.append(variant)

    add(normalize_name(value))
    if len(tokens) >= 2:
        first, last = tokens[0], tokens[-1]
        add(first + last)
        add(last + first)
        add(first[0] + last)
        add(last + first[0])
    if len(tokens) >= 3:
        first = tokens[0]
        second = tokens[1]
        last = tokens[-1]
        second_last = tokens[-2]
        middle = tokens[1:-1]
        tail = "".join(tokens[1:])
        add(first + second)
        add(second + first)
        add(first[0] + second)
        add(second + first[0])
        if second_last != second:
            add(first + second_last)
            add(second_last + first)
            add(first[0] + second_last)
            add(second_last + first[0])
        add(last + "".join([first, *middle]))
        if tail:
            add(tail)
            add(last + "".join(middle))
        if len(tokens[1]) == 1:
            add(first + last)
            add(last + first)
    return variants


def normalize_market_key(value: str) -> str:
    if not value:
        return ""
    return re.sub(r"[^a-z0-9_]+", "_", value.strip().lower()).strip("_")


def normalize_bookmaker_key(value: str) -> str:
    raw = re.sub(r"[^a-z0-9]+", "", (value or "").strip().lower())
    if "bet365" in raw:
        return "bet365"
    if "kambi" in raw:
        return "kambi"
    if "paddypower" in raw or ("paddy" in raw and "power" in raw):
        return "paddypower"
    if "unibetuk" in raw:
        return "unibetuk"
    if "unibet" in raw:
        return "unibet"
    if "betmgmuk" in raw:
        return "betmgmuk"
    if "betmgm" in raw:
        return "betmgm"
    if "betfair" in raw and "exchange" in raw:
        return "betfairexchange"
    return raw


def load_default_bookmakers() -> List[str]:
    """Load the bookmaker set supported by the user-facing odds contract."""
    config_path = Path(__file__).resolve().parent.parent / "config" / "odds_api_bookmakers.json"
    try:
        raw = json.loads(config_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise SystemExit(f"Unable to load bookmaker configuration from {config_path}: {exc}") from exc

    if not isinstance(raw, dict) or raw.get("schemaVersion") != 1:
        raise SystemExit(f"Invalid bookmaker configuration schema in {config_path}")
    items = raw.get("bookmakers")
    if not isinstance(items, list) or not items:
        raise SystemExit(f"Bookmaker configuration must contain a non-empty bookmakers list: {config_path}")

    names: List[str] = []
    seen_ids: Set[int] = set()
    seen_names: Set[str] = set()
    known_names = set(REQUEST_BOOKMAKER_CANONICAL.values())
    for item in items:
        if not isinstance(item, dict) or not isinstance(item.get("id"), int) or not isinstance(item.get("name"), str):
            raise SystemExit(f"Invalid bookmaker entry in {config_path}: {item!r}")
        bookmaker_id = int(item["id"])
        name = item["name"].strip()
        key = normalize_bookmaker_key(name)
        if not name or name not in known_names or key not in BOOKMAKER_NAME_TO_ID:
            raise SystemExit(f"Unsupported bookmaker in {config_path}: {name!r}")
        if bookmaker_id != BOOKMAKER_NAME_TO_ID[key]:
            raise SystemExit(
                f"Bookmaker id mismatch in {config_path}: {name!r} has id {bookmaker_id}, "
                f"expected {BOOKMAKER_NAME_TO_ID[key]}"
            )
        if bookmaker_id in seen_ids or name in seen_names:
            raise SystemExit(f"Duplicate bookmaker in {config_path}: {name!r}")
        seen_ids.add(bookmaker_id)
        seen_names.add(name)
        names.append(name)
    return names


DEFAULT_BOOKMAKERS = load_default_bookmakers()

# P2 runs every two hours.  Its upper edge deliberately overlaps P3 by three
# hours so a fixture cannot disappear from all fresh provider reports while it
# crosses the 24-hour ownership boundary between scheduled runs.  P2 also
# observes the P1 window.  Overlap fixtures are evidence-only, preserving the
# existing single-writer ownership contract while giving the coverage validator
# continuous evidence at kickoff.
P2_EVIDENCE_MAX_HOURS = 27.0


def canonicalize_bookmakers(raw_items: Iterable[str]) -> Tuple[List[str], List[str]]:
    canonical: List[str] = []
    unknown: List[str] = []
    seen = set()
    for item in raw_items:
        key = normalize_bookmaker_key(item)
        name = REQUEST_BOOKMAKER_CANONICAL.get(key)
        if not name:
            unknown.append(item)
            continue
        if name in seen:
            continue
        seen.add(name)
        canonical.append(name)
    return canonical, unknown


def load_market_allowlist() -> Optional[set]:
    raw = (os.environ.get("ODDS_MARKET_ALLOWLIST") or "").strip()
    if raw:
        if raw.lower() in {"all", "*"}:
            return None
        items = {normalize_market_key(item) for item in raw.split(",") if item.strip()}
        return {item for item in items if item}
    return set(DEFAULT_MARKET_ALLOWLIST)


def load_excluded_league_ids() -> Set[int]:
    """Return competitions that must not trigger paid Odds-API requests."""
    path = Path(__file__).resolve().parent.parent / "config" / "odds_api_sync_excluded_leagues.json"
    if not path.exists():
        return set()
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, list):
        raise SystemExit(f"Expected a JSON array in {path}")
    return {int(value) for value in raw}


def parse_float(value: Optional[object]) -> Optional[float]:
    if value is None:
        return None
    try:
        num = float(value)
        return num if math.isfinite(num) else None
    except Exception:
        try:
            num = float(str(value).replace("%", ""))
            return num if math.isfinite(num) else None
        except Exception:
            return None


def inspect_upstream_moneyline(
    bookmakers_payload: object,
    requested_bookmaker_keys: Set[str],
) -> Dict[str, List[str]]:
    """Return usable moneyline sides by configured bookmaker.

    This deliberately inspects the same market names and price bounds that
    the writer accepts.  The result is compact evidence for downstream
    validators; raw provider payloads remain an opt-in debug artifact.
    """
    if not isinstance(bookmakers_payload, dict):
        return {}

    sides_by_bookmaker: Dict[str, Set[str]] = {}
    for raw_bookmaker, raw_markets in bookmakers_payload.items():
        bookmaker_key = normalize_bookmaker_key(str(raw_bookmaker))
        canonical_name = BOOKMAKER_CANONICAL.get(bookmaker_key)
        if not canonical_name or bookmaker_key not in requested_bookmaker_keys:
            continue
        if not isinstance(raw_markets, list):
            continue

        available_sides = sides_by_bookmaker.setdefault(canonical_name, set())
        for raw_market in raw_markets:
            if not isinstance(raw_market, dict):
                continue
            if resolve_market_key(str(raw_market.get("name") or "")) != "moneyline":
                continue
            raw_odds = raw_market.get("odds")
            if not isinstance(raw_odds, list):
                continue
            for raw_odd in raw_odds:
                if not isinstance(raw_odd, dict):
                    continue
                for side in MONEYLINE_SIDES:
                    price = parse_float(raw_odd.get(side))
                    if price is not None and 1 < price <= 500:
                        available_sides.add(side)

    return {
        bookmaker: [side for side in MONEYLINE_SIDES if side in sides]
        for bookmaker, sides in sorted(sides_by_bookmaker.items())
        if sides
    }


def extract_player_market_price(
    market_key: str,
    bookmaker_id: int,
    odd: Dict[str, object],
) -> Tuple[Optional[float], Optional[str]]:
    for key in ("over", "yes", "home"):
        price = parse_float(odd.get(key))
        if price is not None:
            side_key = "over" if key == "over" else key
            return price, side_key

    # Odds-API encodes Bet365 foul props as one-sided `under` prices on 0.5 lines.
    # Those prices represent the positive 1+ side we surface alongside the other books.
    if bookmaker_id == 2 and market_key in BET365_SINGLE_SIDED_POSITIVE_PLAYER_MARKETS:
        price = parse_float(odd.get("under"))
        if price is not None:
            return price, "over"

    return None, None


ORDINAL_SUFFIX_RE = re.compile(r"(\d)(st|nd|rd|th)\b", re.IGNORECASE)
LINE_TOKEN_RE = re.compile(r"\d+(?:[._]\d+)?")
LINE_SIDE_RE = re.compile(
    r"(?:(?P<side>over|under)[_\\s-]*)?(?P<line>\d+(?:[._]\d+)?)"
    r"(?:[_\\s-]*(?P<side2>over|under))?",
    re.IGNORECASE,
)


def parse_line_from_text(value: Optional[object]) -> Optional[float]:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return parse_float(value)
    text = str(value).strip()
    if not text:
        return None
    normalized = ORDINAL_SUFFIX_RE.sub("", text.lower())
    tokens = LINE_TOKEN_RE.findall(normalized)
    if not tokens:
        return None
    numbers: List[float] = []
    for token in tokens:
        num = parse_float(token.replace("_", "."))
        if num is not None:
            numbers.append(num)
    if not numbers:
        return None
    if len(numbers) == 1:
        return numbers[0]
    if "," in normalized or "/" in normalized or re.search(r"\d\s*-\s*\d", normalized):
        return sum(numbers) / len(numbers)
    return numbers[-1]


def parse_side_from_text(value: Optional[object]) -> Optional[str]:
    if value is None:
        return None
    text = str(value).lower()
    if "over" in text:
        return "over"
    if "under" in text:
        return "under"
    return None


def parse_line_side_from_key(key: str) -> Tuple[Optional[float], Optional[str]]:
    if not key:
        return None, None
    match = LINE_SIDE_RE.search(key.replace("__", "_"))
    if not match:
        return None, None
    side = (match.group("side") or match.group("side2") or "").lower()
    line = parse_line_from_text(match.group("line"))
    if side not in {"over", "under"}:
        return None, None
    return line, side


def extract_over_under_line(odd: Dict[str, object]) -> Optional[float]:
    for key in ("hdp", "line", "total", "handicap"):
        line = parse_line_from_text(odd.get(key))
        if line is not None:
            return line
    for key in ("name", "label"):
        line = parse_line_from_text(odd.get(key))
        if line is not None:
            return line
    return None


def parse_timestamp(value: Optional[object]) -> Optional[datetime]:
    if not value:
        return None
    text_val = str(value).replace("T", " ").replace("Z", "")
    try:
        return datetime.fromisoformat(text_val)
    except Exception:
        return None


def decimal_to_american(decimal_price: Optional[float]) -> Optional[int]:
    if decimal_price is None or not math.isfinite(decimal_price) or decimal_price <= 1:
        return None
    if decimal_price >= 2:
        return int(round((decimal_price - 1) * 100))
    return int(round(-100 / (decimal_price - 1)))


def extract_player_name(raw_name: str) -> str:
    name = (raw_name or "").strip()
    if not name:
        return name
    if "(" in name and ")" in name:
        prefix = name.split("(")[0].strip()
        if prefix:
            name = prefix
    if " - " in name:
        name = name.split(" - ")[0].strip()
    if " @ " in name:
        name = name.split(" @ ")[0].strip()
    if " vs " in name:
        name = name.split(" vs ")[0].strip()
    if " v " in name:
        name = name.split(" v ")[0].strip()
    if "," in name:
        parts = [part.strip() for part in name.split(",") if part.strip()]
        if len(parts) >= 2:
            name = " ".join([parts[1], parts[0]])
    return name


PLAYER_NAME_DISAMBIGUATOR_RE = re.compile(r"\(\s*\d+\s*\)\s*$")


def is_ambiguous_provider_player_label(raw_name: str) -> bool:
    """Return whether a label carries a provider-only numeric disambiguator.

    Some feeds emit two different players as e.g. ``Ramon Lima (1)`` and
    ``Ramon Lima (2)``. A lone suffix is not itself ambiguous: Odds-API also
    appends ``(1)`` to otherwise unique players, and the same label can appear
    in both the standard and no-latency feed. Ambiguity is determined across
    the complete market by :func:`ambiguous_numbered_player_names`.
    """

    return bool(PLAYER_NAME_DISAMBIGUATOR_RE.search(raw_name or ""))


def ambiguous_numbered_player_names(
    odds_list: Iterable[Dict[str, object]],
) -> Set[Tuple[str, ...]]:
    """Find names carrying more than one distinct provider suffix.

    Repeated ``Player (1)`` rows are the same identity observed in multiple
    provider feeds and can be resolved against the fixture squads. A market
    containing both ``Player (1)`` and ``Player (2)`` does not expose enough
    identity to decide which price belongs to which real player, so both remain
    fail-closed.
    """

    suffixes_by_name: Dict[Tuple[str, ...], Set[str]] = {}
    for odd in odds_list or []:
        raw_name = str(odd.get("label") or odd.get("name") or "")
        match = PLAYER_NAME_DISAMBIGUATOR_RE.search(raw_name)
        if not match:
            continue
        name_tokens = tuple(normalize_name_tokens(extract_player_name(raw_name)))
        if not name_tokens:
            continue
        suffixes_by_name.setdefault(name_tokens, set()).add(match.group(0))
    return {
        name_tokens
        for name_tokens, suffixes in suffixes_by_name.items()
        if len(suffixes) > 1
    }


def authoritative_replacement_market_keys(
    observed_market_keys: Iterable[str],
    rows: Iterable[Dict[str, object]],
    market_allowlist: Optional[Set[str]],
    snapshot_complete: bool,
) -> Set[str]:
    """Return the market set replaced by one provider snapshot.

    Upcoming P1/P2/P3 responses are complete snapshots for each requested
    bookmaker. Replacing the full configured allowlist removes quotes withdrawn
    since the prior successful run, including the case where a bookmaker or its
    complete market family is absent. Historical/backfill reads retain their
    merge semantics and replace only markets actually observed.
    """

    if snapshot_complete and market_allowlist:
        return set(market_allowlist)
    return set(observed_market_keys) | {
        str(row.get("market_key")) for row in rows if row.get("market_key")
    }


def ambiguous_shortened_player_names(
    odds_list: Iterable[Dict[str, object]],
) -> Set[Tuple[str, ...]]:
    """Find shortened labels that collide with a fuller label in one market.

    A provider can publish both ``Ramon Lima`` and ``Ramon Ramos Lima``. The
    first/last-only form must not inherit the longer player's database ID when
    both prices are present, because they represent distinct selections.
    """

    token_sets = {
        tuple(normalize_name_tokens(extract_player_name(str(odd.get("label") or odd.get("name") or ""))))
        for odd in odds_list or []
        if not is_ambiguous_provider_player_label(str(odd.get("label") or odd.get("name") or ""))
    }
    token_sets.discard(())
    return {
        shorter
        for shorter in token_sets
        for longer in token_sets
        if len(shorter) >= 2
        and len(longer) > len(shorter)
        and shorter[0] == longer[0]
        and shorter[-1] == longer[-1]
    }


def resolve_market_key(market_name: str) -> Optional[str]:
    key = normalize_market_key(market_name)
    mapped = MARKET_NAME_MAP.get(key)
    if mapped in {
        "team_shots_home",
        "team_shots_away",
        "team_shots_on_target_home",
        "team_shots_on_target_away",
    }:
        return mapped
    if mapped:
        return mapped
    # The provider catalogue contains other first-half totals (for example
    # ``Corners Totals HT``). They share the words "totals" and "HT" with
    # first-half goal totals, but their lines and prices are a different
    # market. Explicit supported mappings above retain player cards, fouls,
    # tackles and shot markets; fail closed only before applying the generic
    # first-half totals aliases below.
    if any(token in key for token in (
        "corner", "booking", "card", "offside", "foul", "tackle", "throw_in",
        "goal_kick", "free_kick", "possession",
    )):
        return None
    if "alternative_goal_line" in key or "alternate_goal_line" in key:
        if any(token in key for token in ("ht", "1st_half", "first_half", "half_time")):
            return "goals_over_under_first_half"
        return "goals_over_under"
    if "totals" in key and any(token in key for token in ("ht", "1st_half", "first_half", "half_time")):
        return "goals_over_under_first_half"
    if "goals_over_under" in key and any(
        token in key for token in ("ht", "1st_half", "first_half", "half_time")
    ):
        return "goals_over_under_first_half"
    if "tackle" in key and "team" not in key and "match" not in key:
        return "player_tackles"
    if "save" in key and "team" not in key and "match" not in key:
        if any(token in key for token in ("goalkeeper", "keeper", "goalie", "player")):
            return "player_goalkeeper_saves"
    if key in DEFAULT_MARKET_ALLOWLIST:
        return key
    return None


def observed_canonical_market_keys(
    markets: Iterable[Dict[str, object]],
    market_allowlist: Optional[set],
) -> Set[str]:
    """Return canonical markets for which the provider supplied a snapshot.

    This intentionally tracks a recognized market even when every selection in
    it is rejected (for example, ambiguous player labels). The write path can
    then remove quotes left behind by an older, less strict parser instead of
    allowing invalid prices to remain indefinitely.
    """

    observed: Set[str] = set()
    for market in markets or []:
        market_name = str(market.get("name") or "")
        market_source_key = normalize_market_key(market_name)
        if "alternative_goal_line" in market_source_key or "alternate_goal_line" in market_source_key:
            continue
        market_key = resolve_market_key(market_name)
        if not market_key:
            continue
        normalized_key = market_key
        if market_key.endswith("_home"):
            normalized_key = market_key.removesuffix("_home")
        elif market_key.endswith("_away"):
            normalized_key = market_key.removesuffix("_away")
        if market_allowlist is not None and normalized_key not in market_allowlist:
            continue
        observed.add(normalized_key)
    return observed


def market_parse_gap_keys(
    observed_market_keys: Set[str],
    rows: Iterable[Dict[str, object]],
) -> Set[str]:
    parsed_market_keys = {
        str(row.get("market_key") or "")
        for row in rows
        if row.get("market_key")
    }
    return (observed_market_keys & MARKET_PARSE_CANARY_KEYS) - parsed_market_keys


# A small diagnostic extension to the existing 48-hour quote receipt. These
# limits apply to the *whole run*, including a run with many matched fixtures.
OFFER_EVIDENCE_MAX_FIXTURES = 64
OFFER_EVIDENCE_MAX_BOOKS = 256
OFFER_EVIDENCE_MAX_SELECTIONS = 96
OFFER_EVIDENCE_MAX_BYTES = 48 * 1024


def cap_offer_evidence(document: Dict[str, object]) -> Dict[str, object]:
    """Keep the receipt extension bounded even if market labels are unusual."""
    document["truncated"] = False
    while len(json.dumps(document, separators=(",", ":"), default=str).encode("utf-8")) > OFFER_EVIDENCE_MAX_BYTES:
        for key in ("selection_samples", "books", "fixture_scope"):
            items = document[key]
            if items:
                items.pop()
                document["complete"] = False
                document["truncated"] = True
                break
        else:
            raise ValueError("offer evidence metadata exceeds cap")
    return document


def finish_offer_evidence(
    coverage: List[Dict[str, object]], books: List[Dict[str, object]],
    selections: List[Dict[str, object]], *, book_total: int,
    selection_total: int, fetch_failed: bool, diagnostic_failed: bool,
) -> Dict[str, object]:
    document: Dict[str, object] = {
        "version": 1,
        "fixture_scope_total": len(coverage),
        "fixture_scope": [
            {
                "fixture_id": item.get("fixture_id"),
                "event_id": item.get("event_id"),
                "matching_status": item.get("matching_status"),
                "odds_response_status": item.get("odds_response_status"),
            }
            for item in coverage[:OFFER_EVIDENCE_MAX_FIXTURES]
        ],
        "book_scope_total": book_total,
        "books": books,
        "selection_candidates_in_captured_books": selection_total,
        "selection_samples": selections,
        "complete": not (
            fetch_failed or diagnostic_failed
            or any(item.get("matching_status") != "matched"
                   or item.get("odds_response_status") != "received"
                   for item in coverage)
            or len(coverage) > OFFER_EVIDENCE_MAX_FIXTURES
            or book_total > OFFER_EVIDENCE_MAX_BOOKS
            or selection_total > OFFER_EVIDENCE_MAX_SELECTIONS
        ),
        "diagnostic_error": diagnostic_failed,
    }
    return cap_offer_evidence(document)


def player_offer_evidence(
    markets: Iterable[Dict[str, object]],
    rows: Iterable[Dict[str, object]],
    bookmaker_id: int,
    market_allowlist: Optional[Set[str]],
) -> Tuple[List[Dict[str, object]], List[Dict[str, object]]]:
    """Count recognized player offers before and after normalization.

    Samples only identify potentially lost selections. They are diagnostic,
    not proof that a bookmaker offered every missing website combination.
    """
    parsed = list(rows)
    summaries: Dict[str, Dict[str, object]] = {}
    samples: List[Dict[str, object]] = []
    parsed_identities = {
        (str(row.get("market_key")), str(row.get("selection_key")), row.get("line"))
        for row in parsed if str(row.get("market_key", "")).startswith("player_")
    }
    for market in markets:
        key = resolve_market_key(str(market.get("name") or ""))
        if not key or not key.startswith("player_") or (market_allowlist is not None and key not in market_allowlist):
            continue
        summary = summaries.setdefault(key, {"market_key": key, "source_markets": 0, "source_priced_selections": 0})
        summary["source_markets"] += 1
        for odd in market.get("odds") or []:
            if not isinstance(odd, dict):
                continue
            price, side = extract_player_market_price(key, bookmaker_id, odd)
            if price is None or not math.isfinite(price) or not 1 < price <= 500:
                continue
            summary["source_priced_selections"] += 1
            label = str(odd.get("label") or odd.get("name") or "")
            name = extract_player_name(label)
            line = parse_float(odd.get("hdp"))
            selection = normalize_slug(name) if name else ""
            if side not in {"yes", "home", None}:
                selection = f"{selection}_{side}"
            # This composite market has a special suffix determined by the
            # complete label; its aggregate remains useful without guessing
            # an exact selection identity here.
            if key == "player_to_score_or_assist" or not selection:
                continue
            if (key, selection, line) in parsed_identities:
                continue
            if len(samples) < OFFER_EVIDENCE_MAX_SELECTIONS:
                samples.append({
                    "market_key": key,
                    "raw_label": label[:80],
                    "selection_key": selection[:120],
                    "line": line,
                    "price_decimal": price,
                    "source_updated_at": str(market.get("updatedAt") or "")[:40],
                    "disposition": "not_in_normalized_rows",
                })
    for summary in summaries.values():
        key = summary["market_key"]
        market_rows = [row for row in parsed if row.get("market_key") == key]
        summary["normalized_rows"] = len(market_rows)
        summary["mapped_rows"] = sum(row.get("participant_id") is not None for row in market_rows)
        summary["unmapped_rows"] = len(market_rows) - summary["mapped_rows"]
        for row in market_rows:
            if row.get("participant_id") is None and len(samples) < OFFER_EVIDENCE_MAX_SELECTIONS:
                samples.append({
                    "market_key": key,
                    "selection_key": str(row.get("selection_key") or "")[:120],
                    "line": row.get("line"),
                    "price_decimal": row.get("price_decimal"),
                    "disposition": "normalized_without_player_id",
                })
    return sorted(summaries.values(), key=lambda item: str(item["market_key"])), samples


def offer_book_evidence(
    *, fixture_id: int, event_id: int, bookmaker_id: int,
    bookmaker_present: bool, selected_for_fixture: bool, write_owned: bool,
    staged: bool, markets: List[Dict[str, object]], rows: List[Dict[str, object]],
    market_allowlist: Optional[Set[str]],
) -> Tuple[Dict[str, object], List[Dict[str, object]]]:
    player_markets, selections = player_offer_evidence(
        markets, rows, bookmaker_id, market_allowlist,
    )
    book = {
        "fixture_id": fixture_id,
        "event_id": event_id,
        "selected_for_fixture": selected_for_fixture,
        "bookmaker_id": bookmaker_id,
        "bookmaker_present": bookmaker_present,
        "writer_ownership": "owner" if write_owned else "overlap_read_only",
        "writer_disposition": (
            "stage_writer_lane" if staged else "direct_sqlite_lane"
        ) if write_owned else "none",
        "player_markets": player_markets,
        "unrecognized_player_market_names": sorted({
            str(market.get("name") or "")[:80]
            for market in markets
            if any(token in str(market.get("name") or "").lower()
                   for token in ("player", "shot", "foul", "tackle", "assist"))
            and not resolve_market_key(str(market.get("name") or ""))
        })[:8],
        "tracked_absent_markets": [
            key for key in ("player_shots", "player_shots_on_target")
            if (market_allowlist is None or key in market_allowlist)
            and not any(item["market_key"] == key for item in player_markets)
        ],
    }
    return book, [
        {"fixture_id": fixture_id, "event_id": event_id,
         "bookmaker_id": bookmaker_id, **selection}
        for selection in selections
    ]


def should_enforce_market_parse_canary(priority: Optional[str]) -> bool:
    # The legacy historical endpoint can return pre-standardization shapes
    # (for example ambiguous home/draw/away Double Chance keys). Those rows do
    # not feed upcoming customer strategies and must not block the current-odds
    # publication. P1/P2/P3 use the documented live outcome shape and remain
    # fail-closed.
    return priority != "settled-history"


def load_league_map(path: Path) -> Dict[int, List[str]]:
    if not path.exists():
        return {}
    raw = json.loads(path.read_text(encoding="utf-8"))
    league_map: Dict[int, List[str]] = {}
    for key, value in raw.items():
        values = value if isinstance(value, list) else [value]
        aliases: List[str] = []
        seen: Set[str] = set()
        for candidate in values:
            alias = str(candidate or "").strip()
            if not alias or alias in seen:
                continue
            seen.add(alias)
            aliases.append(alias)
        if aliases:
            league_map[int(key)] = aliases
    return league_map


def utc_now_naive() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def sqlite_utc_timestamp(value: datetime) -> str:
    return value.strftime("%Y-%m-%d %H:%M:%S")


def fixture_window_bounds(
    days_back: int,
    days_forward: int,
    calendar_history: bool = False,
) -> Tuple[datetime, datetime]:
    now_utc = utc_now_naive()
    if calendar_history:
        # Settled history is a calendar contract, not a rolling 48-hour
        # contract. The latter drops the first day's fixtures as soon as the
        # job runs late in the day, which is how visible history loses odds.
        # UTC is the pipeline's declared time basis.
        today_start = datetime.combine(now_utc.date(), datetime.min.time())
        return today_start - timedelta(days=max(0, days_back)), today_start
    start_dt = now_utc - timedelta(days=max(0, days_back))
    end_dt = now_utc + timedelta(days=days_forward)
    return start_dt, end_dt


def load_fixture_moneyline_completeness(session, fixture_ids: List[int]) -> Set[int]:
    """Return fixtures with a complete usable home/draw/away moneyline.

    Historical fetches are intentionally skipped only when the local row set
    already satisfies the same three-side contract used by the public
    validator.  Treating one arbitrary moneyline row as "present" permanently
    stranded partially-ingested settled fixtures.
    """
    if not fixture_ids:
        return set()
    stmt = (
        text(
            """
            select o.fixture_id,
                   f.home_team_id,
                   f.away_team_id,
                   o.participant_type,
                   o.participant_id,
                   o.selection_key,
                   o.price_decimal
            from odds_outcomes o
            join fixtures f on f.id = o.fixture_id
            where o.fixture_id in :fixture_ids
              and o.market_key in :market_keys
            """
        )
        .bindparams(bindparam("fixture_ids", expanding=True))
        .bindparams(bindparam("market_keys", expanding=True))
    )
    rows = session.execute(
        stmt,
        {"fixture_ids": fixture_ids, "market_keys": sorted(MONEYLINE_MARKET_KEYS)},
    ).fetchall()
    sides_by_fixture: Dict[int, Set[str]] = {}
    for row in rows:
        fixture_id = int(row[0])
        price = parse_float(row[6])
        if price is None or price <= 1 or price > 500:
            continue
        participant_type = str(row[3] or "").strip().lower()
        participant_id = int(row[4]) if row[4] is not None else None
        selection_key = str(row[5] or "").strip().lower()
        sides = sides_by_fixture.setdefault(fixture_id, set())
        if participant_type == "team" and participant_id == row[1]:
            sides.add("home")
        elif participant_type == "team" and participant_id == row[2]:
            sides.add("away")
        elif selection_key in {"draw", "x"} or "draw" in selection_key:
            sides.add("draw")
    return {
        fixture_id
        for fixture_id, sides in sides_by_fixture.items()
        if sides == set(MONEYLINE_SIDES)
    }


def is_settled_fixture(
    status: Optional[object],
    status_code: Optional[object],
    home_score: Optional[object],
    away_score: Optional[object],
    starting_at: Optional[datetime],
) -> bool:
    settled_statuses = SETTLED_EVENT_STATUSES | {"ft", "aet", "pen", "ft_pen"}
    normalized_status = str(status or "").strip().lower()
    normalized_code = str(status_code or "").strip().lower()
    if normalized_status in settled_statuses or normalized_code in settled_statuses:
        return True
    return (
        home_score is not None
        and away_score is not None
        and starting_at is not None
        and starting_at <= utc_now_naive()
    )


def load_fixtures(
    session,
    league_ids: List[int],
    days_back: int,
    days_forward: int,
    calendar_history: bool = False,
    force_fixture_ids: Optional[List[int]] = None,
) -> List[Dict[str, object]]:
    if not league_ids:
        return []
    start_dt, end_dt = fixture_window_bounds(days_back, days_forward, calendar_history)
    start_dt_sql = sqlite_utc_timestamp(start_dt)
    end_dt_sql = sqlite_utc_timestamp(end_dt)
    stmt = text(
        """
        select f.id,
               f.league_id,
               f.starting_at,
               f.status,
               f.status_code,
               f.home_team_id,
               f.away_team_id,
               f.home_score,
               f.away_score,
               f.extra,
               th.name as home_name,
               th.short_code as home_short,
               ta.name as away_name,
               ta.short_code as away_short
        from fixtures f
        left join teams th on th.id = f.home_team_id
        left join teams ta on ta.id = f.away_team_id
        where f.league_id in :league_ids
          and ((f.starting_at >= :start_dt and f.starting_at < :end_dt)
               or f.id in :force_fixture_ids)
        """
    ).bindparams(bindparam("league_ids", expanding=True), bindparam("force_fixture_ids", expanding=True))
    rows = session.execute(
        stmt,
        {
            "league_ids": league_ids,
            "start_dt": start_dt_sql,
            "end_dt": end_dt_sql,
            "force_fixture_ids": force_fixture_ids or [],
        },
    ).fetchall()
    complete_moneyline_fixture_ids = load_fixture_moneyline_completeness(
        session,
        [int(row.id) for row in rows if row.id],
    )

    fixtures = []
    for row in rows:
        try:
            start_val = row.starting_at
            if isinstance(start_val, str):
                start_val = datetime.fromisoformat(start_val.replace("Z", "+00:00"))
            if isinstance(start_val, datetime) and start_val.tzinfo:
                start_val = start_val.astimezone(timezone.utc).replace(tzinfo=None)
        except Exception:
            start_val = None
        home_alias = team_aliases(str(row.home_name or ""), str(row.home_short or ""))
        away_alias = team_aliases(str(row.away_name or ""), str(row.away_short or ""))
        try:
            extra = json.loads(row.extra) if isinstance(row.extra, str) else row.extra
        except (TypeError, ValueError):
            extra = None
        extra = extra if isinstance(extra, dict) else {}
        participants = extra.get("participants")
        participant_flags = [item.get("placeholder") for item in participants
                             if isinstance(item, dict)] if isinstance(participants, list) else []
        home_ht_score, away_ht_score = extract_half_time_scores(extra)
        fixtures.append(
            {
                "fixture_id": int(row.id),
                "league_id": int(row.league_id),
                "starting_at": start_val,
                "status": row.status,
                "status_code": row.status_code,
                "home_team_id": row.home_team_id,
                "away_team_id": row.away_team_id,
                "home_team_name": row.home_name,
                "away_team_name": row.away_name,
                "home_score": row.home_score,
                "away_score": row.away_score,
                "home_ht_score": home_ht_score,
                "away_ht_score": away_ht_score,
                "provider_placeholder": extra.get("placeholder") if isinstance(extra.get("placeholder"), bool) else None,
                "provider_participant_placeholder": any(flag is True for flag in participant_flags) if participant_flags else None,
                "provider_observed_at": extra.get("_provider_observed_at"),
                "has_provider_scores": bool(extra.get("scores")),
                "home_alias": home_alias,
                "away_alias": away_alias,
                "has_complete_moneyline_odds": int(row.id) in complete_moneyline_fixture_ids,
                "is_settled": is_settled_fixture(
                    row.status,
                    row.status_code,
                    row.home_score,
                    row.away_score,
                    start_val,
                ),
            }
        )
    return fixtures


def fixture_priority_bucket(starting_at: Optional[datetime], now_utc: datetime) -> Optional[str]:
    if starting_at is None:
        return None
    hours_to_kickoff = (starting_at - now_utc).total_seconds() / 3600.0
    if hours_to_kickoff < 0:
        return None
    if hours_to_kickoff <= 2:
        return "p1"
    if hours_to_kickoff <= 24:
        return "p2"
    if hours_to_kickoff <= 14 * 24:
        return "p3"
    return None


def fixture_priority_in_scope(
    starting_at: Optional[datetime],
    now_utc: datetime,
    priority: str,
) -> bool:
    """Return whether a lane should observe a fixture.

    ``fixture_priority_bucket`` remains the single-writer ownership contract.
    This scope adds a bounded read/fetch overlap for the faster P2 lane so
    provider evidence remains continuous as fixtures move between cadences.
    """
    if starting_at is None:
        return False
    hours_to_kickoff = (starting_at - now_utc).total_seconds() / 3600.0
    if hours_to_kickoff < 0:
        return False
    if priority == "p1":
        return hours_to_kickoff <= 2
    if priority == "p2":
        return hours_to_kickoff <= P2_EVIDENCE_MAX_HOURS
    if priority == "p3":
        return fixture_priority_bucket(starting_at, now_utc) == "p3"
    return False


def filter_fixtures_by_priority(
    fixtures: List[Dict[str, object]],
    priority: Optional[str],
    force_fixture_ids: Optional[List[int]] = None,
) -> List[Dict[str, object]]:
    if priority is None:
        return fixtures
    now_utc = utc_now_naive()
    forced = set(force_fixture_ids or []) if priority == "p3" else set()
    filtered: List[Dict[str, object]] = []
    for fixture in fixtures:
        if priority == "settled-history":
            # The calendar window is already bounded to dates before today.
            # Do not make delayed SportMonks status updates hide a fixture
            # from the historical provider lookup.
            filtered.append(fixture)
            continue
        if fixture_priority_in_scope(fixture.get("starting_at"), now_utc, priority) or int(fixture["fixture_id"]) in forced:
            fixture["_priority_write_owned"] = (
                fixture_priority_bucket(fixture.get("starting_at"), now_utc) == priority
            )
            filtered.append(fixture)
    return filtered


def p3_eligibility_snapshot(fixtures: List[Dict[str, object]], now: datetime,
                            source_scope: Optional[Dict[str, object]] = None) -> tuple[List[Dict[str, object]], Dict[str, object]]:
    """Account for every P3 fixture before the league coverage guard runs."""
    def utc_naive(value: object) -> Optional[datetime]:
        parsed = parse_timestamp(value)
        return parsed.astimezone(timezone.utc).replace(tzinfo=None) if parsed and parsed.tzinfo else parsed
    fields = ("fixture_id", "league_id", "starting_at", "status", "status_code",
              "home_team_id", "away_team_id", "home_team_name", "away_team_name",
              "home_score", "away_score", "home_ht_score", "away_ht_score", "provider_placeholder",
              "provider_participant_placeholder", "provider_observed_at", "has_provider_scores")
    rows = [{key: value.isoformat() if isinstance(value, datetime) else value
             for key in fields for value in [fixture.get(key)]}
            for fixture in sorted(fixtures, key=lambda item: int(item["fixture_id"]))]
    pending: Dict[int, Dict[str, object]] = {}
    if source_scope is not None:
        pending_rows = source_scope.get("canonical_pending_placeholder_resolutions", [])
        if not isinstance(pending_rows, list):
            raise ValueError("P3 pending placeholder evidence is malformed")
        for evidence in pending_rows:
            if not isinstance(evidence, dict) or type(evidence.get("fixture_id")) is not int:
                raise ValueError("P3 pending placeholder identity is malformed")
            fixture_id = evidence["fixture_id"]
            if fixture_id in pending:
                raise ValueError("P3 pending placeholder identity is duplicated")
            source, provider = evidence.get("source"), evidence.get("provider")
            if not isinstance(source, dict) or not isinstance(provider, dict):
                raise ValueError("P3 pending placeholder observations are missing")
            if (fixture_id not in source_scope.get("p3_fixture_ids", [])
                    or source.get("fixture_id") != fixture_id or provider.get("fixture_id") != fixture_id
                    or provider.get("provider_observed_at") != evidence.get("provider_refreshed_at")
                    or source_scope.get("canonical_p3_starting_at", {}).get(str(fixture_id)) != source.get("starting_at")
                    or not expected_unresolved_placeholder(source, now)
                    or not resolved_provider_identity(provider, now)):
                raise ValueError("P3 pending placeholder observations disagree")
            refreshed = datetime.fromisoformat(str(evidence.get("provider_refreshed_at")).replace("Z", "+00:00"))
            observed = datetime.fromisoformat(str(source_scope.get("observed_at")).replace("Z", "+00:00"))
            if (refreshed.tzinfo is None or observed.tzinfo is None
                    or not timedelta(0) <= observed - refreshed <= timedelta(minutes=30)
                    or not timedelta(0) <= now - refreshed <= MAX_PENDING_REFRESH_AGE):
                raise ValueError("P3 pending placeholder refresh is stale")
            pending[fixture_id] = evidence
    digest = hashlib.sha256(json.dumps({"local": rows, "pending": pending}, sort_keys=True,
                                       separators=(",", ":"), default=str).encode()).hexdigest()
    excluded = []
    for fixture in sorted(fixtures, key=lambda item: int(item["fixture_id"])):
        fixture_id = int(fixture["fixture_id"])
        if expected_unresolved_placeholder(fixture, now):
            excluded.append({"fixture_id": fixture_id, "league_id": int(fixture["league_id"]),
                             "reason": "fresh_provider_placeholder", "provider_observed_at": fixture["provider_observed_at"]})
        elif fixture_id in pending:
            provider = pending[fixture_id]["provider"]
            if any(str(provider.get(key)) != str(fixture.get(key)) for key in
                   ("home_team_id", "away_team_id", "status", "status_code")) or (
                    any(provider.get(key) != fixture.get(key) for key in
                        ("home_score", "away_score", "home_ht_score", "away_ht_score", "has_provider_scores"))
                    or
                    fixture.get("provider_placeholder") is not False
                    or fixture.get("provider_participant_placeholder") is not False
                    or fixture.get("has_provider_scores") is not False
            ) or (
                    utc_naive(provider.get("starting_at")) != utc_naive(fixture.get("starting_at"))
            ):
                raise ValueError("P3 local identity changed after targeted refresh")
            excluded.append({"fixture_id": fixture_id, "league_id": int(fixture["league_id"]),
                             "reason": "canonical_placeholder_pending", "provider_observed_at": pending[fixture_id]["provider_refreshed_at"]})
    excluded_ids = {row["fixture_id"] for row in excluded}
    eligible = [fixture for fixture in fixtures if int(fixture["fixture_id"]) not in excluded_ids]
    report = {
        "policy_version": POLICY_VERSION,
        "scope_sha256": digest,
        "eligible_fixture_ids": sorted(int(fixture["fixture_id"]) for fixture in eligible),
        "excluded": excluded,
    }
    return eligible, report


def p3_scope_starts(scope: Dict[str, object], now: datetime) -> Dict[str, object]:
    """Validate the canonical fixture set before selecting any local P3 rows."""
    if scope.get("source") != "public.fixtures":
        raise ValueError("P3 source scope has an unexpected source")
    observed = datetime.fromisoformat(str(scope["observed_at"]).replace("Z", "+00:00"))
    if observed.tzinfo is None or not timedelta(0) <= now - observed <= timedelta(minutes=30):
        raise ValueError("P3 source scope is stale or undated")
    ids = scope.get("p3_fixture_ids")
    starts = scope.get("canonical_p3_starting_at")
    if (not isinstance(ids, list) or not isinstance(starts, dict)
            or any(type(value) is not int or value <= 0 for value in ids)
            or len(ids) != len(set(ids))
            or set(starts) != {str(value) for value in ids}):
        raise ValueError("P3 source scope has incomplete fixture kickoffs")
    return starts


def select_p3_source_fixtures(fixtures: List[Dict[str, object]], scope: Dict[str, object],
                              now: datetime) -> List[Dict[str, object]]:
    """Select exactly the canonical P3 IDs from the separate local odds spool."""
    starts = p3_scope_starts(scope, now)
    local = {int(fixture["fixture_id"]): fixture for fixture in fixtures}
    canonical = {int(fixture_id) for fixture_id in starts}
    missing = sorted(canonical - set(local))
    if missing:
        raise ValueError(f"P3 local spool is missing canonical fixtures: {missing[:25]}")
    now_utc = now.astimezone(timezone.utc).replace(tzinfo=None)
    extra = sorted(fixture_id for fixture_id, fixture in local.items()
                   if fixture_id not in canonical
                   and fixture_priority_in_scope(fixture.get("starting_at"), now_utc, "p3"))
    if extra:
        log.info("P3 excluded local fixtures outside canonical scope: count=%s ids=%s",
                 len(extra), extra[:25])
    return [fixture for fixture in fixtures if int(fixture["fixture_id"]) in canonical]


def attach_p3_source_kickoffs(fixtures: List[Dict[str, object]], report_path: Path, now: datetime) -> None:
    """Use the current canonical scope for event identity, never an old SQLite kickoff."""
    scope = json.loads(report_path.read_text(encoding="utf-8"))
    starts = p3_scope_starts(scope, now)
    if not {str(int(fixture["fixture_id"])) for fixture in fixtures} <= set(starts):
        raise ValueError("P3 source scope is missing a local eligible fixture")
    for fixture in fixtures:
        source = datetime.fromisoformat(str(starts[str(int(fixture["fixture_id"]))]).replace("Z", "+00:00"))
        if source.tzinfo is None:
            raise ValueError("P3 source kickoff has no timezone")
        fixture["source_match_starting_at"] = source.astimezone(timezone.utc).replace(tzinfo=None)


def estimate_api_calls_for_scope(
    fixtures: List[Dict[str, object]],
    scoped_league_aliases: Iterable[Sequence[str]],
) -> int:
    # One /events call per configured alias plus a conservative /odds/multi batch estimate.
    alias_count = sum(len(tuple(aliases)) for aliases in scoped_league_aliases)
    odds_batches = math.ceil(len(fixtures) / 10) if fixtures else 0
    return alias_count + odds_batches


def league_coverage_gap(
    result: LeagueResult,
    *,
    calendar_history: bool = False,
    priority: Optional[str] = None,
) -> Optional[Dict[str, object]]:
    # The live events catalogue is intentionally used to discover upcoming
    # matches. During the settled-history pre-step it can contain unrelated
    # current events while the historical endpoint separately owns the dated
    # fixture lookup. Treating those live events as failed historical matches
    # blocks P3 before it can refresh the future quotes that Fixtures displays.
    if calendar_history:
        return None
    if result.fixtures_fetched <= 0 or result.error is not None:
        return None
    if result.events_returned == 0:
        return {
            "league_id": result.league_id,
            "reason": "scheduled_fixtures_but_no_provider_events",
            "fixtures_in_window": result.fixtures_fetched,
            "aliases": list(result.alias_stats),
        }
    if result.events_matched == 0:
        # A settled event is deliberately not refetched when its fixture
        # already has complete stored moneyline. Count that exact, proven
        # fixture as covered without excusing another unmatched fixture.
        if (len(result.settled_prequoted_fixture_ids) == result.fixtures_fetched
                and len(result.moneyline_coverage) == result.fixtures_fetched
                and all(
                    int(row.get("fixture_id") or 0) in result.settled_prequoted_fixture_ids
                    and row.get("matching_status") == "matched"
                    and str((row.get("event") or {}).get("status") or "").lower() in SETTLED_EVENT_STATUSES
                    and row.get("odds_response_status") == "not_requested"
                    for row in result.moneyline_coverage
                )):
            return None
        # Explicitly withheld events account for the entire league. A missing
        # provider feed still fails above.
        holds = {SCHEDULE_HOLD, "prematch_withheld"}
        statuses = {row.get("matching_status") for row in result.moneyline_coverage}
        allowed = holds
        if priority in {"p1", "p2"}:
            holds.add("identity_conflict")
            allowed = holds | {"provider_gap"}
        if (len(result.moneyline_coverage) == result.fixtures_fetched
                and statuses & holds and statuses <= allowed):
            return None
        return {
            "league_id": result.league_id,
            "reason": "provider_events_but_no_fixture_matches",
            "fixtures_in_window": result.fixtures_fetched,
            "events_returned": result.events_returned,
            "aliases": list(result.alias_stats),
        }
    return None


def fetch_league_odds_payload(
    league_id: int,
    odds_leagues: Sequence[str],
    league_fixtures: List[Dict[str, object]],
    sport: str,
    days_back: int,
    days_forward: int,
    bookmakers: List[str],
    per_league_limit: int,
    calendar_history: bool = False,
) -> LeagueResult:
    if isinstance(odds_leagues, str):
        odds_leagues = (odds_leagues,)
    else:
        odds_leagues = tuple(odds_leagues)
    started = time.time()
    client = OddsApiClient(base_url=HISTORICAL_ODDS_BASE_URL if calendar_history else None)
    historical_client: Optional[OddsApiClient] = client if calendar_history else None
    result = LeagueResult(
        league_id=league_id,
        league_name=",".join(odds_leagues),
        fixtures_fetched=len(league_fixtures),
        odds_records=[],
        api_calls_made=0,
        fetch_duration_seconds=0.0,
        error=None,
    )
    event_candidates_by_fixture: Dict[int, List[Dict[str, object]]] = {}
    odds_response_by_event_id: Dict[int, Dict[str, object]] = {}
    provider_event_probe_by_fixture: Dict[int, Dict[str, object]] = {}
    stale_event_candidates_by_fixture: Dict[int, List[Dict[str, object]]] = {}
    day_events_by_fixture: Dict[int, Dict[int, Dict[str, object]]] = {}
    schedule_hold_ids: Set[int] = set()
    withheld: Dict[int, str] = {}
    conflicting_events: Set[int] = set()
    prematch = {int(f["fixture_id"]): f for f in league_fixtures if f.get("_prematch_lane")}
    aliases_by_event_id: Dict[int, Set[str]] = {}

    try:
        start_dt, end_dt = fixture_window_bounds(days_back, days_forward, calendar_history)
        event_start_dt = start_dt - timedelta(hours=UPSTREAM_EVENT_WINDOW_PAD_HOURS)
        event_end_dt = end_dt + timedelta(hours=UPSTREAM_EVENT_WINDOW_PAD_HOURS)
        events_by_id: Dict[int, Dict[str, object]] = {}
        aliases_succeeded = 0
        for odds_league in odds_leagues:
            params = {
                "sport": sport,
                "league": odds_league,
                "from": event_start_dt.isoformat() + "Z",
                "to": event_end_dt.isoformat() + "Z",
            }
            if days_back <= 0:
                params["status"] = "pending,live"
            try:
                alias_events = client.request(
                    "historical/events" if calendar_history else "events",
                    params=params,
                )
                if not isinstance(alias_events, list):
                    raise OddsApiError(f"Unexpected events response for league {odds_league}")
            except Exception as exc:
                result.alias_errors[odds_league] = str(exc)
                result.alias_stats[odds_league] = {
                    "events_returned": 0,
                    "events_matched": 0,
                    "error": str(exc),
                }
                continue
            aliases_succeeded += 1
            result.alias_stats[odds_league] = {
                "events_returned": len(alias_events),
                "events_matched": 0,
                "error": None,
            }
            for event in alias_events:
                if not isinstance(event, dict) or event.get("id") is None:
                    continue
                event_id = int(event["id"])
                if event_id in events_by_id and not same_provider_event(events_by_id[event_id], event):
                    conflicting_events.add(event_id)
                events_by_id.setdefault(event_id, event)
                aliases_by_event_id.setdefault(event_id, set()).add(odds_league)

        if aliases_succeeded == 0 and result.alias_errors:
            raise OddsApiError(
                "all configured league aliases failed: "
                + "; ".join(f"{alias}: {error}" for alias, error in result.alias_errors.items())
            )
        events = list(events_by_id.values())

        event_to_fixture: Dict[int, int] = {}
        historical_backfill: List[Tuple[int, int]] = []
        seen_event_ids: Set[int] = set()

        def register_event(event: object) -> Optional[int]:
            """Associate one provider event with the best local fixture.

            The bulk league request and the bounded date probe can overlap.
            Deduplicating by provider event id keeps event counts, odds
            requests, and evidence deterministic when that happens.
            """
            if not isinstance(event, dict):
                return None
            event_id_value = event.get("id")
            try:
                event_id = int(event_id_value)
            except (TypeError, ValueError):
                return None
            if event_id <= 0 or event_id in seen_event_ids:
                return event_to_fixture.get(event_id)
            seen_event_ids.add(event_id)

            fixture = match_event_to_fixture(event, league_fixtures)
            if not fixture:
                try:
                    event_dt = datetime.fromisoformat(str(event.get("date")).replace("Z", "+00:00"))
                    event_dt = event_dt.astimezone(timezone.utc).replace(tzinfo=None) if event_dt.tzinfo else None
                except (TypeError, ValueError):
                    event_dt = None
                for candidate in league_fixtures:
                    source_dt = candidate.get("source_match_starting_at")
                    if not isinstance(source_dt, datetime) or event_dt is None:
                        continue
                    delta_hours = abs((source_dt - event_dt).total_seconds()) / 3600
                    if (delta_hours > EXACT_NAME_KICKOFF_DRIFT_HOURS
                            or authoritative_event_date_match(event_dt, candidate)):
                        continue
                    if (score_name_match(str(event.get("home") or ""), candidate.get("home_alias") or []) < EXACT_TEAM_SCORE
                            or score_name_match(str(event.get("away") or ""), candidate.get("away_alias") or []) < EXACT_TEAM_SCORE):
                        continue
                    stale_event_candidates_by_fixture.setdefault(int(candidate["fixture_id"]), []).append(
                        {"event_id": event_id, "date": event.get("date"), "home": event.get("home"),
                         "away": event.get("away"), "status": event.get("status")}
                    )
                if len(result.unmatched_samples) < 20:
                    result.unmatched_samples.append(
                        {
                            "league_id": league_id,
                            "event_id": event.get("id"),
                            "home": event.get("home"),
                            "away": event.get("away"),
                            "date": event.get("date"),
                        }
                    )
                return None

            fixture_id = int(fixture["fixture_id"])
            candidate_ids = {
                int(candidate["event_id"])
                for candidate in event_candidates_by_fixture.get(fixture_id, [])
                if candidate.get("event_id") is not None
            }
            if event_id not in candidate_ids:
                event_candidates_by_fixture.setdefault(fixture_id, []).append(
                    {
                        "event_id": event_id,
                        "home": event.get("home"),
                        "away": event.get("away"),
                        "date": event.get("date"),
                        "status": event.get("status"),
                    }
                )

            event_status = str(event.get("status") or "").strip().lower()
            if calendar_history or (fixture_id not in prematch and event_status in SETTLED_EVENT_STATUSES):
                if not bool(fixture.get("has_complete_moneyline_odds")):
                    if (event_id, fixture_id) not in historical_backfill:
                        historical_backfill.append((event_id, fixture_id))
                elif not calendar_history and fixture.get("is_settled") is True:
                    # A fuzzy team/time match is sufficient to discover odds,
                    # but cannot excuse a league coverage gap.  The existing
                    # stored price is proof only for this exact settled event.
                    source_dt = fixture.get("source_match_starting_at") or fixture.get("starting_at")
                    try:
                        provider_dt = datetime.fromisoformat(str(event.get("date") or "").replace("Z", "+00:00"))
                        provider_dt = provider_dt.astimezone(timezone.utc).replace(tzinfo=None) if provider_dt.tzinfo else None
                    except (TypeError, ValueError):
                        provider_dt = None
                    if isinstance(source_dt, datetime) and source_dt.tzinfo:
                        source_dt = source_dt.astimezone(timezone.utc).replace(tzinfo=None)
                    if isinstance(source_dt, datetime) and source_dt == provider_dt:
                        result.settled_prequoted_fixture_ids.add(fixture_id)
                return fixture_id

            event_to_fixture[event_id] = fixture_id
            return fixture_id

        result.raw_events = [event for event in events if isinstance(event, dict)]
        for event in events:
            register_event(event)

        # The provider's bulk event feed is not guaranteed to contain every
        # future date in a long delivery window.  Probe each still-unmatched
        # rolling fixture's UTC calendar day once per league/date.  A
        # successful date probe with no matching event is an explicit provider
        # publication gap for that fixture; an event recovered by the normal
        # matcher remains matched and continues through odds ingestion. Missing
        # or invalid probe evidence remains unmatched so the consumers fail
        # closed when the provider observation is incomplete.
        if not calendar_history:
            probe_cache: Dict[Tuple[str, str], Dict[str, object]] = {}
            for fixture in league_fixtures:
                fixture_id = int(fixture["fixture_id"])
                if event_candidates_by_fixture.get(fixture_id):
                    continue
                fixture_dt = fixture.get("source_match_starting_at") or fixture.get("starting_at")
                if not isinstance(fixture_dt, datetime):
                    continue
                if fixture_dt.tzinfo is not None:
                    fixture_dt = fixture_dt.astimezone(timezone.utc).replace(tzinfo=None)
                probe_start = datetime.combine(fixture_dt.date(), datetime.min.time())
                probe_end = probe_start + timedelta(days=1) - timedelta(seconds=1)
                probe_from = probe_start.isoformat() + "Z"
                probe_to = probe_end.isoformat() + "Z"
                fixture_probe_events: Dict[int, Dict[str, object]] = {}
                contradicted_event_ids: Set[int] = set()
                fixture_probe_aliases: Dict[str, Dict[str, object]] = {}
                for odds_league in odds_leagues:
                    probe_key = (odds_league, probe_from)
                    probe = probe_cache.get(probe_key)
                    if probe is None:
                        probe_events = client.request(
                            "events",
                            params={
                                "sport": sport,
                                "league": odds_league,
                                "from": probe_from,
                                "to": probe_to,
                            },
                        )
                        if not isinstance(probe_events, list):
                            raise OddsApiError(
                                f"Unexpected date-scoped events response for league {odds_league}"
                            )
                        probe = {
                            "endpoint": "events",
                            "response_status": "ok",
                            "from": probe_from,
                            "to": probe_to,
                            "events_returned": len(probe_events),
                            "event_ids": [
                                int(event["id"])
                                for event in probe_events
                                if isinstance(event, dict)
                                and event.get("id") is not None
                                and str(event.get("id")).isdigit()
                            ],
                            "events": probe_events,
                        }
                        probe_cache[probe_key] = probe
                    fixture_probe_aliases[odds_league] = {
                        "events_returned": int(probe["events_returned"]),
                        "event_ids": list(probe["event_ids"]),
                    }
                    for event in probe["events"]:
                        if not isinstance(event, dict) or event.get("id") is None:
                            continue
                        event_id = int(event["id"])
                        if not same_provider_event(fixture_probe_events.setdefault(event_id, event), event):
                            contradicted_event_ids.add(event_id)
                        aliases_by_event_id.setdefault(event_id, set()).add(odds_league)
                        if event_id in events_by_id and not same_provider_event(events_by_id[event_id], event):
                            conflicting_events.add(event_id)
                        if event_id not in events_by_id:
                            events_by_id[event_id] = event
                            result.raw_events.append(event)
                        register_event(event)

                day_events_by_fixture[fixture_id] = {
                    event_id: event for event_id, event in fixture_probe_events.items()
                    if event_id not in contradicted_event_ids
                }
                probe_event_ids = set(fixture_probe_events)
                matched_probe_event_ids = [
                    int(candidate["event_id"])
                    for candidate in event_candidates_by_fixture.get(fixture_id, [])
                    if int(candidate["event_id"]) in probe_event_ids
                ]
                provider_event_probe_by_fixture[fixture_id] = {
                    "endpoint": probe["endpoint"],
                    "response_status": probe["response_status"],
                    "from": probe["from"],
                    "to": probe["to"],
                    "events_returned": len(fixture_probe_events),
                    "matched_event_ids": sorted(set(matched_probe_event_ids)),
                    "aliases": fixture_probe_aliases,
                }

            # Decide only after the day lookup: it must confirm the event, and
            # it can reveal a second one.
            for fixture in league_fixtures:
                fixture_id = int(fixture["fixture_id"])
                if event_candidates_by_fixture.get(fixture_id) or fixture_id not in day_events_by_fixture:
                    continue
                event = same_day_event_for_unannounced_kickoff(
                    fixture, stale_event_candidates_by_fixture, day_events_by_fixture[fixture_id])
                if event is not None:
                    event_candidates_by_fixture[fixture_id] = [event]
                    event_to_fixture[int(event["event_id"])] = fixture_id
                    result.same_day_kickoff_fixture_ids.add(fixture_id)
                elif other_day_event_for_unannounced_kickoff(fixture, stale_event_candidates_by_fixture):
                    schedule_hold_ids.add(fixture_id)

        # Decide once, before any price request, including events found by a day lookup.
        # Never award a duplicated local pairing to the first row by iteration order.
        for eid, fid in event_to_fixture.items():
            if fid not in prematch:
                continue
            source = prematch[fid]
            candidate = next(e for e in event_candidates_by_fixture[fid] if e["event_id"] == eid)
            event_dt = _event_start(candidate).replace(tzinfo=None)
            for other_id, other in prematch.items():
                if (other_id != fid and other["home_team_name"] == source["home_team_name"]
                        and other["away_team_name"] == source["away_team_name"]
                        and authoritative_event_date_match(event_dt, other)):
                    withheld[fid] = withheld[other_id] = "ambiguous"
                    event_candidates_by_fixture.setdefault(other_id, []).append(candidate)
        for fid, source in prematch.items():
            candidates = event_candidates_by_fixture.get(fid, [])
            if not candidates:
                continue
            candidate = candidates[0]
            if len(candidates) > 1 or candidate["event_id"] in conflicting_events:
                withheld[fid] = "ambiguous"
            elif (source["source_match_starting_at"].time() == datetime.min.time()
                  and fid not in result.same_day_kickoff_fixture_ids and stale_event_candidates_by_fixture.get(fid)):
                withheld[fid] = "ambiguous"
            elif not open_fixture(source):
                withheld[fid] = "source_not_open"
            elif not names_match_fixture(candidate, source):
                withheld[fid] = "team_identity"
            elif not future_pending(candidate, source):
                withheld[fid] = "not_prematch"
        event_to_fixture = {eid: fid for eid, fid in event_to_fixture.items() if fid not in withheld}

        result.events_returned = len(result.raw_events)

        matched_event_ids = {
            int(candidate["event_id"])
            for candidates in event_candidates_by_fixture.values()
            for candidate in candidates
        }
        for alias, stats in result.alias_stats.items():
            stats["events_matched"] = len(
                matched_event_ids
                & {event_id for event_id, aliases in aliases_by_event_id.items() if alias in aliases}
            )

        result.events_matched = len(event_to_fixture) + len(historical_backfill)
        if event_to_fixture:
            event_ids = list(event_to_fixture.keys())
            if per_league_limit > 0:
                event_ids = event_ids[:per_league_limit]
            for event_id in event_ids:
                odds_response_by_event_id[event_id] = {
                    "requested": True,
                    "received": False,
                    "valid": None,
                }
            batches = [event_ids[i : i + 10] for i in range(0, len(event_ids), 10)]

            for batch in batches:
                try:
                    odds_batch = client.request(
                        "odds/multi",
                        params={
                            "eventIds": ",".join(str(event_id) for event_id in batch),
                            "bookmakers": ",".join(bookmakers),
                        },
                    )
                    batch_observed_at = utc_now_iso()
                except Exception:
                    for event_id in batch:
                        odds_response_by_event_id[event_id]["valid"] = False
                    raise
                if not isinstance(odds_batch, list):
                    for event_id in batch:
                        odds_response_by_event_id[event_id]["valid"] = False
                    continue
                for event_id in batch:
                    odds_response_by_event_id[event_id]["valid"] = True
                for odds_event in odds_batch:
                    event_id = odds_event.get("id")
                    if event_id is None:
                        continue
                    event_id = int(event_id)
                    fixture_id = event_to_fixture.get(int(event_id))
                    if not fixture_id or event_id not in batch:
                        continue
                    if fixture_id in prematch:
                        candidate = event_candidates_by_fixture[fixture_id][0]
                        # Odds responses may omit event fields. Any returned fields must agree.
                        observed = {**candidate, **odds_event}
                        if (not same_provider_event(candidate, observed)
                                or not future_pending(observed, prematch[fixture_id])
                                or odds_response_by_event_id[event_id]["received"]):
                            withheld[fixture_id] = "quote_changed"
                            continue
                    if event_id in odds_response_by_event_id:
                        odds_response_by_event_id[event_id]["received"] = True
                    bookmakers_payload = odds_event.get("bookmakers") or {}
                    result.raw_odds_payloads[event_id] = bookmakers_payload
                    result.odds_records.append(
                        {
                            "event_id": event_id,
                            "fixture_id": int(fixture_id),
                            "bookmakers_payload": bookmakers_payload,
                            "observed_at": batch_observed_at,
                        }
                    )

        if historical_backfill:
            if historical_client is None:
                historical_client = OddsApiClient(base_url=HISTORICAL_ODDS_BASE_URL)
            if per_league_limit > 0:
                historical_backfill = historical_backfill[:per_league_limit]
            for event_id, fixture_id in historical_backfill:
                odds_response_by_event_id[event_id] = {
                    "requested": True,
                    "received": False,
                    "valid": None,
                }
                try:
                    historical_payload = historical_client.request(
                        "historical/odds",
                        params={
                            "eventId": str(event_id),
                            "bookmakers": ",".join(bookmakers),
                        },
                    )
                    historical_observed_at = utc_now_iso()
                except Exception:
                    odds_response_by_event_id[event_id]["valid"] = False
                    raise
                if not isinstance(historical_payload, dict):
                    odds_response_by_event_id[event_id]["valid"] = False
                    continue
                odds_response_by_event_id[event_id]["valid"] = True
                odds_response_by_event_id[event_id]["received"] = True
                bookmakers_payload = historical_payload.get("bookmakers") or {}
                result.raw_odds_payloads[event_id] = bookmakers_payload
                if bookmakers_payload:
                    result.odds_records.append(
                        {
                            "event_id": event_id,
                            "fixture_id": int(fixture_id),
                            "bookmakers_payload": bookmakers_payload,
                            "observed_at": historical_observed_at,
                        }
                    )

        if withheld:
            result.odds_records = [r for r in result.odds_records if r["fixture_id"] not in withheld]
            result.events_matched = sum(fid not in withheld for fid in event_to_fixture.values())
            result.same_day_kickoff_fixture_ids.difference_update(withheld)
        for fixture in league_fixtures:
            fixture_id = int(fixture["fixture_id"])
            candidates = event_candidates_by_fixture.get(fixture_id, [])
            if fixture_id in withheld:
                result.moneyline_coverage.append({
                    "fixture_id": fixture_id, "league_id": league_id,
                    "matching_status": "prematch_withheld", "reason": withheld[fixture_id],
                    "withheld_events": candidates, "event_id": None, "candidate_event_ids": [],
                    "odds_response_status": "discarded", "supported_moneyline_bookmakers": [],
                    "moneyline_sides_by_bookmaker": {},
                })
                continue
            if not candidates:
                provider_probe = provider_event_probe_by_fixture.get(fixture_id)
                identity_conflict = stale_event_candidates_by_fixture.get(fixture_id, [])
                provider_feed_empty = bool(
                    provider_probe
                    and provider_probe.get("response_status") == "ok"
                    and int(provider_probe.get("events_returned") or 0) == 0
                )
                provider_probe_valid = bool(
                    provider_probe
                    and provider_probe.get("endpoint") == "events"
                    and provider_probe.get("response_status") == "ok"
                    and isinstance(provider_probe.get("from"), str)
                    and isinstance(provider_probe.get("to"), str)
                    and isinstance(provider_probe.get("events_returned"), int)
                    and int(provider_probe["events_returned"]) >= 0
                )
                coverage = {
                    "fixture_id": fixture_id,
                    "league_id": league_id,
                    "odds_api_leagues": list(odds_leagues),
                    "matching_status": (
                        SCHEDULE_HOLD if fixture_id in schedule_hold_ids else
                        "identity_conflict" if identity_conflict else
                        "identity_unresolved" if (fixture.get("_prematch_lane") not in {"p1", "p2"}
                                                  and fixture.get("source_match_starting_at") is not None
                                                  and not provider_feed_empty) else
                        "provider_gap" if provider_probe_valid else "unmatched"
                    ),
                    "event_id": None,
                    "event": None,
                    "candidate_event_ids": [],
                    "odds_response_status": "not_applicable",
                    "supported_moneyline_bookmakers": [],
                    "moneyline_sides_by_bookmaker": {},
                }
                if provider_probe is not None:
                    coverage["provider_event_feed_status"] = (
                        "empty" if provider_feed_empty else "non_empty"
                    )
                    coverage["provider_event_probe"] = {
                        key: value
                        for key, value in provider_probe.items()
                        if key != "matched_event_ids"
                    }
                    if provider_probe_valid and coverage["matching_status"] == "provider_gap":
                        coverage["provider_gap_reason"] = (
                            "no_events_for_fixture_date"
                            if provider_feed_empty
                            else "no_matching_event_for_fixture_date"
                        )
                if identity_conflict:
                    coverage["stale_event_candidates"] = identity_conflict
                result.moneyline_coverage.append(coverage)
                continue

            candidate_evidence: List[Dict[str, object]] = []
            for candidate in candidates:
                event_id = int(candidate["event_id"])
                response = odds_response_by_event_id.get(event_id, {})
                response_received = bool(response.get("received"))
                response_valid = response.get("valid")
                payload = result.raw_odds_payloads.get(event_id, {}) if response_received else {}
                sides_by_bookmaker = inspect_upstream_moneyline(payload, {
                    normalize_bookmaker_key(bookmaker) for bookmaker in bookmakers
                })
                candidate_evidence.append(
                    {
                        "event_id": event_id,
                        "event": candidate,
                        "odds_response_status": (
                            "received"
                            if response_received
                            else "invalid"
                            if response_valid is False
                            else "empty"
                            if response_valid is True
                            else "missing"
                            if response.get("requested")
                            else "not_requested"
                        ),
                        "supported_moneyline_bookmakers": sorted(sides_by_bookmaker),
                        "moneyline_sides_by_bookmaker": sides_by_bookmaker,
                    }
                )

            selected = max(
                candidate_evidence,
                key=lambda item: (
                    len(item["supported_moneyline_bookmakers"]),
                    item["odds_response_status"] == "received",
                    int(item["event_id"]),
                ),
            )
            selected_event = dict(selected["event"])
            result.moneyline_coverage.append(
                {
                    "fixture_id": fixture_id,
                    "league_id": league_id,
                    "odds_api_league": sorted(
                        aliases_by_event_id.get(int(selected["event_id"]), set())
                    )[0] if aliases_by_event_id.get(int(selected["event_id"])) else None,
                    "odds_api_leagues": list(odds_leagues),
                    "matching_status": "matched",
                    "event_id": int(selected["event_id"]),
                    "event": selected_event,
                    "candidate_event_ids": [int(item["event_id"]) for item in candidate_evidence],
                    "odds_response_status": selected["odds_response_status"],
                    "supported_moneyline_bookmakers": selected["supported_moneyline_bookmakers"],
                    "moneyline_sides_by_bookmaker": selected["moneyline_sides_by_bookmaker"],
                }
            )
        result.fixtures_with_odds_payload = len(
            {int(record["fixture_id"]) for record in result.odds_records}
        )
    except Exception as exc:
        result.error = exc
    finally:
        stats_clients = [client]
        if historical_client is not None and historical_client is not client:
            stats_clients.append(historical_client)
        result.fetch_duration_seconds = round(time.time() - started, 2)
        result.api_calls_made = sum(stats.stats.total_calls for stats in stats_clients)
        result.api_calls_by_endpoint = {}
        for api_client in stats_clients:
            for endpoint, count in api_client.stats.calls_by_endpoint.items():
                result.api_calls_by_endpoint[endpoint] = result.api_calls_by_endpoint.get(endpoint, 0) + int(count)
        result.api_time_seconds = round(sum(stats.stats.api_time_seconds for stats in stats_clients), 2)
        result.rate_limit_hits = sum(stats.stats.rate_limit_hits for stats in stats_clients)
        result.rate_limit_sleeps = sum(stats.stats.rate_limit_sleeps for stats in stats_clients)
        result.last_rate_limit = next(
            (stats.stats.last_rate_limit for stats in reversed(stats_clients) if stats.stats.last_rate_limit),
            None,
        )

    return result


def score_name_match(event_name: str, aliases: Iterable[str]) -> float:
    event_variants = normalize_team_variants(event_name)
    if not event_variants:
        return 0.0
    event_variants = [variant for variant in event_variants if variant not in TEAM_VARIANT_NOISE]
    if not event_variants:
        return 0.0
    best = 0.0
    for alias in aliases:
        if not alias or alias in TEAM_VARIANT_NOISE:
            continue
        for event_norm in event_variants:
            if event_norm == alias:
                return 1.0
            # Providers sometimes expand a short local name with a formal
            # club name (for example, SportMonks "Amed SK" versus Odds API
            # "Amed Sportif Faaliyetler"). Treat a distinctive four-character
            # prefix/suffix as a strong match; kickoff and the opposite team
            # are still checked by match_event_to_fixture, preventing broad
            # names from matching unrelated fixtures.
            if (
                len(alias) >= PREFIX_SUFFIX_MINIMUM_LENGTH
                and (event_norm.startswith(alias) or event_norm.endswith(alias))
            ):
                best = max(best, PREFIX_SUFFIX_SCORE)
            elif (
                len(event_norm) >= PREFIX_SUFFIX_MINIMUM_LENGTH
                and (alias.startswith(event_norm) or alias.endswith(event_norm))
            ):
                best = max(best, PREFIX_SUFFIX_SCORE)
            score = difflib.SequenceMatcher(None, event_norm, alias).ratio()
            if score > best:
                best = score
    return best


def fixture_has_placeholder_kickoff(value: Optional[datetime]) -> bool:
    if value is None:
        return False
    return value.hour == 0 and value.minute == 0 and value.second == 0


def kickoff_match_rank(
    event_dt: Optional[datetime],
    fixture_dt: Optional[datetime],
    home_score: float,
    away_score: float,
) -> Optional[Tuple[int, float]]:
    if event_dt is None or fixture_dt is None:
        return 0, 0.0
    delta_hours = abs((fixture_dt - event_dt).total_seconds()) / 3600.0
    if delta_hours <= NEAR_KICKOFF_HOURS:
        return 0, delta_hours
    # SportMonks sometimes leaves upcoming kickoffs at 00:00:00 until a later refresh.
    # When both team names are effectively exact, allow a wider window so those fixtures
    # still ingest odds instead of being dropped on date mismatch alone.
    if (
        fixture_has_placeholder_kickoff(fixture_dt)
        and home_score >= EXACT_TEAM_SCORE
        and away_score >= EXACT_TEAM_SCORE
        and delta_hours <= PLACEHOLDER_KICKOFF_DRIFT_HOURS
    ):
        return 1, delta_hours
    if (
        home_score >= EXACT_TEAM_SCORE
        and away_score >= EXACT_TEAM_SCORE
        and delta_hours <= EXACT_NAME_KICKOFF_DRIFT_HOURS
    ):
        return 2, delta_hours
    return None


def authoritative_event_date_match(event_dt: Optional[datetime], fixture: Dict[str, object]) -> bool:
    """P3 source kickoffs must identify the same provider event before odds are fetched."""
    source_dt = fixture.get("source_match_starting_at")
    if source_dt is None:
        return True
    return (event_dt is not None and not other_day_unannounced(source_dt, event_dt)
            and abs((source_dt - event_dt).total_seconds()) <= NEAR_KICKOFF_HOURS * 3600)


def attach_league_team_names(session, fixtures: List[Dict[str, object]]) -> None:
    """Give each fixture its league's team names, for names_closest_team."""
    names: Dict[int, List[str]] = {}
    rows = session.execute(text(
        """
        select f.league_id, t.name from fixtures f join teams t on t.id = f.home_team_id
        union
        select f.league_id, t.name from fixtures f join teams t on t.id = f.away_team_id
        """
    ))
    for league_id, name in rows:
        if name and league_id is not None:
            names.setdefault(int(league_id), []).append(str(name))
    for fixture in fixtures:
        fixture["league_team_names"] = names.get(int(fixture["league_id"]), [])


def names_closest_team(event_name: str, team_name: str, league_team_names: List[str]) -> bool:
    """Whether a provider name belongs to this team and not a similar one.

    score_name_match gives "Dundee United" an exact score for Dundee, which is
    safe only beside a close kickoff. Here every other team in the league that
    also scores exact must be a clearly worse fit for the whole name. When a
    longer team name contains this one, as with Dundee, extra words such as
    "Utd" may mean the other club, so the whole name must be the same.
    """
    def core(value: str) -> List[str]:
        return [token for token in normalize_name_tokens(value.replace("&", "and")) if token not in TEAM_TOKEN_DROP]

    def fit(team: str) -> Tuple[bool, bool, float]:
        event_tokens, team_tokens = core(event_name), core(team)
        return (
            set(team_tokens) <= set(event_tokens) or set(event_tokens) <= set(team_tokens),
            bool(event_tokens and team_tokens) and event_tokens[0] == team_tokens[0],
            max(difflib.SequenceMatcher(None, "".join(event_tokens), "".join(team_tokens)).ratio(),
                difflib.SequenceMatcher(None, normalize_name(event_name), normalize_name(team)).ratio()),
        )

    own_tokens = core(team_name)
    if (any(set(own_tokens) < set(core(rival)) for rival in league_team_names)
            and core(event_name) != own_tokens):
        return False
    own_fit = fit(team_name)
    return team_name in league_team_names and all(
        score_name_match(event_name, team_aliases(rival)) < EXACT_TEAM_SCORE or fit(rival) < own_fit
        for rival in league_team_names if rival != team_name
    )


def same_provider_event(first: Dict[str, object], second: Dict[str, object]) -> bool:
    """Whether two provider observations agree on teams, status and time."""
    def instant(value: object) -> Optional[datetime]:
        try:
            parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except ValueError:
            return None
        return parsed.astimezone(timezone.utc) if parsed.tzinfo else None

    return (all(first.get(key) == second.get(key) for key in ("home", "away", "status"))
            and instant(first.get("date")) is not None
            and instant(first.get("date")) == instant(second.get("date")))


def open_fixture(fixture: dict) -> bool:
    return (not fixture.get("provider_placeholder") and not fixture.get("provider_participant_placeholder")
            and all(str(fixture.get(key) or "").upper() == "NS" for key in ("status", "status_code"))
            and all(fixture.get(key) is None for key in ("home_score", "away_score", "home_ht_score", "away_ht_score"))
            and fixture.get("has_provider_scores") is False)


def names_match_fixture(event: dict, fixture: dict) -> bool:
    return all(names_closest_team(str(event.get(side) or ""), str(fixture.get(f"{side}_team_name") or ""),
                                  fixture.get("league_team_names") or []) for side in ("home", "away"))


def future_pending(event: dict, fixture: dict) -> bool:
    now = utc_now_naive()
    return (str(event.get("status") or "").strip().lower() == "pending"
            and fixture["source_match_starting_at"] > now
            and _event_start(event).replace(tzinfo=None) > now)


def sole_event_for_open_fixture(
    fixture: Dict[str, object],
    stale_candidates_by_fixture: Dict[int, List[Dict[str, object]]],
) -> Optional[Dict[str, object]]:
    """Return the one provider event that names exactly these teams, or None.

    Candidates already score as exact for both teams, home and away, and are
    within 72 hours. The fixture must not have started, the names must fit no
    other team in the league better, and no other fixture may claim the event.
    """
    candidates = stale_candidates_by_fixture.get(int(fixture["fixture_id"]), [])
    if not isinstance(fixture.get("source_match_starting_at"), datetime) or len(candidates) != 1:
        return None
    event = candidates[0]
    if not open_fixture(fixture) or not names_match_fixture(event, fixture):
        return None
    claims = sum(other["event_id"] == event["event_id"]
                 for others in stale_candidates_by_fixture.values() for other in others)
    return event if claims == 1 else None


def _event_start(event: Dict[str, object]) -> datetime:
    return datetime.fromisoformat(str(event["date"]).replace("Z", "+00:00")).astimezone(timezone.utc)


def other_day_event_for_unannounced_kickoff(
    fixture: Dict[str, object],
    stale_candidates_by_fixture: Dict[int, List[Dict[str, object]]],
) -> bool:
    """Whether this 00:00 fixture is certain but its date is not confirmed.

    Its odds are held back. Accepting the other date could publish in-play
    prices: a match played the day before would still look unplayed here.
    """
    event = sole_event_for_open_fixture(fixture, stale_candidates_by_fixture)
    return event is not None and other_day_unannounced(
        fixture["source_match_starting_at"].replace(tzinfo=timezone.utc), _event_start(event))


def same_day_event_for_unannounced_kickoff(
    fixture: Dict[str, object],
    stale_candidates_by_fixture: Dict[int, List[Dict[str, object]]],
    day_events: Dict[int, Dict[str, object]],
) -> Optional[Dict[str, object]]:
    """Return the one provider event that must be this fixture, or None.

    P3 holds every event to three hours from kickoff. A fixture stored at
    00:00 UTC has no announced time, so that check rejects its real event.
    Accept only a sole clear event, on the same UTC date, that the provider's
    list for that day confirms as pending.
    """
    event = sole_event_for_open_fixture(fixture, stale_candidates_by_fixture)
    if event is None:
        return None
    confirmed = day_events.get(int(event["event_id"])) or {}
    if (str(event.get("status") or "").strip().lower() != "pending"
            or not same_provider_event(confirmed, event)):
        return None
    if not same_day_unannounced(fixture["source_match_starting_at"], _event_start(event)):
        return None
    return event


def match_event_to_fixture(event: Dict[str, object], fixtures: List[Dict[str, object]]) -> Optional[Dict[str, object]]:
    if not fixtures:
        return None
    event_home = str(event.get("home") or "")
    event_away = str(event.get("away") or "")
    event_date = event.get("date") or ""
    event_date_has_timezone = False
    try:
        event_dt = datetime.fromisoformat(str(event_date).replace("Z", "+00:00"))
        if event_dt.tzinfo:
            event_date_has_timezone = True
            event_dt = event_dt.astimezone(timezone.utc).replace(tzinfo=None)
    except Exception:
        event_dt = None
    best = None
    best_score = 0.0
    best_min = 0.0
    best_time_rank = 99
    best_delta_hours = float("inf")
    second_best = 0.0
    for fixture in fixtures:
        if fixture.get("source_match_starting_at") is not None and not event_date_has_timezone:
            continue
        fixture_dt = fixture.get("source_match_starting_at") or fixture.get("starting_at")
        home_score = score_name_match(event_home, fixture.get("home_alias") or [])
        away_score = score_name_match(event_away, fixture.get("away_alias") or [])
        if not authoritative_event_date_match(event_dt, fixture):
            continue
        time_match = kickoff_match_rank(event_dt, fixture_dt, home_score, away_score)
        if time_match is None:
            continue
        time_rank, delta_hours = time_match
        combined = home_score + away_score
        if (
            combined > best_score
            or (
                math.isclose(combined, best_score)
                and (
                    time_rank < best_time_rank
                    or (
                        time_rank == best_time_rank
                        and delta_hours < best_delta_hours
                    )
                )
            )
        ):
            second_best = best_score
            best_score = combined
            best_min = min(home_score, away_score)
            best_time_rank = time_rank
            best_delta_hours = delta_hours
            best = fixture

    if not best:
        return None
    if best_min < MINIMUM_TEAM_SCORE:
        return None
    if best_score >= EXACT_COMBINED_SCORE:
        return best
    if best_score >= DISAMBIGUATED_COMBINED_SCORE and (best_score - second_best) >= MINIMUM_SCORE_MARGIN:
        return best
    return None


def load_fixture_player_map(session, fixture_id: int) -> Dict[str, List[Tuple[int, Optional[int]]]]:
    rows = session.execute(
        text(
            """
            select fp.player_id,
                   fp.team_id,
                   p.name,
                   p.common_name,
                   p.short_name,
                   fp.name as fixture_name
            from fixture_players fp
            left join players p on p.id = fp.player_id
            where fp.fixture_id = :fixture_id
            """
        ),
        {"fixture_id": fixture_id},
    ).fetchall()
    mapping: Dict[str, List[Tuple[int, Optional[int]]]] = {}
    for player_id, team_id, name, common_name, short_name, fixture_name in rows:
        if not player_id:
            continue
        for candidate in (name, common_name, short_name, fixture_name):
            if not candidate:
                continue
            for normalized in name_variants(str(candidate)):
                if not normalized:
                    continue
                mapping.setdefault(normalized, []).append(
                    (int(player_id), int(team_id) if team_id else None)
                )
    return mapping


def load_team_player_map(session, team_ids: Iterable[int]) -> Dict[str, List[Tuple[int, Optional[int]]]]:
    ids = [int(x) for x in team_ids if x]
    if not ids:
        return {}
    stmt = text(
        """
        select id, team_id, name, common_name, short_name
        from players
        where team_id in :team_ids
        """
    ).bindparams(bindparam("team_ids", expanding=True))
    rows = session.execute(stmt, {"team_ids": ids}).fetchall()
    mapping: Dict[str, List[Tuple[int, Optional[int]]]] = {}
    for player_id, team_id, name, common_name, short_name in rows:
        if not player_id:
            continue
        for candidate in (name, common_name, short_name):
            if not candidate:
                continue
            for normalized in name_variants(str(candidate)):
                if not normalized:
                    continue
                mapping.setdefault(normalized, []).append(
                    (int(player_id), int(team_id) if team_id else None)
                )
    return mapping


def load_fixture_display_name_map(session, team_ids: Iterable[int]) -> Dict[str, Set[int]]:
    """Exact display names only, confined to the two teams in this fixture."""
    ids = [int(x) for x in team_ids if x]
    if not ids:
        return {}
    stmt = text(
        "select id, display_name from players where team_id in :team_ids "
        "and display_name is not null"
    ).bindparams(bindparam("team_ids", expanding=True))
    mapping: Dict[str, Set[int]] = {}
    for player_id, display_name in session.execute(stmt, {"team_ids": ids}).fetchall():
        normalized = normalize_name(str(display_name))
        if normalized:
            mapping.setdefault(normalized, set()).add(int(player_id))
    return mapping


def fetch_team_player_counts(session, team_ids: Iterable[int]) -> Dict[int, int]:
    ids = [int(x) for x in team_ids if x]
    if not ids:
        return {}
    stmt = text(
        """
        select team_id, count(*) as cnt
        from players
        where team_id in :team_ids
        group by team_id
        """
    ).bindparams(bindparam("team_ids", expanding=True))
    rows = session.execute(stmt, {"team_ids": ids}).fetchall()
    return {int(team_id): int(count) for team_id, count in rows}


def build_fuzzy_candidates(session, team_ids: Iterable[int]) -> List[Dict[str, object]]:
    ids = [int(x) for x in team_ids if x]
    if not ids:
        return []
    stmt = text(
        """
        select id, team_id, name, common_name, short_name
        from players
        where team_id in :team_ids
        """
    ).bindparams(bindparam("team_ids", expanding=True))
    rows = session.execute(stmt, {"team_ids": ids}).fetchall()
    candidates: List[Dict[str, object]] = []
    seen = set()
    for player_id, team_id, name, common_name, short_name in rows:
        for candidate_name in (name, common_name, short_name):
            if not candidate_name:
                continue
            tokens = normalize_name_tokens(str(candidate_name))
            if not tokens:
                continue
            first_initial = tokens[0][0]
            first = tokens[0]
            last = tokens[-1]
            key = (int(player_id), first_initial, last)
            if key in seen:
                continue
            seen.add(key)
            candidates.append(
                {
                    "player_id": int(player_id),
                    "team_id": int(team_id) if team_id else None,
                    "first_initial": first_initial,
                    "first": first,
                    "last": last,
                    "name": str(candidate_name),
                }
            )
    return candidates


def fuzzy_match_player(
    raw_name: str,
    candidates: Iterable[Dict[str, object]],
    min_ratio: float = 0.9,
) -> Optional[Tuple[Dict[str, object], float]]:
    tokens = normalize_name_tokens(raw_name)
    if len(tokens) < 2:
        return None
    first_initial = tokens[0][0]
    last = tokens[-1]
    best = None
    best_score = 0.0
    tie = False
    for candidate in candidates:
        cand_first = candidate.get("first_initial") or ""
        if cand_first and cand_first != first_initial:
            continue
        cand_last = candidate.get("last") or ""
        if not cand_last:
            continue
        score = difflib.SequenceMatcher(None, last, str(cand_last)).ratio()
        if score < min_ratio:
            continue
        if score > best_score + 1e-6:
            best_score = score
            best = candidate
            tie = False
        elif abs(score - best_score) <= 1e-6:
            tie = True
    if best and not tie:
        return best, best_score
    return None


# Chelsea uses "Josh Acheampong" for the player registered as Joshua Kofi
# Acheampong. Resolve this documented alias only inside the fixture teams.
VERIFIED_PLAYER_NAME_ALIASES = {
    "joshacheampong": "joshuakofiacheampong",
}


def resolve_player_id(
    raw_name: str,
    fixture_map: Dict[str, List[Tuple[int, Optional[int]]]],
    team_map: Dict[str, List[Tuple[int, Optional[int]]]],
    team_ids: Optional[Iterable[int]] = None,
    fuzzy_candidates: Optional[List[Dict[str, object]]] = None,
) -> Optional[int]:
    raw_tokens = normalize_name_tokens(raw_name)
    raw_first = raw_tokens[0] if len(raw_tokens) >= 2 else ""
    require_first_match = len(raw_first) > 1
    team_id_set = {int(x) for x in team_ids or [] if x}
    candidate_first: Dict[int, str] = {}
    for candidate in fuzzy_candidates or []:
        player_id = candidate.get("player_id")
        if player_id is None:
            continue
        first = str(candidate.get("first") or "")
        existing = candidate_first.get(int(player_id), "")
        if not existing or (len(existing) <= 1 and len(first) > 1):
            candidate_first[int(player_id)] = first

    def apply_first_name_filter(
        candidates: List[Tuple[int, Optional[int]]],
    ) -> List[Tuple[int, Optional[int]]]:
        if not require_first_match:
            return candidates
        filtered: List[Tuple[int, Optional[int]]] = []
        for pid, tid in candidates:
            first = candidate_first.get(pid, "")
            if not first or len(first) <= 1:
                continue
            if first == raw_first:
                filtered.append((pid, tid))
        return filtered

    variants = name_variants(raw_name)
    if not variants:
        return None
    saw_candidates = False
    for variant in variants:
        candidates = fixture_map.get(variant)
        if candidates:
            saw_candidates = True
            filtered = [
                (pid, tid)
                for pid, tid in candidates
                if not team_id_set or (tid and tid in team_id_set)
            ]
            if filtered:
                candidates = filtered
            candidates = apply_first_name_filter(candidates)
            if not candidates:
                continue
            unique = {pid for pid, _ in candidates}
            if len(unique) == 1:
                return next(iter(unique))
            continue
    for variant in variants:
        candidates = team_map.get(variant)
        if candidates:
            saw_candidates = True
            filtered = [
                (pid, tid)
                for pid, tid in candidates
                if not team_id_set or (tid and tid in team_id_set)
            ]
            if filtered:
                candidates = filtered
            candidates = apply_first_name_filter(candidates)
            if not candidates:
                continue
            unique = {pid for pid, _ in candidates}
            if len(unique) == 1:
                return next(iter(unique))
            continue
    alias_target = VERIFIED_PLAYER_NAME_ALIASES.get(normalize_name(raw_name))
    if alias_target:
        alias_matches = {
            pid for pid, tid in team_map.get(alias_target, [])
            if tid is not None and tid in team_id_set
        }
        # A missing, wrong-team, or duplicate roster identity remains unknown.
        return next(iter(alias_matches)) if len(alias_matches) == 1 else None
    # Some providers publish a player's established mononym even when the
    # source database only stores their full legal name (for example,
    # ``Evanilson`` vs ``Francisco Evanilson de Lima Barbosa``). Resolve that
    # form only when the token identifies exactly one player across the two
    # fixture squads; common or duplicated tokens must continue to fail closed.
    if len(raw_tokens) == 1 and len(raw_tokens[0]) >= 4:
        mononym = raw_tokens[0]
        mononym_matches = {
            int(candidate["player_id"])
            for candidate in fuzzy_candidates or []
            if candidate.get("player_id") is not None
            and (
                not team_id_set
                or (
                    candidate.get("team_id") is not None
                    and int(candidate["team_id"]) in team_id_set
                )
            )
            and mononym in normalize_name_tokens(str(candidate.get("name") or ""))
        }
        if len(mononym_matches) == 1:
            return next(iter(mononym_matches))
    if fuzzy_candidates and not saw_candidates:
        fuzzy_match = fuzzy_match_player(raw_name, fuzzy_candidates)
        if fuzzy_match:
            candidate, _score = fuzzy_match
            return int(candidate["player_id"])
    return None


def upsert_outcomes(session, rows: List[Dict], preserve_existing: bool = False) -> None:
    if not rows:
        return
    rows = dedupe_outcome_rows(rows)
    if not rows:
        return
    conflict_sql = (
        "do nothing"
        if preserve_existing
        else """
        do update set
          participant_type = coalesce(excluded.participant_type, odds_outcomes.participant_type),
          participant_id = excluded.participant_id,
          price_decimal = excluded.price_decimal,
          price_american = excluded.price_american,
          last_updated_at = excluded.last_updated_at
        """
    )
    sql = text(
        f"""
        insert into odds_outcomes (
          fixture_id, bookmaker_id, market_key, selection_key,
          participant_type, participant_id, line,
          price_decimal, price_american, last_updated_at
        ) values (
          :fixture_id, :bookmaker_id, :market_key, :selection_key,
          :participant_type, :participant_id, :line,
          :price_decimal, :price_american, :last_updated_at
        )
        on conflict(fixture_id, bookmaker_id, market_key, selection_key, line)
        {conflict_sql}
        """
    )
    session.execute(sql, rows)


def _stage_json_row(row: Dict[str, object]) -> Dict[str, object]:
    payload = dict(row)
    updated_at = payload.get("last_updated_at")
    if isinstance(updated_at, datetime):
        payload["last_updated_at"] = updated_at.isoformat()
    return payload


def _stage_db_row(row: Dict[str, object]) -> Dict[str, object]:
    payload = dict(row)
    updated_at = payload.get("last_updated_at")
    if isinstance(updated_at, str):
        payload["last_updated_at"] = parse_timestamp(updated_at)
    return payload


class OddsStageWriter:
    """Write a complete, atomic, line-delimited odds mutation bundle."""

    def __init__(self, path: Path, *, priority: Optional[str], calendar_history: bool) -> None:
        self.path = path
        self.temp_path = path.with_name(f".{path.name}.tmp")
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.temp_path.unlink(missing_ok=True)
        opener = gzip.open if str(path).endswith(".gz") else open
        self.handle = opener(self.temp_path, "wt", encoding="utf-8")
        self.operation_count = 0
        self.row_count = 0
        self.identity_exclusion_ids: List[int] = []
        self.schedule_hold_ids: List[int] = []
        self.handle.write(json.dumps({
            "type": "header",
            "schema_version": ODDS_STAGE_SCHEMA_VERSION,
            "generated_at": utc_now_iso(),
            "priority": priority,
            "calendar_history": calendar_history,
            **({"identity_isolation_policy_version": P3_ISOLATION_POLICY_VERSION} if priority == "p3" else {}),
        }, separators=(",", ":")) + "\n")

    def write_operation(
        self,
        *,
        fixture_id: int,
        bookmaker_id: int,
        market_keys: Iterable[str],
        rows: List[Dict[str, object]],
    ) -> None:
        serialized_rows = [_stage_json_row(row) for row in rows]
        self.handle.write(json.dumps({
            "type": "operation",
            "fixture_id": int(fixture_id),
            "bookmaker_id": int(bookmaker_id),
            "market_keys": sorted({str(key) for key in market_keys if key}),
            "rows": serialized_rows,
        }, separators=(",", ":")) + "\n")
        self.operation_count += 1
        self.row_count += len(serialized_rows)

    def write_identity_exclusion(self, fixture_id: int) -> None:
        if self.identity_exclusion_ids:
            raise ValueError("P3 stage permits at most one identity exclusion")
        self.identity_exclusion_ids.append(int(fixture_id))
        self.handle.write(json.dumps({
            "type": "identity_exclusion",
            "fixture_id": int(fixture_id),
            "reason": "identity_conflict",
        }, separators=(",", ":")) + "\n")
        self.operation_count += 1

    def write_schedule_hold(self, fixture_id: int) -> None:
        self.schedule_hold_ids.append(int(fixture_id))
        self.handle.write(json.dumps({"type": "schedule_hold", "fixture_id": int(fixture_id)}, separators=(",", ":")) + "\n")
        self.operation_count += 1

    def complete(self) -> None:
        self.handle.write(json.dumps({
            "type": "trailer",
            "complete": True,
            "operation_count": self.operation_count,
            "row_count": self.row_count,
            **({"identity_exclusion_ids": self.identity_exclusion_ids} if self.identity_exclusion_ids else {}),
            **({"schedule_hold_ids": self.schedule_hold_ids} if self.schedule_hold_ids else {}),
        }, separators=(",", ":")) + "\n")
        self.handle.flush()
        self.handle.close()
        with self.temp_path.open("rb") as completed_stage:
            os.fsync(completed_stage.fileno())
        os.replace(self.temp_path, self.path)
        digest = hashlib.sha256()
        with self.path.open("rb") as stage_file:
            for chunk in iter(lambda: stage_file.read(1024 * 1024), b""):
                digest.update(chunk)
        checksum_path = self.path.with_name(f"{self.path.name}.sha256")
        checksum_temp = checksum_path.with_name(f".{checksum_path.name}.tmp")
        checksum_temp.write_text(f"{digest.hexdigest()}  {self.path.name}\n", encoding="utf-8")
        os.replace(checksum_temp, checksum_path)

    def abort(self) -> None:
        if not self.handle.closed:
            self.handle.close()
        self.temp_path.unlink(missing_ok=True)


def _parse_stage_generated_at(value: object) -> datetime:
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _verify_stage_checksum(path: Path) -> None:
    checksum_path = path.with_name(f"{path.name}.sha256")
    if not checksum_path.is_file():
        raise ValueError(f"odds stage checksum is missing: {checksum_path}")
    expected = checksum_path.read_text(encoding="utf-8").strip().split()[0]
    if len(expected) != 64:
        raise ValueError("odds stage checksum is invalid")
    digest = hashlib.sha256()
    with path.open("rb") as stage_file:
        for chunk in iter(lambda: stage_file.read(1024 * 1024), b""):
            digest.update(chunk)
    if digest.hexdigest() != expected:
        raise ValueError("odds stage checksum does not match")


def apply_odds_stage(path: Path, max_age_minutes: int) -> Dict[str, int]:
    """Apply one complete staged bundle in a single SQLite transaction."""
    if not path.is_file():
        raise SystemExit(f"Odds stage does not exist: {path}")
    try:
        _verify_stage_checksum(path)
    except ValueError as exc:
        raise SystemExit(f"Refusing odds stage apply: {exc}") from exc
    opener = gzip.open if str(path).endswith(".gz") else open
    engine = get_engine()
    session = get_session(engine)
    Base.metadata.create_all(engine)
    header: Optional[Dict[str, object]] = None
    trailer: Optional[Dict[str, object]] = None
    operation_count = 0
    row_count = 0
    staged_row_count = 0
    skipped_out_of_scope = 0
    identity_exclusion_ids: List[int] = []
    schedule_hold_ids: List[int] = []
    fixture_scope_cache: Dict[int, bool] = {}
    now_utc = datetime.now(timezone.utc)

    def p3_owns_fixture(fixture_id: int) -> bool:
        owned = fixture_scope_cache.get(fixture_id)
        if owned is None:
            starting_at = session.execute(
                text("select starting_at from fixtures where id = :fixture_id"),
                {"fixture_id": fixture_id},
            ).scalar_one_or_none()
            if isinstance(starting_at, str):
                starting_at = parse_timestamp(starting_at)
            if isinstance(starting_at, datetime) and starting_at.tzinfo is not None:
                starting_at = starting_at.astimezone(timezone.utc).replace(tzinfo=None)
            owned = fixture_priority_bucket(
                starting_at if isinstance(starting_at, datetime) else None,
                now_utc.replace(tzinfo=None),
            ) == "p3"
            fixture_scope_cache[fixture_id] = owned
        return owned

    try:
        with opener(path, "rt", encoding="utf-8") as handle:
            for line_number, raw_line in enumerate(handle, start=1):
                if not raw_line.strip():
                    continue
                record = json.loads(raw_line)
                record_type = record.get("type")
                if record_type == "header":
                    if line_number != 1 or header is not None:
                        raise ValueError("stage header must be the first and only header")
                    if record.get("schema_version") != ODDS_STAGE_SCHEMA_VERSION:
                        raise ValueError("unsupported odds stage schema version")
                    if record.get("priority") == "p3" and record.get("identity_isolation_policy_version") != P3_ISOLATION_POLICY_VERSION:
                        raise ValueError("P3 isolation policy is absent from stage")
                    generated_at = _parse_stage_generated_at(record.get("generated_at"))
                    age_minutes = (now_utc - generated_at).total_seconds() / 60
                    if age_minutes < -5 or age_minutes > max_age_minutes:
                        raise ValueError(
                            f"odds stage age {age_minutes:.1f}m is outside allowed range"
                        )
                    header = record
                    continue
                if record_type == "trailer":
                    if header is None or trailer is not None:
                        raise ValueError("stage has an invalid trailer")
                    trailer = record
                    continue
                if header is None or trailer is not None or record_type not in {"operation", "identity_exclusion", "schedule_hold"}:
                    raise ValueError(f"invalid odds stage record at line {line_number}")
                if record_type == "identity_exclusion":
                    fixture_id = record.get("fixture_id")
                    if (header.get("priority") != "p3" or type(fixture_id) is not int or fixture_id <= 0
                            or record.get("reason") != "identity_conflict" or identity_exclusion_ids):
                        raise ValueError("invalid P3 identity exclusion operation")
                    local_start = session.execute(
                        text("select starting_at from fixtures where id = :fixture_id"),
                        {"fixture_id": fixture_id},
                    ).scalar_one_or_none()
                    if isinstance(local_start, str):
                        local_start = parse_timestamp(local_start)
                    if isinstance(local_start, datetime) and local_start.tzinfo is not None:
                        local_start = local_start.astimezone(timezone.utc).replace(tzinfo=None)
                    if not isinstance(local_start, datetime) or fixture_priority_bucket(local_start, now_utc.replace(tzinfo=None)) != "p3":
                        raise ValueError("P3 identity exclusion is outside its owned fixture scope")
                    session.execute(text("delete from odds_outcomes where fixture_id = :fixture_id"), {"fixture_id": fixture_id})
                    identity_exclusion_ids.append(fixture_id)
                    operation_count += 1
                    continue
                if record_type == "schedule_hold":
                    fixture_id = record.get("fixture_id")
                    if header.get("priority") != "p3" or type(fixture_id) is not int or fixture_id in schedule_hold_ids:
                        raise ValueError("invalid P3 schedule hold")
                    schedule_hold_ids.append(fixture_id)
                    if p3_owns_fixture(fixture_id):
                        session.execute(text("delete from odds_outcomes where fixture_id = :fixture_id"), {"fixture_id": fixture_id})
                        operation_count += 1
                    else:
                        skipped_out_of_scope += 1
                    continue
                fixture_id = int(record["fixture_id"])
                bookmaker_id = int(record["bookmaker_id"])
                market_keys = [str(key) for key in record.get("market_keys") or [] if key]
                rows = [_stage_db_row(row) for row in record.get("rows") or []]
                staged_row_count += len(rows)
                if fixture_id <= 0 or bookmaker_id <= 0 or not market_keys:
                    raise ValueError(f"invalid odds stage operation at line {line_number}")
                if any(int(row.get("fixture_id") or 0) != fixture_id for row in rows):
                    raise ValueError(f"mixed fixture ids in stage operation at line {line_number}")
                if any(int(row.get("bookmaker_id") or 0) != bookmaker_id for row in rows):
                    raise ValueError(f"mixed bookmaker ids in stage operation at line {line_number}")
                if any(str(row.get("market_key") or "") not in market_keys for row in rows):
                    raise ValueError(f"undeclared market key in stage operation at line {line_number}")

                if header.get("priority") == "p3" and not p3_owns_fixture(fixture_id):
                    skipped_out_of_scope += 1
                    continue

                preserve_existing = bool(header.get("calendar_history"))
                if not preserve_existing:
                    delete_fixture_market_rows(
                        session,
                        fixture_id,
                        bookmaker_id,
                        market_keys,
                    )
                if rows:
                    upsert_outcomes(session, rows, preserve_existing=preserve_existing)
                operation_count += 1
                row_count += len(rows)

        if header is None or trailer is None or trailer.get("complete") is not True:
            raise ValueError("odds stage is incomplete")
        if int(trailer.get("operation_count", -1)) != operation_count + skipped_out_of_scope:
            raise ValueError("odds stage operation count does not match trailer")
        if trailer.get("identity_exclusion_ids", []) != identity_exclusion_ids:
            raise ValueError("P3 identity exclusion trailer does not match")
        if trailer.get("schedule_hold_ids", []) != schedule_hold_ids:
            raise ValueError("P3 schedule hold trailer does not match")
        expected_rows = int(trailer.get("row_count", -1))
        if expected_rows != staged_row_count:
            raise ValueError("odds stage row count does not match trailer")
        session.commit()
    except Exception as exc:
        session.rollback()
        raise SystemExit(f"Refusing odds stage apply: {exc}") from exc
    finally:
        session.close()
    return {
        "operations_applied": operation_count,
        "rows_applied": row_count,
        "operations_skipped_out_of_scope": skipped_out_of_scope,
    }


def normalize_outcome_line(value: object) -> Optional[float]:
    parsed = parse_float(value)
    if parsed is None:
        return None
    return round(parsed, 6)


def outcome_write_key(row: Dict[str, object]) -> Tuple[int, int, str, str, Optional[float]]:
    return (
        int(row.get("fixture_id") or 0),
        int(row.get("bookmaker_id") or 0),
        str(row.get("market_key") or ""),
        str(row.get("selection_key") or ""),
        normalize_outcome_line(row.get("line")),
    )


def should_replace_outcome_row(current: Dict[str, object], candidate: Dict[str, object]) -> bool:
    current_updated = current.get("last_updated_at")
    candidate_updated = candidate.get("last_updated_at")
    if candidate_updated and (not current_updated or candidate_updated > current_updated):
        return True
    if current_updated and candidate_updated and current_updated > candidate_updated:
        return False
    current_participant_id = current.get("participant_id")
    candidate_participant_id = candidate.get("participant_id")
    if current_participant_id is None and candidate_participant_id is not None:
        return True
    current_participant_type = current.get("participant_type")
    candidate_participant_type = candidate.get("participant_type")
    if not current_participant_type and candidate_participant_type:
        return True
    return False


def dedupe_outcome_rows(rows: List[Dict[str, object]]) -> List[Dict[str, object]]:
    deduped: Dict[Tuple[int, int, str, str, Optional[float]], Dict[str, object]] = {}
    for row in rows:
        key = outcome_write_key(row)
        current = deduped.get(key)
        if current is None or should_replace_outcome_row(current, row):
            deduped[key] = row
    collapsed = len(rows) - len(deduped)
    if collapsed > 0:
        log.warning(
            "Collapsed %s duplicate odds_outcomes rows before SQLite upsert for fixture=%s bookmaker=%s",
            collapsed,
            rows[0].get("fixture_id"),
            rows[0].get("bookmaker_id"),
        )
    return list(deduped.values())


def set_prematch_hold(session, fixture_id: int, hold: bool) -> None:
    """Persist removal across delivery retries. Only the owning lane can clear a hold."""
    session.execute(text("create table if not exists odds_prematch_holds (fixture_id integer primary key)"))
    params = {"id": fixture_id}
    if hold:
        session.execute(text("delete from odds_outcomes where fixture_id=:id"), params)
        session.execute(text("insert or ignore into odds_prematch_holds values (:id)"), params)
    else:
        session.execute(text("delete from odds_prematch_holds where fixture_id=:id"), params)


def delete_fixture_market_rows(
    session,
    fixture_id: int,
    bookmaker_id: int,
    market_keys: Iterable[str],
) -> None:
    keys = [key for key in market_keys if key]
    if not keys:
        return
    stmt = (
        text(
            """
            delete from odds_outcomes
            where fixture_id = :fixture_id
              and bookmaker_id = :bookmaker_id
              and market_key in :market_keys
            """
        )
        .bindparams(bindparam("market_keys", expanding=True))
    )
    session.execute(
        stmt,
        {"fixture_id": fixture_id, "bookmaker_id": bookmaker_id, "market_keys": keys},
    )


def delete_invalid_goals_over_under(
    session,
    league_ids: Iterable[int],
    days_back: int,
    days_forward: int,
    calendar_history: bool = False,
) -> int:
    league_list = [int(value) for value in league_ids if value]
    if not league_list:
        return 0
    start_dt, end_dt = fixture_window_bounds(days_back, days_forward, calendar_history)
    start_dt_sql = sqlite_utc_timestamp(start_dt)
    end_dt_sql = sqlite_utc_timestamp(end_dt)
    stmt = (
        text(
            """
            delete from odds_outcomes
            where fixture_id in (
                select id
                from fixtures
                where league_id in :league_ids
                  and starting_at >= :start_dt
                  and starting_at < :end_dt
            )
              and market_key in ('goals_over_under','goals_over_under_first_half')
              and (selection_key not in ('over','under') or line is null)
            """
        )
        .bindparams(bindparam("league_ids", expanding=True))
    )
    result = session.execute(
        stmt,
        {"league_ids": league_list, "start_dt": start_dt_sql, "end_dt": end_dt_sql},
    )
    return int(result.rowcount or 0)


def market_over_under_rows(
    fixture_id: int,
    bookmaker_id: int,
    market_key: str,
    odds_list: List[Dict[str, object]],
    participant_type: Optional[str],
    participant_id: Optional[int],
    updated_at: Optional[datetime],
    selection_prefix: Optional[str] = None,
) -> List[Dict[str, object]]:
    rows: List[Dict[str, object]] = []
    for odd in odds_list or []:
        entries: Dict[Tuple[str, float], float] = {}
        line = extract_over_under_line(odd)
        over_price = parse_float(odd.get("over"))
        under_price = parse_float(odd.get("under"))
        if line is not None:
            line = round(line, 2)
            if over_price is not None:
                entries[("over", line)] = over_price
            if under_price is not None:
                entries[("under", line)] = under_price

        if not entries:
            side = parse_side_from_text(odd.get("label") or odd.get("name"))
            price = parse_float(odd.get("price") or odd.get("odd"))
            if side and price is not None:
                line = extract_over_under_line(odd)
                if line is not None:
                    line = round(line, 2)
                    entries[(side, line)] = price

        if not entries:
            for key, value in odd.items():
                if key in {"hdp", "line", "total", "handicap", "over", "under", "label", "name"}:
                    continue
                line_from_key, side_from_key = parse_line_side_from_key(str(key))
                if line_from_key is None or side_from_key is None:
                    continue
                price = parse_float(value)
                if price is None:
                    continue
                line_from_key = round(line_from_key, 2)
                entries[(side_from_key, line_from_key)] = price

        for (side, line_value), price in entries.items():
            sel = side if not selection_prefix else f"{selection_prefix}_{side}"
            rows.append(
                {
                    "fixture_id": fixture_id,
                    "bookmaker_id": bookmaker_id,
                    "market_key": market_key,
                    "selection_key": sel,
                    "participant_type": participant_type,
                    "participant_id": participant_id,
                    "line": line_value,
                    "price_decimal": price,
                    "price_american": decimal_to_american(price),
                    "last_updated_at": updated_at,
                }
            )
    return rows


def market_yes_no_rows(
    fixture_id: int,
    bookmaker_id: int,
    market_key: str,
    odds_list: List[Dict[str, object]],
    updated_at: Optional[datetime],
) -> List[Dict[str, object]]:
    rows: List[Dict[str, object]] = []
    for odd in odds_list or []:
        yes_price = parse_float(odd.get("yes"))
        no_price = parse_float(odd.get("no"))
        if yes_price is not None:
            rows.append(
                {
                    "fixture_id": fixture_id,
                    "bookmaker_id": bookmaker_id,
                    "market_key": market_key,
                    "selection_key": "yes",
                    "participant_type": None,
                    "participant_id": None,
                    "line": None,
                    "price_decimal": yes_price,
                    "price_american": decimal_to_american(yes_price),
                    "last_updated_at": updated_at,
                }
            )
        if no_price is not None:
            rows.append(
                {
                    "fixture_id": fixture_id,
                    "bookmaker_id": bookmaker_id,
                    "market_key": market_key,
                    "selection_key": "no",
                    "participant_type": None,
                    "participant_id": None,
                    "line": None,
                    "price_decimal": no_price,
                    "price_american": decimal_to_american(no_price),
                    "last_updated_at": updated_at,
                }
            )
    return rows


def market_moneyline_rows(
    fixture_id: int,
    bookmaker_id: int,
    odds_list: List[Dict[str, object]],
    updated_at: Optional[datetime],
    home_team_id: Optional[int],
    away_team_id: Optional[int],
) -> List[Dict[str, object]]:
    rows: List[Dict[str, object]] = []
    for odd in odds_list or []:
        home_price = parse_float(odd.get("home"))
        draw_price = parse_float(odd.get("draw"))
        away_price = parse_float(odd.get("away"))
        if home_price is not None and home_team_id:
            rows.append(
                {
                    "fixture_id": fixture_id,
                    "bookmaker_id": bookmaker_id,
                    "market_key": "moneyline",
                    "selection_key": "home",
                    "participant_type": "team",
                    "participant_id": home_team_id,
                    "line": None,
                    "price_decimal": home_price,
                    "price_american": decimal_to_american(home_price),
                    "last_updated_at": updated_at,
                }
            )
        if away_price is not None and away_team_id:
            rows.append(
                {
                    "fixture_id": fixture_id,
                    "bookmaker_id": bookmaker_id,
                    "market_key": "moneyline",
                    "selection_key": "away",
                    "participant_type": "team",
                    "participant_id": away_team_id,
                    "line": None,
                    "price_decimal": away_price,
                    "price_american": decimal_to_american(away_price),
                    "last_updated_at": updated_at,
                }
            )
        if draw_price is not None:
            rows.append(
                {
                    "fixture_id": fixture_id,
                    "bookmaker_id": bookmaker_id,
                    "market_key": "moneyline",
                    "selection_key": "draw",
                    "participant_type": None,
                    "participant_id": None,
                    "line": None,
                    "price_decimal": draw_price,
                    "price_american": decimal_to_american(draw_price),
                    "last_updated_at": updated_at,
                }
            )
    return rows


def parse_markets_for_fixture(
    fixture: Dict[str, object],
    markets: List[Dict[str, object]],
    bookmaker_name: str,
    market_allowlist: Optional[set],
    session,
    unmatched_details: List[Dict[str, object]],
) -> List[Dict[str, object]]:
    rows: List[Dict[str, object]] = []
    bookmaker_id = BOOKMAKER_NAME_TO_ID.get(normalize_bookmaker_key(bookmaker_name))
    if not bookmaker_id:
        return rows

    fixture_id = int(fixture["fixture_id"])
    home_team_id = fixture.get("home_team_id")
    away_team_id = fixture.get("away_team_id")

    player_map = load_fixture_player_map(session, fixture_id)
    team_player_map = load_team_player_map(session, [home_team_id, away_team_id])
    fuzzy_candidates = build_fuzzy_candidates(session, [home_team_id, away_team_id])

    for market in markets or []:
        market_name = str(market.get("name") or "")
        market_key = resolve_market_key(market_name)
        if not market_key:
            continue
        normalized_key = market_key
        side = None
        if market_key.endswith("_home"):
            normalized_key = market_key.replace("_home", "")
            side = "home"
        elif market_key.endswith("_away"):
            normalized_key = market_key.replace("_away", "")
            side = "away"

        if market_allowlist is not None and normalized_key not in market_allowlist:
            continue

        updated_at = parse_timestamp(market.get("updatedAt"))
        odds_list = market.get("odds") or []

        if normalized_key == "moneyline":
            rows.extend(
                market_moneyline_rows(
                    fixture_id,
                    bookmaker_id,
                    odds_list,
                    updated_at,
                    home_team_id,
                    away_team_id,
                )
            )
            continue

        if normalized_key == "btts":
            rows.extend(market_yes_no_rows(fixture_id, bookmaker_id, normalized_key, odds_list, updated_at))
            continue

        if normalized_key in {
            "goals_over_under",
            "goals_over_under_first_half",
            "match_shots",
            "match_shots_on_target",
        }:
            rows.extend(
                market_over_under_rows(
                    fixture_id,
                    bookmaker_id,
                    normalized_key,
                    odds_list,
                    None,
                    None,
                    updated_at,
                )
            )
            continue

        if normalized_key in TEAM_MARKETS:
            team_id = None
            if side == "home":
                team_id = home_team_id
            elif side == "away":
                team_id = away_team_id
            if not team_id:
                continue
            rows.extend(
                market_over_under_rows(
                    fixture_id,
                    bookmaker_id,
                    normalized_key,
                    odds_list,
                    "team",
                    int(team_id),
                    updated_at,
                    selection_prefix=side,
                )
            )
            continue

        if normalized_key.startswith("player_"):
            for odd in odds_list or []:
                label = odd.get("label") or odd.get("name") or ""
                player_name = extract_player_name(str(label))
                if not player_name:
                    continue
                line = parse_float(odd.get("hdp"))
                price, side_key = extract_player_market_price(normalized_key, bookmaker_id, odd)
                if price is None:
                    continue
                player_id = resolve_player_id(
                    player_name,
                    player_map,
                    team_player_map,
                    team_ids=[home_team_id, away_team_id],
                    fuzzy_candidates=fuzzy_candidates,
                )
                selection_slug = normalize_slug(player_name)
                selection_key = selection_slug if side_key in {"yes", "home", None} else f"{selection_slug}_{side_key}"
                if player_id is None:
                    unmatched_details.append(
                        {
                            "fixture_id": fixture_id,
                            "market_key": normalized_key,
                            "selection_key": selection_key,
                            "raw_name": player_name,
                        }
                    )
                rows.append(
                    {
                        "fixture_id": fixture_id,
                        "bookmaker_id": bookmaker_id,
                        "market_key": normalized_key,
                        "selection_key": selection_key,
                        "participant_type": "player",
                        "participant_id": player_id,
                        "line": line,
                        "price_decimal": price,
                        "price_american": decimal_to_american(price),
                        "last_updated_at": updated_at,
                    }
                )
            continue

    return rows


def parse_double_chance_rows(
    fixture: Dict[str, object],
    bookmaker_id: int,
    odds_list: List[Dict[str, object]],
    updated_at: Optional[datetime],
) -> List[Dict[str, object]]:
    rows: List[Dict[str, object]] = []
    fixture_id = int(fixture["fixture_id"])
    home_aliases = fixture.get("home_alias") or []
    away_aliases = fixture.get("away_alias") or []
    for odd in odds_list or []:
        compact_prices: Dict[str, Optional[float]] = {
            "home_or_draw": None,
            "away_or_draw": None,
            "home_or_away": None,
        }
        for raw_key, raw_value in odd.items():
            compact_key = re.sub(r"[^a-z0-9]+", "", str(raw_key).strip().lower())
            selection = {
                "1x": "home_or_draw",
                "x1": "home_or_draw",
                "x2": "away_or_draw",
                "2x": "away_or_draw",
                "12": "home_or_away",
                "21": "home_or_away",
            }.get(compact_key)
            if selection:
                compact_prices[selection] = parse_float(raw_value)
        if any(price is not None for price in compact_prices.values()):
            for selection, price in compact_prices.items():
                if price is None:
                    continue
                rows.append(
                    {
                        "fixture_id": fixture_id,
                        "bookmaker_id": bookmaker_id,
                        "market_key": "double_chance",
                        "selection_key": selection,
                        "participant_type": None,
                        "participant_id": None,
                        "line": None,
                        "price_decimal": price,
                        "price_american": decimal_to_american(price),
                        "last_updated_at": updated_at,
                    }
                )
            continue
        label = normalize_team_name(str(odd.get("label") or ""))
        price = None
        for key in ("under", "over", "price", "odd"):
            price = parse_float(odd.get(key))
            if price is not None:
                break
        if price is None:
            continue
        has_home = any(alias and alias in label for alias in home_aliases)
        has_away = any(alias and alias in label for alias in away_aliases)
        has_draw = "draw" in label or "tie" in label
        selection = None
        if has_home and has_away:
            selection = "home_or_away"
        elif has_draw and has_home:
            selection = "home_or_draw"
        elif has_draw and has_away:
            selection = "away_or_draw"
        if not selection:
            continue
        rows.append(
            {
                "fixture_id": fixture_id,
                "bookmaker_id": bookmaker_id,
                "market_key": "double_chance",
                "selection_key": selection,
                "participant_type": None,
                "participant_id": None,
                "line": None,
                "price_decimal": price,
                "price_american": decimal_to_american(price),
                "last_updated_at": updated_at,
            }
        )
    return rows


def parse_draw_no_bet_rows(
    fixture_id: int,
    bookmaker_id: int,
    odds_list: List[Dict[str, object]],
    updated_at: Optional[datetime],
    home_team_id: Optional[int],
    away_team_id: Optional[int],
) -> List[Dict[str, object]]:
    rows: List[Dict[str, object]] = []
    for odd in odds_list or []:
        home_price = parse_float(odd.get("home"))
        away_price = parse_float(odd.get("away"))
        if home_price is not None and home_team_id:
            rows.append(
                {
                    "fixture_id": fixture_id,
                    "bookmaker_id": bookmaker_id,
                    "market_key": "draw_no_bet",
                    "selection_key": "home",
                    "participant_type": "team",
                    "participant_id": home_team_id,
                    "line": None,
                    "price_decimal": home_price,
                    "price_american": decimal_to_american(home_price),
                    "last_updated_at": updated_at,
                }
            )
        if away_price is not None and away_team_id:
            rows.append(
                {
                    "fixture_id": fixture_id,
                    "bookmaker_id": bookmaker_id,
                    "market_key": "draw_no_bet",
                    "selection_key": "away",
                    "participant_type": "team",
                    "participant_id": away_team_id,
                    "line": None,
                    "price_decimal": away_price,
                    "price_american": decimal_to_american(away_price),
                    "last_updated_at": updated_at,
                }
            )
    return rows


def team_total_duplicate_signatures(
    markets: Iterable[Dict[str, object]],
) -> Set[Tuple[str, float, float, float]]:
    """Identify team-total rows duplicated inside a generic totals snapshot.

    Some provider/bookmaker payloads concatenate Team Total Home/Away rows into
    the generic ``Totals`` array. The same rows are also present in the explicit
    team-total market with the same snapshot timestamp. Publishing both makes a
    team goal price look like a match goal price. Only exact four-field matches
    are eligible for removal so legitimate match totals fail open when there is
    no independent, same-snapshot team-total proof.
    """

    signatures: Set[Tuple[str, float, float, float]] = set()
    for market in markets or []:
        market_key = resolve_market_key(str(market.get("name") or ""))
        if market_key not in {"team_total_goals_home", "team_total_goals_away"}:
            continue
        updated_at = str(market.get("updatedAt") or "").strip()
        if not updated_at:
            continue
        for odd in market.get("odds") or []:
            line = parse_float(odd.get("hdp"))
            over = parse_float(odd.get("over"))
            under = parse_float(odd.get("under"))
            if line is None or over is None or under is None:
                continue
            signatures.add((updated_at, line, over, under))
    return signatures


def drop_non_monotonic_price_series(
    rows: Iterable[Dict[str, object]],
) -> List[Dict[str, object]]:
    """Fail closed when one bookmaker publishes an impossible price ladder.

    For an over selection, increasing the required line cannot make the price
    shorter; for an under selection, it cannot make the price longer. A fresh
    provider snapshot can still violate that invariant, so freshness alone is
    insufficient evidence. Drop the complete affected selection because the
    conflicting pair does not identify which individual quote is wrong.
    """

    materialized = list(rows)
    grouped: Dict[Tuple[object, ...], List[Tuple[float, float]]] = {}
    for row in materialized:
        line = parse_float(row.get("line"))
        price = parse_float(row.get("price_decimal"))
        selection = str(row.get("selection_key") or "")
        if line is None or price is None:
            continue
        if selection == "over" or selection.endswith("_over"):
            side = "over"
        elif selection == "under" or selection.endswith("_under"):
            side = "under"
        else:
            continue
        key = (
            row.get("fixture_id"),
            row.get("bookmaker_id"),
            row.get("market_key"),
            selection,
            row.get("participant_type"),
            row.get("participant_id"),
            side,
        )
        grouped.setdefault(key, []).append((line, price))

    invalid: Set[Tuple[object, ...]] = set()
    for key, ladder in grouped.items():
        ordered = sorted(ladder)
        side = str(key[-1])
        for (_, prior_price), (_, next_price) in zip(ordered, ordered[1:]):
            if (side == "over" and next_price < prior_price) or (
                side == "under" and next_price > prior_price
            ):
                invalid.add(key)
                break

    if not invalid:
        return materialized

    filtered: List[Dict[str, object]] = []
    for row in materialized:
        selection = str(row.get("selection_key") or "")
        side = "over" if selection == "over" or selection.endswith("_over") else (
            "under" if selection == "under" or selection.endswith("_under") else ""
        )
        key = (
            row.get("fixture_id"),
            row.get("bookmaker_id"),
            row.get("market_key"),
            selection,
            row.get("participant_type"),
            row.get("participant_id"),
            side,
        )
        if key not in invalid:
            filtered.append(row)
    return filtered


def parse_markets_for_fixture_extended(
    fixture: Dict[str, object],
    markets: List[Dict[str, object]],
    bookmaker_name: str,
    market_allowlist: Optional[set],
    session,
    unmatched_details: List[Dict[str, object]],
) -> List[Dict[str, object]]:
    row_map: Dict[Tuple[int, int, str, str, Optional[float]], Dict[str, object]] = {}
    priority_map: Dict[Tuple[int, int, str, str, Optional[float]], int] = {}
    bookmaker_id = BOOKMAKER_NAME_TO_ID.get(normalize_bookmaker_key(bookmaker_name))
    if not bookmaker_id:
        return []
    fixture_id = int(fixture["fixture_id"])
    home_team_id = fixture.get("home_team_id")
    away_team_id = fixture.get("away_team_id")
    duplicated_team_totals = team_total_duplicate_signatures(markets)

    def merge_rows(new_rows: List[Dict[str, object]], priority: int) -> None:
        for row in new_rows:
            key = (
                int(row.get("fixture_id") or 0),
                int(row.get("bookmaker_id") or 0),
                str(row.get("market_key") or ""),
                str(row.get("selection_key") or ""),
                row.get("line"),
            )
            existing_priority = priority_map.get(key)
            if existing_priority is None or priority > existing_priority:
                row_map[key] = row
                priority_map[key] = priority
                continue
            if existing_priority > priority:
                continue
            current = row_map.get(key)
            if not current:
                row_map[key] = row
                priority_map[key] = priority
                continue
            current_updated = current.get("last_updated_at")
            next_updated = row.get("last_updated_at")
            if next_updated and (not current_updated or next_updated > current_updated):
                row_map[key] = row

    for market in markets or []:
        market_name = str(market.get("name") or "")
        market_source_key = normalize_market_key(market_name)
        if "alternative_goal_line" in market_source_key or "alternate_goal_line" in market_source_key:
            # Exclude alternative goal lines; keep only main goals over/under markets.
            continue
        market_key = resolve_market_key(market_name)
        if not market_key:
            continue
        normalized_key = market_key
        side = None
        if market_key.endswith("_home"):
            normalized_key = market_key.replace("_home", "")
            side = "home"
        elif market_key.endswith("_away"):
            normalized_key = market_key.replace("_away", "")
            side = "away"

        if market_allowlist is not None and normalized_key not in market_allowlist:
            continue

        updated_at = parse_timestamp(market.get("updatedAt"))
        odds_list = market.get("odds") or []
        if normalized_key == "goals_over_under" and market_source_key in {"totals", "goals_over_under"}:
            raw_updated_at = str(market.get("updatedAt") or "").strip()
            odds_list = [
                odd
                for odd in odds_list
                if (
                    raw_updated_at,
                    parse_float(odd.get("hdp")),
                    parse_float(odd.get("over")),
                    parse_float(odd.get("under")),
                ) not in duplicated_team_totals
            ]
        priority = 0
        if normalized_key in {"goals_over_under", "goals_over_under_first_half"}:
            if "alternative_goal_line" in market_source_key or "alternate_goal_line" in market_source_key:
                priority = 1
            else:
                priority = 2

        if normalized_key == "moneyline":
            merge_rows(
                market_moneyline_rows(
                    fixture_id,
                    bookmaker_id,
                    odds_list,
                    updated_at,
                    home_team_id,
                    away_team_id,
                ),
                priority,
            )
            continue

        if normalized_key == "double_chance":
            merge_rows(
                parse_double_chance_rows(fixture, bookmaker_id, odds_list, updated_at),
                priority,
            )
            continue

        if normalized_key == "draw_no_bet":
            merge_rows(
                parse_draw_no_bet_rows(
                    fixture_id,
                    bookmaker_id,
                    odds_list,
                    updated_at,
                    home_team_id,
                    away_team_id,
                ),
                priority,
            )
            continue

        if normalized_key == "btts":
            merge_rows(
                market_yes_no_rows(
                    fixture_id,
                    bookmaker_id,
                    normalized_key,
                    odds_list,
                    updated_at,
                ),
                priority,
            )
            continue

        if normalized_key in {
            "goals_over_under",
            "goals_over_under_first_half",
            "match_shots",
            "match_shots_on_target",
        }:
            merge_rows(
                market_over_under_rows(
                    fixture_id,
                    bookmaker_id,
                    normalized_key,
                    odds_list,
                    None,
                    None,
                    updated_at,
                ),
                priority,
            )
            continue

        if normalized_key in TEAM_MARKETS:
            team_id = None
            if side == "home":
                team_id = home_team_id
            elif side == "away":
                team_id = away_team_id
            if not team_id:
                continue
            merge_rows(
                market_over_under_rows(
                    fixture_id,
                    bookmaker_id,
                    normalized_key,
                    odds_list,
                    "team",
                    int(team_id),
                    updated_at,
                    selection_prefix=side,
                ),
                priority,
            )
            continue

        if normalized_key.startswith("player_"):
            merge_rows(
                parse_player_market_rows(
                    fixture,
                    normalized_key,
                    odds_list,
                    bookmaker_id,
                    updated_at,
                    session,
                    unmatched_details,
                ),
                priority,
            )
            continue

    return drop_non_monotonic_price_series(row_map.values())


def parse_player_market_rows(
    fixture: Dict[str, object],
    market_key: str,
    odds_list: List[Dict[str, object]],
    bookmaker_id: int,
    updated_at: Optional[datetime],
    session,
    unmatched_details: List[Dict[str, object]],
) -> List[Dict[str, object]]:
    fixture_id = int(fixture["fixture_id"])
    home_team_id = fixture.get("home_team_id")
    away_team_id = fixture.get("away_team_id")

    player_map = load_fixture_player_map(session, fixture_id)
    team_player_map = load_team_player_map(session, [home_team_id, away_team_id])
    fuzzy_candidates = build_fuzzy_candidates(session, [home_team_id, away_team_id])
    ambiguous_short_names = ambiguous_shortened_player_names(odds_list)
    ambiguous_numbered_names = ambiguous_numbered_player_names(odds_list)
    display_name_map: Optional[Dict[str, Set[int]]] = None

    rows: List[Dict[str, object]] = []
    for odd in odds_list or []:
        label = odd.get("label") or odd.get("name") or ""
        label_name_tokens = tuple(
            normalize_name_tokens(extract_player_name(str(label)))
        )
        if (
            is_ambiguous_provider_player_label(str(label))
            and label_name_tokens in ambiguous_numbered_names
        ):
            unmatched_details.append(
                {
                    "fixture_id": fixture_id,
                    "market_key": market_key,
                    "selection_key": normalize_slug(extract_player_name(str(label))),
                    "raw_name": str(label),
                    "reason": "ambiguous_provider_player_label",
                }
            )
            continue
        player_name = extract_player_name(str(label))
        if not player_name:
            continue
        if tuple(normalize_name_tokens(player_name)) in ambiguous_short_names:
            unmatched_details.append(
                {
                    "fixture_id": fixture_id,
                    "market_key": market_key,
                    "selection_key": normalize_slug(player_name),
                    "raw_name": str(label),
                    "reason": "ambiguous_shortened_player_label",
                }
            )
            continue
        line = parse_float(odd.get("hdp"))
        price, side_key = extract_player_market_price(market_key, bookmaker_id, odd)
        if price is None:
            continue
        player_id = resolve_player_id(
            player_name,
            player_map,
            team_player_map,
            team_ids=[home_team_id, away_team_id],
            fuzzy_candidates=fuzzy_candidates,
        )
        if player_id is None:
            if display_name_map is None:
                display_name_map = load_fixture_display_name_map(
                    session, [home_team_id, away_team_id]
                )
            display_matches = display_name_map.get(normalize_name(player_name), set())
            if len(display_matches) == 1:
                player_id = next(iter(display_matches))
        selection_slug = normalize_slug(player_name)
        if market_key == "player_to_score_or_assist":
            label_lower = str(label).lower()
            if "score or assist" in label_lower or "goal or assist" in label_lower:
                goa_tag = "score_or_assist"
            elif "assist" in label_lower:
                goa_tag = "assist"
            elif "score" in label_lower or "goal" in label_lower:
                goa_tag = "score"
            else:
                goa_tag = "score_or_assist"
            selection_slug = f"{selection_slug}_{goa_tag}"
        selection_key = selection_slug if side_key in {"yes", "home", None} else f"{selection_slug}_{side_key}"
        if player_id is None:
            unmatched_details.append(
                {
                    "fixture_id": fixture_id,
                    "market_key": market_key,
                    "selection_key": selection_key,
                    "raw_name": player_name,
                }
            )
        rows.append(
            {
                "fixture_id": fixture_id,
                "bookmaker_id": bookmaker_id,
                "market_key": market_key,
                "selection_key": selection_key,
                "participant_type": "player",
                "participant_id": player_id,
                "line": line,
                "price_decimal": price,
                "price_american": decimal_to_american(price),
                "last_updated_at": updated_at,
            }
        )
    return rows


def refresh_settled_history_fixtures(
    session,
    league_ids: List[int],
    window_start: datetime,
    window_end: datetime,
) -> int:
    """Hydrate the exact UTC calendar-history fixture scope before odds fetch."""
    client = SportMonksClient()
    service = SyncService(client, session)
    service.ensure_schema()
    history_end_date = (window_end - timedelta(microseconds=1)).date()
    return service.sync_fixtures_between(
        window_start.date(),
        history_end_date,
        league_ids=league_ids,
        includes=["participants", "scores", "state"],
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--stage-out",
        default="",
        help="Write a complete odds mutation bundle without changing SQLite.",
    )
    parser.add_argument(
        "--apply-stage",
        default="",
        help="Apply a previously completed odds mutation bundle and exit.",
    )
    parser.add_argument(
        "--stage-max-age-minutes",
        type=int,
        default=480,
        help="Reject an apply-stage bundle older than this many minutes.",
    )
    parser.add_argument("--leagues", default="8,384", help="Comma-separated league IDs")
    parser.add_argument(
        "--include-excluded",
        action="store_true",
        help="Explicitly allow leagues listed in odds_api_sync_excluded_leagues.json.",
    )
    # Keep a short settled window so callers that omit --days-back still
    # retrieve historical pre-kickoff odds for fixtures that finished earlier
    # on the same day.
    parser.add_argument("--days-back", type=int, default=int(os.environ.get("ODDS_SYNC_DAYS_BACK", "1")))
    parser.add_argument("--days-forward", type=int, default=14)
    parser.add_argument(
        "--bookmakers",
        default=",".join(DEFAULT_BOOKMAKERS),
        help="Comma-separated bookmaker names",
    )
    parser.add_argument("--limit", type=int, default=0, help="Limit events processed")
    parser.add_argument("--sport", default="football")
    parser.add_argument(
        "--priority",
        choices=["p1", "p2", "p3", "settled-history"],
        default=None,
        help="Optional scope: p1<=2h, p2=2-24h, p3=24h-14d, or settled-history for the previous calendar days.",
    )
    parser.add_argument("--p3-source-scope-report", type=Path,
                        help="Fresh canonical P3 scope report for event identity matching")
    parser.add_argument(
        "--refresh-upcoming",
        action="store_true",
        help="Refresh upcoming fixtures from SportMonks before fetching odds.",
    )
    parser.add_argument(
        "--refresh-history",
        action="store_true",
        help="Refresh the exact settled-history calendar window from SportMonks before fetching historical odds.",
    )
    parser.add_argument(
        "--refresh-squads",
        action="store_true",
        help="Refresh squads for all teams in the odds window.",
    )
    parser.add_argument(
        "--refresh-squads-missing",
        dest="refresh_squads_missing",
        action="store_true",
        help="Refresh squads for teams missing players (default).",
    )
    parser.add_argument(
        "--no-refresh-squads-missing",
        dest="refresh_squads_missing",
        action="store_false",
        help="Disable auto refresh of squads for missing teams.",
    )
    parser.add_argument(
        "--refresh-sidelined-window",
        dest="refresh_sidelined_window",
        action="store_true",
        help="Refresh sidelined status for all teams in the odds window (default).",
    )
    parser.add_argument(
        "--no-refresh-sidelined-window",
        dest="refresh_sidelined_window",
        action="store_false",
        help="Disable auto refresh of sidelined status for teams in the odds window.",
    )
    parser.add_argument(
        "--unmatched-out",
        default="",
        help="Write unmatched player odds to JSON (fixture_id, market_key, selection_key, raw_name)",
    )
    parser.add_argument(
        "--report-out",
        default="",
        help="Write sync report JSON",
    )
    parser.add_argument(
        "--verification-out",
        default="",
        help="Atomically write exact normalized quote observations from successful provider responses",
    )
    parser.add_argument(
        "--debug-events-out",
        default="",
        help="Write raw events JSON",
    )
    parser.add_argument(
        "--debug-odds-out",
        default="",
        help="Write raw odds JSON",
    )
    parser.add_argument(
        "--refresh-only",
        action="store_true",
        help="Run SportMonks refresh steps only and skip odds fetch/write.",
    )
    parser.add_argument("--require-complete-fixture-source", action="store_true",
                        help="Require complete provider pagination and emit a bounded fixture ID manifest")
    parser.set_defaults(refresh_squads_missing=True, refresh_sidelined_window=True)
    args = parser.parse_args()
    if args.require_complete_fixture_source and (
        not args.refresh_only or not args.refresh_upcoming or args.priority
        or not args.report_out or not os.environ.get("SPORTMONKS_API_TOKEN")
    ):
        raise SystemExit("Complete fixture source requires source-only upcoming refresh, report output and provider credentials")
    if args.stage_out and args.apply_stage:
        raise SystemExit("--stage-out and --apply-stage are mutually exclusive")
    if args.p3_source_scope_report and args.priority != "p3":
        raise SystemExit("--p3-source-scope-report requires --priority p3")
    if args.apply_stage:
        if args.stage_max_age_minutes <= 0:
            raise SystemExit("--stage-max-age-minutes must be positive")
        result = apply_odds_stage(Path(args.apply_stage), args.stage_max_age_minutes)
        print(json.dumps(result, sort_keys=True))
        return
    calendar_history = args.priority == "settled-history"
    window_start, window_end = fixture_window_bounds(
        args.days_back,
        args.days_forward,
        calendar_history,
    )
    window_kind = "settled_history_calendar" if calendar_history else "rolling"
    window_start_iso = window_start.replace(tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")
    window_end_iso = window_end.replace(tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")

    raw_leagues = args.leagues.replace('"', "").replace("'", "")
    league_ids = [int(x) for x in raw_leagues.split(",") if x.strip()]
    if not league_ids:
        raise SystemExit("No league IDs provided")
    excluded_ids = load_excluded_league_ids()
    blocked_ids = sorted(set(league_ids).intersection(excluded_ids))
    if blocked_ids and not args.include_excluded:
        raise SystemExit(
            "Refusing paid Odds-API sync for excluded cup league IDs "
            f"{blocked_ids}; pass --include-excluded only for an intentional override."
        )

    market_allowlist = load_market_allowlist()
    raw_bookmakers = [b.strip() for b in str(args.bookmakers).split(",") if b.strip()]
    if not raw_bookmakers:
        raw_bookmakers = list(DEFAULT_BOOKMAKERS)
    bookmakers, unknown_bookmakers_requested = canonicalize_bookmakers(raw_bookmakers)
    if not bookmakers:
        raise SystemExit("No valid bookmakers provided")
    requested_bookmaker_keys = {normalize_bookmaker_key(b) for b in bookmakers}

    refresh_upcoming = bool(args.refresh_upcoming)
    refresh_history = bool(args.refresh_history)
    refresh_squads = bool(args.refresh_squads)
    refresh_squads_missing = bool(args.refresh_squads_missing)
    refresh_sidelined_window = bool(args.refresh_sidelined_window)
    if refresh_history and not calendar_history:
        raise SystemExit("--refresh-history requires --priority settled-history")
    if args.priority:
        if refresh_upcoming or refresh_squads or refresh_squads_missing or refresh_sidelined_window:
            log.info("Priority mode %s active: skipping SportMonks refresh steps.", args.priority)
        refresh_upcoming = False
        refresh_squads = False
        refresh_squads_missing = False
        refresh_sidelined_window = False
    if args.stage_out and (
        refresh_history
        or refresh_upcoming
        or refresh_squads
        or refresh_squads_missing
        or refresh_sidelined_window
    ):
        raise SystemExit("--stage-out cannot run fixture, squad, or sidelined refresh writes")

    engine = get_engine()
    session = get_session(engine)
    if not args.stage_out:
        Base.metadata.create_all(engine)

    svc: Optional[SyncService] = None
    fixture_source_retrieval = {} if args.require_complete_fixture_source else None
    if refresh_history or refresh_upcoming or refresh_squads or refresh_squads_missing or refresh_sidelined_window:
        if not os.environ.get("SPORTMONKS_API_TOKEN"):
            if refresh_history:
                raise SystemExit(
                    "--refresh-history requires SPORTMONKS_API_TOKEN so the settled-history fixture scope cannot be stale"
                )
            log.warning("SPORTMONKS_API_TOKEN missing; skipping SportMonks refresh steps.")
        else:
            client_sm = SportMonksClient()
            svc = SyncService(client_sm, session)
            svc.ensure_schema()
            if refresh_history:
                history_end_date = (window_end - timedelta(microseconds=1)).date()
                log.info(
                    "Refreshing settled-history fixtures from SportMonks: %s through %s",
                    window_start.date(),
                    history_end_date,
                )
                refresh_settled_history_fixtures(session, league_ids, window_start, window_end)
            if refresh_upcoming:
                log.info("Refreshing upcoming fixtures for odds window (%s days)", args.days_forward)
                # The fixture-core refresh job owns a bounded history window;
                # matches finishing after midnight must also be rediscovered.
                kwargs = {"completion": fixture_source_retrieval} if fixture_source_retrieval is not None else {}
                svc.sync_upcoming_window(league_ids, days_forward=args.days_forward,
                                         days_back=args.days_back if args.refresh_only else 0, **kwargs)

    source_scope = (json.loads(args.p3_source_scope_report.read_text(encoding="utf-8"))
                    if args.priority == "p3" and args.p3_source_scope_report else None)
    forced_p3_ids = ([int(fixture_id) for fixture_id in p3_scope_starts(source_scope, datetime.now(timezone.utc))]
                     if isinstance(source_scope, dict) else [])
    fixtures = load_fixtures(
        session,
        league_ids,
        args.days_back,
        args.days_forward,
        calendar_history,
        force_fixture_ids=forced_p3_ids,
    )
    if args.priority:
        before = len(fixtures)
        if args.priority == "p3" and source_scope is not None:
            fixtures = select_p3_source_fixtures(fixtures, source_scope, datetime.now(timezone.utc))
        else:
            fixtures = filter_fixtures_by_priority(fixtures, args.priority, forced_p3_ids)
        log.info("Priority filter=%s fixtures_in_scope=%s/%s", args.priority, len(fixtures), before)
    p3_eligibility = None
    if args.priority == "p3":
        if args.stage_out and not args.p3_source_scope_report:
            raise SystemExit("P3 staging requires --p3-source-scope-report")
        fixtures, p3_eligibility = p3_eligibility_snapshot(fixtures, datetime.now(timezone.utc), source_scope)
        if args.p3_source_scope_report:
            attach_p3_source_kickoffs(fixtures, args.p3_source_scope_report, datetime.now(timezone.utc))
        log.info("P3 fixture eligibility: eligible=%s excluded_placeholders=%s",
                 len(fixtures), len(p3_eligibility["excluded"]))
    if fixtures and args.priority in {"p1", "p2", "p3"}:
        attach_league_team_names(session, fixtures)
        for fixture in fixtures:
            # P3 already attached its canonical kickoff. P1/P2 use their locked SQLite snapshot.
            fixture.setdefault("source_match_starting_at", fixture["starting_at"])
            fixture["_prematch_lane"] = args.priority
    if not fixtures:
        log.info("No fixtures found for odds window")
        if args.stage_out:
            writer = OddsStageWriter(
                Path(args.stage_out),
                priority=args.priority,
                calendar_history=calendar_history,
            )
            writer.complete()
        if args.verification_out and args.priority == "p3":
            write_observation_document(
                Path(args.verification_out),
                run_id=f"p3-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}-{os.getpid()}",
                lane="p3", quotes=[],
                offer_evidence=finish_offer_evidence(
                    [], [], [], book_total=0, selection_total=0,
                    fetch_failed=False, diagnostic_failed=False,
                ),
            )
        if args.report_out:
            report = {
                "generated_at": utc_now_iso(),
                "league_ids": league_ids,
                "priority": args.priority,
                "window_kind": window_kind,
                "window_start": window_start_iso,
                "window_end": window_end_iso,
                "refresh_only": args.refresh_only,
                "fixtures_in_scope": 0,
                "events_matched": 0,
                "outcomes_written": 0,
                "moneyline_coverage": [],
                **({"fixture_eligibility": p3_eligibility} if p3_eligibility is not None else {}),
                "errors": [],
            }
            if fixture_source_retrieval is not None:
                report["fixture_source_retrieval"] = fixture_source_retrieval
            write_report_atomic(Path(args.report_out), report)
        if args.priority in {"p1", "p2", "p3"} and os.getenv("ODDS_PROVIDER_METRICS_DIR") and not args.refresh_only:
            run_id = f"{args.priority}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}-{os.getpid()}"
            try:
                write_run_metric(
                    Path(os.environ["ODDS_PROVIDER_METRICS_DIR"]),
                    summarize_fetch(run_id=run_id, tier=args.priority, fixtures_in_scope=0,
                                    coverage=[], observations=[], api_calls=0, errors=[]),
                )
            except (OSError, ValueError) as exc:
                log.error("Provider run metrics unavailable: %s", exc)
        return

    teams_in_window = {
        fixture.get("home_team_id")
        for fixture in fixtures
        if fixture.get("home_team_id")
    } | {
        fixture.get("away_team_id")
        for fixture in fixtures
        if fixture.get("away_team_id")
    }
    window_team_ids = sorted(int(tid) for tid in teams_in_window if tid)
    missing_team_ids: List[int] = []
    refreshed_team_ids: List[int] = []
    if svc and (refresh_squads or refresh_squads_missing) and teams_in_window:
        if refresh_squads:
            refreshed_team_ids = window_team_ids
        else:
            counts = fetch_team_player_counts(session, teams_in_window)
            missing_team_ids = [int(tid) for tid in teams_in_window if counts.get(int(tid), 0) == 0]
            refreshed_team_ids = sorted(missing_team_ids)
        if refreshed_team_ids:
            log.info(
                "Refreshing squads for %s/%s teams",
                len(refreshed_team_ids),
                len(teams_in_window),
            )
            svc.sync_squads_for_teams(refreshed_team_ids)
    sidelined_refreshed_team_ids: List[int] = []
    if svc and refresh_sidelined_window and window_team_ids:
        sidelined_refreshed_team_ids = window_team_ids
        log.info(
            "Refreshing sidelined status for %s teams in odds window",
            len(sidelined_refreshed_team_ids),
        )
        svc.sync_sidelined_for_teams(sidelined_refreshed_team_ids)

    if args.refresh_only:
        log.info("Refresh-only mode complete; skipping odds fetch/write stage.")
        if args.report_out:
            report = {
                "generated_at": utc_now_iso(),
                "league_ids": league_ids,
                "priority": args.priority,
                "window_kind": window_kind,
                "window_start": window_start_iso,
                "window_end": window_end_iso,
                "refresh_only": True,
                "fixtures_in_scope": len(fixtures),
                "teams_in_window": len(teams_in_window),
                "teams_missing_players": len(missing_team_ids),
                "teams_squads_refreshed": len(refreshed_team_ids),
                "teams_sidelined_refreshed": len(sidelined_refreshed_team_ids),
                "events_matched": 0,
                "outcomes_written": 0,
                "moneyline_coverage": [],
                "errors": [],
            }
            if fixture_source_retrieval is not None:
                report["fixture_source_retrieval"] = fixture_source_retrieval
            write_report_atomic(Path(args.report_out), report)
        return

    league_map = load_league_map(Path(__file__).resolve().parent.parent / "config" / "odds_api_leagues.json")

    unmatched_details: List[Dict[str, object]] = []
    events_raw: Dict[int, object] = {}
    odds_raw: Dict[int, object] = {}
    events_unmatched_samples: List[Dict[str, object]] = []
    bookmaker_names_seen: set[str] = set()
    bookmaker_names_saved: set[str] = set()
    bookmaker_names_unknown: set[str] = set()
    league_stats: Dict[int, Dict[str, object]] = {}
    moneyline_coverage: List[Dict[str, object]] = []
    fetch_errors: List[str] = []
    fetch_warnings: List[str] = []
    coverage_gaps: List[Dict[str, object]] = []
    market_parse_gap_by_book: Dict[Tuple[str, str], Dict[str, object]] = {}
    verified_quotes: List[Dict[str, object]] = []
    offer_books: List[Dict[str, object]] = []
    offer_samples: List[Dict[str, object]] = []
    offer_evidence_failed = False
    offer_book_count = 0
    offer_selection_count = 0
    stage_writer = (
        OddsStageWriter(
            Path(args.stage_out),
            priority=args.priority,
            calendar_history=calendar_history,
        )
        if args.stage_out
        else None
    )

    fixtures_by_id: Dict[int, Dict[str, object]] = {int(fixture["fixture_id"]): fixture for fixture in fixtures}
    leagues_with_fixtures: List[Tuple[int, List[str], List[Dict[str, object]]]] = []
    for league_id in league_ids:
        odds_leagues = league_map.get(league_id)
        if not odds_leagues:
            log.warning("No Odds-API league mapping for league_id=%s (skipping)", league_id)
            continue
        league_fixtures = [fixture for fixture in fixtures if fixture["league_id"] == league_id]
        if not league_fixtures:
            continue
        leagues_with_fixtures.append((league_id, odds_leagues, league_fixtures))

    scoped_league_ids = [league_id for league_id, _, _ in leagues_with_fixtures]
    predicted_calls = estimate_api_calls_for_scope(
        fixtures,
        [aliases for _, aliases, _ in leagues_with_fixtures],
    )
    configured_rate_limit = 0
    configured_raw = (os.environ.get("ODDS_API_RATE_LIMIT_PER_HOUR") or "").strip()
    if configured_raw:
        try:
            configured_rate_limit = int(configured_raw)
        except ValueError:
            configured_rate_limit = 0
            log.warning("Invalid ODDS_API_RATE_LIMIT_PER_HOUR=%s (ignored)", configured_raw)
    log.info(
        "Sync scope priority=%s fixtures=%s leagues=%s predicted_api_calls=%s configured_rate_limit=%s",
        args.priority or "all",
        len(fixtures),
        len(scoped_league_ids),
        predicted_calls,
        configured_rate_limit or "unset",
    )
    if configured_rate_limit and predicted_calls > int(configured_rate_limit * 0.8):
        log.warning(
            "Predicted API calls (%s) exceed 80%% of configured hourly limit (%s).",
            predicted_calls,
            configured_rate_limit,
        )

    max_concurrent = max(1, int(os.environ.get("ODDS_SYNC_MAX_CONCURRENT", "3")))
    results_by_league: Dict[int, LeagueResult] = {}
    if leagues_with_fixtures:
        workers = min(max_concurrent, len(leagues_with_fixtures))
        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures = {
                executor.submit(
                    fetch_league_odds_payload,
                    league_id,
                    odds_leagues,
                    league_fixtures,
                    args.sport,
                    args.days_back,
                    args.days_forward,
                    bookmakers,
                    args.limit,
                    calendar_history,
                ): league_id
                for league_id, odds_leagues, league_fixtures in leagues_with_fixtures
            }
            for future in as_completed(futures):
                league_id = futures[future]
                try:
                    result = future.result()
                except Exception as exc:
                    result = LeagueResult(
                        league_id=league_id,
                        league_name=",".join(league_map.get(league_id, [])),
                        fixtures_fetched=0,
                        odds_records=[],
                        api_calls_made=0,
                        fetch_duration_seconds=0.0,
                        error=exc,
                    )
                results_by_league[league_id] = result

    outcomes_total = 0
    api_calls_total = 0
    api_calls_by_endpoint: Dict[str, int] = {}
    api_time_seconds = 0.0
    rate_limit_hits = 0
    rate_limit_sleeps = 0
    last_rate_limit: Optional[Dict[str, object]] = None
    events_matched_total = 0

    for league_id in league_ids:
        result = results_by_league.get(league_id)
        if result is None:
            continue
        league_stats[league_id] = {
            "fixtures_in_window": result.fixtures_fetched,
            "events_returned": result.events_returned,
            "events_matched": result.events_matched,
            "moneyline_evidence": len(result.moneyline_coverage),
            "settled_prequoted_fixtures": len(result.settled_prequoted_fixture_ids),
            "fixtures_with_odds_payload": result.fixtures_with_odds_payload,
            "aliases": result.alias_stats,
            "alias_errors": result.alias_errors,
        }
        events_matched_total += result.events_matched
        moneyline_coverage.extend(result.moneyline_coverage)
        api_calls_total += result.api_calls_made
        api_time_seconds += result.api_time_seconds
        rate_limit_hits += result.rate_limit_hits
        rate_limit_sleeps += result.rate_limit_sleeps
        if result.last_rate_limit:
            last_rate_limit = result.last_rate_limit
        for endpoint, count in result.api_calls_by_endpoint.items():
            api_calls_by_endpoint[endpoint] = api_calls_by_endpoint.get(endpoint, 0) + int(count)

        if args.debug_events_out:
            events_raw[league_id] = result.raw_events
        for sample in result.unmatched_samples:
            if len(events_unmatched_samples) >= 20:
                break
            events_unmatched_samples.append(sample)

        if result.error is not None:
            message = f"league {league_id} fetch failed: {result.error}"
            log.error(message)
            fetch_errors.append(message)
            continue
        if result.alias_errors:
            message = (
                f"league {league_id} partial alias failures: "
                + "; ".join(f"{alias}: {error}" for alias, error in result.alias_errors.items())
            )
            log.warning(message)
            fetch_warnings.append(message)
        gap = league_coverage_gap(result, calendar_history=calendar_history, priority=args.priority)
        if gap is not None:
            coverage_gaps.append(gap)
            log.error("Odds coverage gap: %s", gap)

        if args.priority in {"p1", "p2"}:
            for coverage in result.moneyline_coverage:
                fid = coverage["fixture_id"]
                # A request can straddle kickoff. Discard that observation,
                # but preserve the final pre-match snapshot for history.
                source = fixtures_by_id[fid]
                if (source["_priority_write_owned"] and not source["is_settled"]
                        and source["starting_at"] > utc_now_naive()
                        and coverage["matching_status"] in {SCHEDULE_HOLD, "prematch_withheld", "identity_conflict"}):
                    set_prematch_hold(session, fid, True)
            session.commit()

        selected_event_by_fixture = {
            int(item["fixture_id"]): item.get("event_id")
            for item in result.moneyline_coverage
        }

        for odds_record in result.odds_records:
            fixture_id = int(odds_record["fixture_id"])
            event_id = int(odds_record["event_id"])
            fixture = fixtures_by_id.get(fixture_id)
            if fixture is None:
                continue
            # P2 deliberately fetches a small boundary overlap to emit fresh
            # provider evidence. Only the owning lane may mutate odds rows,
            # but a directly observed exact quote remains valid evidence.
            write_owned = not args.priority or fixture.get("_priority_write_owned", True)
            bookmakers_payload = odds_record.get("bookmakers_payload") or {}
            if args.debug_odds_out:
                odds_raw[event_id] = bookmakers_payload
            bookmaker_groups: Dict[str, List[List[Dict[str, object]]]] = {}
            for bookmaker_name, markets in bookmakers_payload.items():
                bookmaker_names_seen.add(bookmaker_name)
                book_key = normalize_bookmaker_key(bookmaker_name)
                if book_key not in requested_bookmaker_keys:
                    continue
                if book_key not in BOOKMAKER_NAME_TO_ID:
                    bookmaker_names_unknown.add(bookmaker_name)
                    continue
                bookmaker_groups.setdefault(book_key, []).append(list(markets or []))

            book_keys_to_process = (
                sorted(requested_bookmaker_keys)
                if write_owned and market_allowlist
                else sorted(bookmaker_groups)
            )
            for book_key in book_keys_to_process:
                offer_book_count += 1
                market_lists = bookmaker_groups.get(book_key, [])
                canonical_name = BOOKMAKER_CANONICAL.get(book_key, book_key)
                merged_markets: List[Dict[str, object]] = []
                for market_list in market_lists:
                    merged_markets.extend(market_list)
                observed_market_keys = observed_canonical_market_keys(
                    merged_markets,
                    market_allowlist,
                )
                rows = parse_markets_for_fixture_extended(
                    fixture,
                    merged_markets,
                    canonical_name,
                    market_allowlist,
                    session,
                    unmatched_details,
                )
                if args.verification_out and len(offer_books) < OFFER_EVIDENCE_MAX_BOOKS:
                    try:
                        book, selections = offer_book_evidence(
                            fixture_id=fixture_id,
                            event_id=event_id,
                            bookmaker_id=BOOKMAKER_NAME_TO_ID[book_key],
                            bookmaker_present=bool(market_lists),
                            selected_for_fixture=selected_event_by_fixture.get(fixture_id) == event_id,
                            write_owned=write_owned,
                            staged=stage_writer is not None,
                            markets=merged_markets,
                            rows=rows,
                            market_allowlist=market_allowlist,
                        )
                        offer_selection_count += len(selections)
                        offer_books.append(book)
                        for selection in selections[:max(0, OFFER_EVIDENCE_MAX_SELECTIONS - len(offer_samples))]:
                            offer_samples.append(selection)
                    except Exception:
                        # Diagnostics must never interrupt canonical odds writes.
                        offer_evidence_failed = True
                parse_gap_keys = (
                    market_parse_gap_keys(observed_market_keys, rows)
                    if should_enforce_market_parse_canary(args.priority)
                    else set()
                )
                for missing_market_key in sorted(parse_gap_keys):
                    gap_identity = (canonical_name, missing_market_key)
                    gap = market_parse_gap_by_book.get(gap_identity)
                    if gap is None:
                        gap = {
                            "kind": "market_parse_gap",
                            "bookmaker": canonical_name,
                            "market_key": missing_market_key,
                            "occurrences": 0,
                            "sample_fixture_id": fixture_id,
                            "sample_event_id": event_id,
                        }
                        market_parse_gap_by_book[gap_identity] = gap
                        coverage_gaps.append(gap)
                        log.error(
                            "Provider market parsed no rows: bookmaker=%s market=%s fixture=%s event=%s",
                            canonical_name,
                            missing_market_key,
                            fixture_id,
                            event_id,
                        )
                    gap["occurrences"] = int(gap["occurrences"]) + 1
                if rows:
                    verified_quotes.extend(
                        observation_from_row(row, str(odds_record["observed_at"]))
                        for row in rows
                        if is_verifiable_quote_row(row)
                    )
                if not write_owned:
                    continue
                market_keys = authoritative_replacement_market_keys(
                    observed_market_keys,
                    rows,
                    market_allowlist,
                    snapshot_complete=bool(write_owned and market_allowlist),
                )
                if not market_keys:
                    continue
                if stage_writer is not None:
                    stage_writer.write_operation(
                        fixture_id=fixture_id,
                        bookmaker_id=BOOKMAKER_NAME_TO_ID[book_key],
                        market_keys=market_keys,
                        rows=rows,
                    )
                else:
                    if not calendar_history:
                        delete_fixture_market_rows(
                            session,
                            fixture_id,
                            BOOKMAKER_NAME_TO_ID[book_key],
                            market_keys,
                        )
                    if rows:
                        upsert_outcomes(session, rows, preserve_existing=calendar_history)
                outcomes_total += len(rows)
                if rows:
                    bookmaker_names_saved.add(canonical_name)
            if stage_writer is None:
                if write_owned and args.priority in {"p1", "p2"}:
                    set_prematch_hold(session, fixture_id, False)
                session.commit()

    removed_invalid = 0
    if args.priority is None and stage_writer is None:
        removed_invalid = delete_invalid_goals_over_under(
            session,
            league_ids,
            args.days_back,
            args.days_forward,
            calendar_history,
        )
    if removed_invalid:
        log.warning("Removed %s invalid goals_over_under rows after sync.", removed_invalid)
        session.commit()

    log.info(
        "Odds sync complete: outcomes=%s events_matched=%s actual_api_calls=%s",
        outcomes_total,
        events_matched_total,
        api_calls_total,
    )

    if args.unmatched_out:
        try:
            with open(args.unmatched_out, "w", encoding="utf-8") as f:
                json.dump(unmatched_details, f, indent=2)
            log.info("Wrote unmatched player odds to %s (%s rows)", args.unmatched_out, len(unmatched_details))
        except OSError as exc:
            log.warning("Failed to write unmatched output %s: %s", args.unmatched_out, exc)

    if args.debug_events_out:
        try:
            with open(args.debug_events_out, "w", encoding="utf-8") as f:
                json.dump(events_raw, f, indent=2)
        except OSError as exc:
            log.warning("Failed to write debug events %s: %s", args.debug_events_out, exc)

    if args.debug_odds_out:
        try:
            with open(args.debug_odds_out, "w", encoding="utf-8") as f:
                json.dump(odds_raw, f, indent=2)
        except OSError as exc:
            log.warning("Failed to write debug odds %s: %s", args.debug_odds_out, exc)

    p3_isolation_conflicts: List[Dict[str, object]] | None = None
    p3_schedule_holds: List[Dict[str, object]] = []
    if args.report_out:
        report = {
            "generated_at": utc_now_iso(),
            "league_ids": league_ids,
            "bookmakers": bookmakers,
            "bookmakers_requested": bookmakers,
            "bookmakers_unknown_requested": unknown_bookmakers_requested,
            "bookmakers_seen": sorted(bookmaker_names_seen),
            "bookmakers_saved": sorted(bookmaker_names_saved),
            "bookmakers_unknown_seen": sorted(bookmaker_names_unknown),
            "teams_in_window": len(teams_in_window),
            "teams_missing_players": len(missing_team_ids),
            "teams_squads_refreshed": len(refreshed_team_ids),
            "teams_sidelined_refreshed": len(sidelined_refreshed_team_ids),
            "priority": args.priority,
            "window_kind": window_kind,
            "window_start": window_start_iso,
            "window_end": window_end_iso,
            "refresh_only": False,
            "days_back": args.days_back,
            "days_forward": args.days_forward,
            "fixtures_in_scope": len(fixtures),
            "leagues_in_scope": len(scoped_league_ids),
            "predicted_api_calls": predicted_calls,
            "configured_rate_limit_per_hour": configured_rate_limit or None,
            "events_matched": events_matched_total,
            "events_unmatched_samples": events_unmatched_samples,
            "moneyline_coverage": moneyline_coverage,
            **({"identity_isolation_policy_version": P3_ISOLATION_POLICY_VERSION,
                "same_day_kickoff_fixture_ids": sorted(
                    fixture_id for result in results_by_league.values()
                    for fixture_id in result.same_day_kickoff_fixture_ids)} if args.priority == "p3" else {}),
            **({"fixture_eligibility": p3_eligibility} if p3_eligibility is not None else {}),
            "league_stats": league_stats,
            "outcomes_written": outcomes_total,
            "api_calls_total": api_calls_total,
            "api_calls_by_endpoint": api_calls_by_endpoint,
            "api_time_seconds": round(api_time_seconds, 2),
            "rate_limit_hits": rate_limit_hits,
            "rate_limit_sleeps": rate_limit_sleeps,
            "last_rate_limit": last_rate_limit,
            "errors": fetch_errors,
            "warnings": fetch_warnings,
            "coverage_gaps": coverage_gaps,
            "market_parse_gaps": list(market_parse_gap_by_book.values()),
            "unmatched_players": len(unmatched_details),
        }
        if args.priority == "p3" and args.stage_out:
            try:
                source_scope = json.loads(args.p3_source_scope_report.read_text(encoding="utf-8"))
                report["canonical_scope_sha256"] = scope_sha256(source_scope)
                p3_isolation_conflicts = certify_p3_isolation(report, source_scope, datetime.now(timezone.utc))
                p3_schedule_holds = schedule_holds(report, source_scope)
            except (OSError, TypeError, ValueError) as exc:
                if stage_writer is not None:
                    stage_writer.abort()
                unresolved = [row["fixture_id"] for row in moneyline_coverage
                              if row["matching_status"] not in {"matched", SCHEDULE_HOLD}]
                log.error("P3 refused: unmatched_fixtures=%s ids=%s", len(unresolved), unresolved[:25])
                try:
                    write_rejected_report(Path(args.report_out), report, str(exc))
                except OSError as write_error:
                    log.warning("Could not keep the refused P3 report: %s", write_error)
                raise SystemExit(f"P3 identity isolation refused: {exc}") from exc
            report["identity_isolation_conflicts"] = p3_isolation_conflicts
            report["schedule_holds"] = p3_schedule_holds
            if p3_schedule_holds:
                log.warning("P3 withholding odds for %s fixtures: ids=%s",
                            len(p3_schedule_holds), [row["fixture_id"] for row in p3_schedule_holds])
        write_report_atomic(Path(args.report_out), report)

    observation_run_id = None
    if args.verification_out:
        lane = args.priority or "all"
        observation_run_id = f"{lane}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}-{os.getpid()}"
        offer_evidence = finish_offer_evidence(
            moneyline_coverage, offer_books, offer_samples,
            book_total=offer_book_count, selection_total=offer_selection_count,
            fetch_failed=bool(fetch_errors or fetch_warnings),
            diagnostic_failed=offer_evidence_failed,
        )
        try:
            write_observation_document(
                Path(args.verification_out),
                run_id=observation_run_id,
                lane=lane,
                quotes=verified_quotes,
                errors=fetch_errors,
                offer_evidence=offer_evidence,
            )
        except OSError:
            if args.priority not in {"p1", "p2"}:
                raise
            log.warning("Could not retain P1/P2 quote evidence; odds writes remain unchanged")

    # Existing provider observations and publication are unchanged. This is an
    # independent aggregate-only record, explicitly including partial errors.
    metrics_directory = os.getenv("ODDS_PROVIDER_METRICS_DIR")
    if args.priority in {"p1", "p2", "p3"} and metrics_directory:
        metrics_run_id = observation_run_id or (
            f"{args.priority}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}-{os.getpid()}"
        )
        try:
            write_run_metric(
                Path(metrics_directory),
                summarize_fetch(
                    run_id=metrics_run_id, tier=args.priority,
                    fixtures_in_scope=len(fixtures), coverage=moneyline_coverage,
                    observations=verified_quotes, api_calls=api_calls_total,
                    errors=fetch_errors,
                ),
            )
        except (OSError, ValueError) as exc:
            # Monitoring outage must not invalidate a committed bookmaker price.
            log.error("Provider run metrics unavailable: %s", exc)

    if fetch_errors or coverage_gaps:
        if stage_writer is not None:
            stage_writer.abort()
        raise SystemExit("One or more league fetches or coverage checks failed.")
    if stage_writer is not None:
        if args.priority == "p3":
            if p3_isolation_conflicts is None:
                stage_writer.abort()
                raise SystemExit("P3 stage requires a certified identity isolation report")
            for conflict in p3_isolation_conflicts:
                stage_writer.write_identity_exclusion(int(conflict["fixture_id"]))
            for hold in p3_schedule_holds:
                stage_writer.write_schedule_hold(int(hold["fixture_id"]))
        stage_writer.complete()
        log.info(
            "Wrote complete odds stage %s operations=%s rows=%s",
            stage_writer.path,
            stage_writer.operation_count,
            stage_writer.row_count,
        )


if __name__ == "__main__":
    main()
