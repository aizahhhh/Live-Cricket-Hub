"""Pure validation, cleaning, deduplication, and derived-field logic for Cricket Live Hub."""

from __future__ import annotations

import csv
import io
import json
import logging
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

logger = logging.getLogger("cricket_hub.transformations")

TEAM_ALIASES: dict[str, str] = {
    "pak": "Pakistan",
    "pakistan": "Pakistan",
    "pakistan cricket team": "Pakistan",
    "eng": "England",
    "england": "England",
    "england cricket team": "England",
    "ind": "India",
    "india": "India",
    "aus": "Australia",
    "australia": "Australia",
    "sa": "South Africa",
    "rsa": "South Africa",
    "south africa": "South Africa",
    "nz": "New Zealand",
    "new zealand": "New Zealand",
    "sl": "Sri Lanka",
    "sri lanka": "Sri Lanka",
    "ban": "Bangladesh",
    "bangladesh": "Bangladesh",
    "wi": "West Indies",
    "west indies": "West Indies",
    "afg": "Afghanistan",
    "afghanistan": "Afghanistan",
    "ire": "Ireland",
    "ireland": "Ireland",
    "zim": "Zimbabwe",
    "zimbabwe": "Zimbabwe",
    "ned": "Netherlands",
    "netherlands": "Netherlands",
    "sco": "Scotland",
    "scotland": "Scotland",
    "usa": "United States",
    "uae": "United Arab Emirates",
    "lq": "Lahore Qalandars",
    "kk": "Karachi Kings",
    "iu": "Islamabad United",
    "pz": "Peshawar Zalmi",
    "ms": "Multan Sultans",
    "qg": "Quetta Gladiators",
    "team a": "Team A",
    "team b": "Team B",
}

FORMAT_MAX_OVERS: dict[str, int] = {
    "T10": 10,
    "T20": 20,
    "T20I": 20,
    "HUNDRED": 16,
    "ODI": 50,
    "LIST_A": 50,
    "TEST": 90,
}


@dataclass(frozen=True)
class CleanMatchRecord:
    """Normalized match metadata ready for upsert into `matches`."""

    match_id: str
    name: str
    team_a: str
    team_b: str
    venue: str
    status: str
    match_format: str
    target_runs: int | None
    winner: str | None
    source_attribution: str | None
    last_updated: datetime


@dataclass(frozen=True)
class CleanScoreRecord:
    """Normalized score update ready for idempotent insert into `score_updates`."""

    match_id: str
    innings: int
    legal_balls: int
    runs: int
    wickets: int
    run_rate: float
    required_run_rate: float | None
    wicket_flag: bool
    observed_at: datetime
    batting: str | None = None


@dataclass
class TransformationResult:
    """Output of transforming one raw batch file."""

    matches: list[CleanMatchRecord] = field(default_factory=list)
    score_updates: list[CleanScoreRecord] = field(default_factory=list)
    rejected_rows: list[dict[str, Any]] = field(default_factory=list)
    deduplicated_in_batch: int = 0


def normalize_team_name(raw_name: str | None) -> str:
    """Trim and map team aliases to one canonical display name."""
    if raw_name is None:
        return ""
    cleaned = re.sub(r"\s+", " ", str(raw_name).strip())
    if not cleaned:
        return ""
    key = cleaned.lower()
    if key in TEAM_ALIASES:
        return TEAM_ALIASES[key]
    return " ".join(word.capitalize() if word.islower() else word for word in cleaned.split(" "))


def parse_utc_timestamp(value: Any) -> datetime:
    """Parse timestamps into timezone-aware UTC datetimes."""
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, str) and value.strip():
        raw = value.strip()
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        for fmt in (None, "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
            try:
                dt = datetime.fromisoformat(raw) if fmt is None else datetime.strptime(raw, fmt)
                return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
            except ValueError:
                continue
    return datetime.now(timezone.utc)


def overs_to_legal_balls(overs: float | int | str) -> int:
    """Convert cricket overs notation (e.g. 16.2 -> 98) to legal balls.

    Validates that balls within an over are in 0..6 (0 for completed overs like 20.0,
    and 1..6 for in-progress overs like 16.2 or 16.6) with a single decimal digit.
    Raises ValueError on invalid overs such as 16.7, negative numbers, or 16.25.
    """
    if overs is None or isinstance(overs, bool):
        raise ValueError("Missing overs value")
    try:
        dec = Decimal(str(overs).strip())
    except InvalidOperation as exc:
        raise ValueError(f"Invalid overs format: {overs!r}") from exc

    if dec < 0:
        raise ValueError(f"Overs cannot be negative: {overs!r}")

    text = format(dec, "f")
    if "." in text:
        whole_str, frac_str = text.split(".", 1)
        frac_trimmed = frac_str.rstrip("0")
        if len(frac_trimmed) > 1:
            raise ValueError(f"Overs decimal must have at most one digit (balls 1..6): {overs!r}")
        balls_in_over = int(frac_trimmed) if frac_trimmed else 0
    else:
        whole_str = text
        balls_in_over = 0

    if balls_in_over < 0 or balls_in_over > 6:
        raise ValueError(f"Balls per over must be between 1 and 6 (got .{balls_in_over} in {overs!r})")

    completed_overs = int(whole_str)
    return completed_overs * 6 + balls_in_over


def legal_balls_to_overs(legal_balls: int) -> str:
    """Format total legal balls back to cricket overs notation (98 -> '16.2')."""
    if legal_balls < 0:
        return "0.0"
    overs, balls = divmod(legal_balls, 6)
    return f"{overs}.{balls}"


def compute_run_rate(runs: int, legal_balls: int) -> float:
    """Compute current run rate (runs per 6-ball over)."""
    if legal_balls <= 0:
        return 0.0
    return round((runs / legal_balls) * 6.0, 2)


def compute_required_run_rate(
    runs: int,
    legal_balls: int,
    target_runs: int | None,
    match_format: str = "T20",
    innings: int = 2,
) -> float | None:
    """Compute required run rate during a chase (2nd innings with known target)."""
    if innings < 2 or target_runs is None or target_runs <= 0:
        return None
    if runs >= target_runs:
        return 0.0
    max_overs = FORMAT_MAX_OVERS.get(match_format.upper(), 20)
    max_balls = max_overs * 6
    remaining_balls = max_balls - legal_balls
    if remaining_balls <= 0:
        return None
    runs_needed = target_runs - runs
    return round((runs_needed / remaining_balls) * 6.0, 2)


def normalize_match_status(raw_status: str | None, winner: str | None = None) -> str:
    """Normalize diverse provider status strings into canonical states."""
    if winner:
        return "completed"
    text = (raw_status or "").strip().lower()
    if not text:
        return "live"
    if any(token in text for token in ("super over in progress", "in progress")):
        return "live"
    if any(token in text for token in ("won by", "completed", "finished", "match over", "result", "tied", "draw", "no result", "abandoned")):
        return "completed"
    if any(token in text for token in ("stalled", "halt", "delayed", "rain", "inspection", "interrupted", "suspended", "stumps")):
        return "stalled"
    if any(token in text for token in ("innings break", "break", "lunch", "tea")):
        return "innings_break"
    if any(token in text for token in ("upcoming", "scheduled", "not started", "fixture")):
        return "upcoming"
    return "live"


def _validate_score_fields(
    match_id: Any,
    runs: Any,
    wickets: Any,
    overs: Any = None,
    legal_balls: Any = None,
    balls_in_over: Any = None,
) -> tuple[int, int, int]:
    """Validate required score fields, wickets 0..10, and balls 1..6 per over."""
    if not match_id or not str(match_id).strip():
        raise ValueError("Missing required field: match_id")
    if runs is None or wickets is None:
        raise ValueError("Missing required score fields: runs and wickets")
    if isinstance(runs, bool) or isinstance(wickets, bool):
        raise ValueError("runs and wickets must be numeric")

    runs_int = int(runs)
    wickets_int = int(wickets)
    if runs_int < 0:
        raise ValueError(f"Runs cannot be negative: {runs_int}")
    if wickets_int < 0 or wickets_int > 10:
        raise ValueError(f"Wickets must be between 0 and 10 (got {wickets_int})")

    if balls_in_over is not None:
        if isinstance(balls_in_over, bool):
            raise ValueError("balls_in_over cannot be boolean")
        b_int = int(balls_in_over)
        if b_int < 1 or b_int > 6:
            raise ValueError(f"balls_in_over must be between 1 and 6 (got {b_int})")

    if overs is not None:
        balls_total = overs_to_legal_balls(overs)
    elif legal_balls is not None and not isinstance(legal_balls, bool):
        balls_total = int(legal_balls)
        if balls_total < 0:
            raise ValueError(f"legal_balls cannot be negative: {balls_total}")
    else:
        raise ValueError("Missing required field: overs or legal_balls")

    return runs_int, wickets_int, balls_total


def _infer_innings_number(
    inning_label: str | None,
    index: int,
    *,
    total_entries: int = 1,
    prev_innings: int = 0,
    prev_label: str | None = None,
) -> int:
    """Resolve sequential innings numbers even when CricAPI labels both teams 'Inning 1'.

    Only bumps the innings number when the raw label differs from the previous entry,
    so duplicate rows with the exact same label still deduplicate properly.
    """
    parsed: int | None = None
    if inning_label:
        m = re.search(r"(\d+)", inning_label)
        if m:
            parsed = int(m.group(1))
    if parsed is None:
        return max(prev_innings + 1, index + 1)
    norm_label = (inning_label or "").strip().lower()
    norm_prev = (prev_label or "").strip().lower()
    if total_entries > 1 and parsed <= prev_innings and norm_label != norm_prev:
        return prev_innings + 1
    return parsed


def _infer_batting_team(
    inning_label: str | None,
    *,
    seen_batting: set[str] | None = None,
) -> str | None:
    """Extract a single batting team, handling CricAPI comma-joined labels like 'A,B Inning 1'."""
    if not inning_label:
        return None
    cleaned = re.sub(
        r"\s*inning(?:s)?\s*\d*.*$", "", str(inning_label).strip(), flags=re.IGNORECASE
    )
    if not cleaned:
        return None
    if "," in cleaned:
        candidates = [normalize_team_name(part) for part in cleaned.split(",") if part.strip()]
        if seen_batting:
            unseen = [c for c in candidates if c and c not in seen_batting]
            if unseen:
                return unseen[0]
        for c in reversed(candidates):
            if c:
                return c
    return normalize_team_name(cleaned) or None


def _detect_format(raw_match: dict[str, Any]) -> str:
    fmt = str(raw_match.get("matchType") or raw_match.get("match_format") or "").strip().upper()
    if fmt in FORMAT_MAX_OVERS:
        return fmt
    if "ODI" in fmt:
        return "ODI"
    if "TEST" in fmt:
        return "TEST"
    if "T10" in fmt:
        return "T10"
    if "T20" in fmt:
        return "T20"
    name = str(raw_match.get("name") or "").lower()
    if re.search(r"\btest\b|four-day|4-day", name):
        return "TEST"
    if re.search(r"\bodi\b|one-day", name):
        return "ODI"
    if re.search(r"\bt10\b", name):
        return "T10"
    return "T20"


def _extract_winner_from_status(status_text: str) -> str | None:
    m = re.match(r"^(.+?)\s+won\s+by\b", status_text.strip(), flags=re.IGNORECASE)
    if m:
        return normalize_team_name(m.group(1))
    return None


def _slugify_match_id(date_str: str, team_a: str, team_b: str) -> str:
    slug = f"csv-{date_str}-{team_a}-{team_b}".lower()
    return re.sub(r"[^a-z0-9]+", "-", slug).strip("-")


def transform_raw_payload(source: str, raw_content: str | bytes) -> TransformationResult:
    """Transform a raw staged payload (CricketData JSON, SportScore JSON, or CSV inbox).

    Never mutates raw staging files. Invalid rows are rejected, logged, and collected
    into `result.rejected_rows`. Duplicate `(match_id, innings, legal_balls)` entries
    within the same batch are removed here, and cross-batch duplicates are handled by
    database `ON CONFLICT DO NOTHING`.
    """
    text = raw_content.decode("utf-8", errors="replace") if isinstance(raw_content, bytes) else raw_content
    result = TransformationResult()

    if source.startswith("csv") or text.lstrip().startswith("date,"):
        return _transform_csv_text(text, result)

    try:
        payload = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Corrupt JSON payload from source={source}: {exc}") from exc

    if isinstance(payload, dict) and payload.get("force_fail") is True:
        raise RuntimeError(payload.get("reason", "Simulated poison batch failure"))

    if source.startswith("cricketdata") or (isinstance(payload, dict) and "data" in payload and isinstance(payload["data"], list)):
        return _transform_cricketdata(payload, result, source=source)

    if source.startswith("sportscore") or (isinstance(payload, dict) and ("matches" in payload or "home" in payload)):
        return _transform_sportscore(payload, result, source=source)

    raise ValueError(f"Unsupported payload schema for source={source}")


def _transform_cricketdata(
    payload: dict[str, Any], result: TransformationResult, *, source: str = "cricketdata"
) -> TransformationResult:
    matches_raw = payload.get("data")
    if not isinstance(matches_raw, list):
        raise ValueError("CricketData payload missing 'data' list")

    if source.endswith("_demo"):
        attribution = "CricketData (recorded demo sequence)"
    elif source.endswith("_recorded"):
        attribution = "CricketData API (recorded sample)"
    else:
        attribution = "CricketData API"

    seen_scores: set[tuple[str, int, int]] = set()
    matches_by_id: dict[str, CleanMatchRecord] = {}

    for idx, item in enumerate(matches_raw):
        if not isinstance(item, dict):
            _reject(result, idx, item, "Match entry is not an object")
            continue

        match_id = str(item.get("id") or "").strip()
        if not match_id:
            _reject(result, idx, item, "Missing required field: id")
            continue

        teams = item.get("teams") or []
        raw_status = str(item.get("status") or "").strip()
        name = str(item.get("name") or "").strip()
        team_a = normalize_team_name(teams[0] if len(teams) > 0 else item.get("team_a"))
        team_b = normalize_team_name(teams[1] if len(teams) > 1 else item.get("team_b"))
        if (not team_a or not team_b) and " vs " in name.lower():
            parts = re.split(r"\s+vs\s+", name.split(",")[0], flags=re.IGNORECASE)
            if len(parts) == 2:
                team_a = team_a or normalize_team_name(parts[0])
                team_b = team_b or normalize_team_name(parts[1])
        team_a = team_a or "Team A"
        team_b = team_b or "Team B"

        if not name:
            name = f"{team_a} vs {team_b}"

        venue = str(item.get("venue") or "TBA").strip() or "TBA"
        match_format = _detect_format(item)
        winner = normalize_team_name(item.get("winner")) if item.get("winner") else _extract_winner_from_status(raw_status)
        status = normalize_match_status(raw_status, winner=winner)
        has_explicit_observed = bool(item.get("observed_at"))
        source_ts = parse_utc_timestamp(item.get("observed_at") or item.get("dateTimeGMT"))
        now_utc = datetime.now(timezone.utc)
        # CricketData's dateTimeGMT is the match start time, not when the score changed.
        # For live matches without an explicit observed_at, stamp newly arriving updates
        # with ingestion time UTC so active matches don't falsely appear stalled.
        # (Unchanged re-polls are ignored by DB ON CONFLICT, so truly idle matches still stall.)
        observed_at = source_ts if (has_explicit_observed or status != "live") else now_utc

        score_list = item.get("score") or []
        target_runs = int(item["targetRuns"]) if item.get("targetRuns") is not None else None
        if (
            target_runs is None
            and match_format != "TEST"
            and isinstance(score_list, list)
            and len(score_list) >= 2
        ):
            first_innings_runs = score_list[0].get("r")
            if first_innings_runs is not None:
                target_runs = int(first_innings_runs) + 1

        matches_by_id[match_id] = CleanMatchRecord(
            match_id=match_id,
            name=name,
            team_a=team_a,
            team_b=team_b,
            venue=venue,
            status=status,
            match_format=match_format,
            target_runs=target_runs,
            winner=winner,
            source_attribution=attribution,
            last_updated=observed_at,
        )

        if not isinstance(score_list, list):
            _reject(result, idx, item, "Invalid 'score' field (expected list)")
            continue

        prev_innings = 0
        prev_label: str | None = None
        seen_batting: set[str] = set()
        for s_idx, score_item in enumerate(score_list):
            if not isinstance(score_item, dict):
                _reject(result, f"{idx}.{s_idx}", score_item, "Score item is not an object")
                continue
            try:
                runs_int, wickets_int, legal_balls = _validate_score_fields(
                    match_id=match_id,
                    runs=score_item.get("r"),
                    wickets=score_item.get("w"),
                    overs=score_item.get("o"),
                    legal_balls=score_item.get("legal_balls"),
                    balls_in_over=score_item.get("balls_in_over"),
                )
            except (ValueError, TypeError) as exc:
                _reject(result, f"{idx}.{s_idx}", score_item, str(exc))
                continue

            raw_label = score_item.get("inning")
            innings = _infer_innings_number(
                raw_label,
                s_idx,
                total_entries=len(score_list),
                prev_innings=prev_innings,
                prev_label=prev_label,
            )
            prev_innings = innings
            prev_label = raw_label
            batting = (
                _infer_batting_team(raw_label, seen_batting=seen_batting)
                or (team_b if innings == 2 else team_a)
            )
            if batting:
                seen_batting.add(batting)
            dedupe_key = (match_id, innings, legal_balls)
            if dedupe_key in seen_scores:
                result.deduplicated_in_batch += 1
                continue
            seen_scores.add(dedupe_key)

            rr = compute_run_rate(runs_int, legal_balls)
            rrr = compute_required_run_rate(
                runs=runs_int,
                legal_balls=legal_balls,
                target_runs=target_runs,
                match_format=match_format,
                innings=innings,
            )
            wicket_flag = bool(score_item.get("wicket_flag", False))

            result.score_updates.append(
                CleanScoreRecord(
                    match_id=match_id,
                    innings=innings,
                    legal_balls=legal_balls,
                    runs=runs_int,
                    wickets=wickets_int,
                    run_rate=rr,
                    required_run_rate=rrr,
                    wicket_flag=wicket_flag,
                    observed_at=observed_at,
                    batting=batting,
                )
            )

    result.matches = list(matches_by_id.values())
    return result


def _sportscore_match_id(item: dict[str, Any], home: str, away: str) -> str:
    """Return a stable id: use `id` if present, else derive one from the real API's match URL."""
    raw_id = str(item.get("id") or "").strip()
    if raw_id:
        return raw_id
    url = str(item.get("url") or "").strip().rstrip("/")
    if url:
        slug = url.rsplit("/", 1)[-1]
        slug = re.sub(r"[^a-z0-9]+", "-", slug.lower()).strip("-")
        if slug:
            return f"sportscore-{slug}"
    fallback = _slugify_match_id(
        str(item.get("time") or item.get("observed_at") or ""), home, away
    )
    return fallback.replace("csv-", "sportscore-", 1)


def _transform_sportscore(
    payload: dict[str, Any], result: TransformationResult, *, source: str = "sportscore"
) -> TransformationResult:
    raw_attr = str(payload.get("attribution") or "Powered by SportScore").strip()
    if source.endswith("_demo") and "demo" not in raw_attr.lower():
        attribution = f"{raw_attr} (demo sequence)"
    elif source.endswith("_recorded") and "recorded" not in raw_attr.lower():
        attribution = f"{raw_attr} (recorded sample)"
    else:
        attribution = raw_attr
    raw_matches = payload.get("matches") if "matches" in payload else [payload]
    if not isinstance(raw_matches, list):
        raise ValueError("SportScore payload missing valid 'matches' array")

    seen_scores: set[tuple[str, int, int]] = set()
    matches_by_id: dict[str, CleanMatchRecord] = {}

    for idx, item in enumerate(raw_matches):
        if not isinstance(item, dict):
            _reject(result, idx, item, "SportScore match entry is not an object")
            continue

        home = normalize_team_name(item.get("home"))
        away = normalize_team_name(item.get("away"))
        match_id = _sportscore_match_id(item, home, away)
        if not match_id or not home or not away:
            _reject(result, idx, item, "Missing required SportScore fields: id (or url), home, away")
            continue

        venue = str(item.get("venue") or "TBA").strip() or "TBA"
        match_format = _detect_format(item)
        status_text = str(item.get("status_text") or "").strip()
        winner = normalize_team_name(item.get("winner")) if item.get("winner") else None
        if not winner:
            winner = _extract_winner_from_status(status_text)
        status = normalize_match_status(
            str(item.get("status") or status_text or "live"), winner=winner
        )
        observed_at = parse_utc_timestamp(
            item.get("observed_at") or item.get("time") or payload.get("updated")
        )
        target_runs = int(item["target_runs"]) if item.get("target_runs") is not None else None
        name = str(item.get("name") or f"{home} vs {away}").strip()

        matches_by_id[match_id] = CleanMatchRecord(
            match_id=match_id,
            name=name,
            team_a=home,
            team_b=away,
            venue=venue,
            status=status,
            match_format=match_format,
            target_runs=target_runs,
            winner=winner,
            source_attribution=attribution,
            last_updated=observed_at,
        )

        if any(k in item for k in ("runs", "wickets", "overs", "legal_balls")):
            try:
                runs_int, wickets_int, legal_balls = _validate_score_fields(
                    match_id=match_id,
                    runs=item.get("runs"),
                    wickets=item.get("wickets"),
                    overs=item.get("overs"),
                    legal_balls=item.get("legal_balls"),
                    balls_in_over=item.get("balls_in_over"),
                )
            except (ValueError, TypeError) as exc:
                _reject(result, idx, item, str(exc))
                continue

            innings = int(item.get("innings", 1))
            dedupe_key = (match_id, innings, legal_balls)
            if dedupe_key in seen_scores:
                result.deduplicated_in_batch += 1
                continue
            seen_scores.add(dedupe_key)

            rr = compute_run_rate(runs_int, legal_balls)
            rrr = compute_required_run_rate(
                runs=runs_int,
                legal_balls=legal_balls,
                target_runs=target_runs,
                match_format=match_format,
                innings=innings,
            )
            result.score_updates.append(
                CleanScoreRecord(
                    match_id=match_id,
                    innings=innings,
                    legal_balls=legal_balls,
                    runs=runs_int,
                    wickets=wickets_int,
                    run_rate=rr,
                    required_run_rate=rrr,
                    wicket_flag=bool(item.get("wicket_flag", False)),
                    observed_at=observed_at,
                    batting=normalize_team_name(item.get("batting")) or home,
                )
            )

    result.matches = list(matches_by_id.values())
    return result


def _transform_csv_text(csv_text: str, result: TransformationResult) -> TransformationResult:
    reader = csv.DictReader(io.StringIO(csv_text.strip()))
    required = {"date", "team_a", "team_b", "venue", "winner"}
    if not reader.fieldnames or not required.issubset({f.strip() for f in reader.fieldnames}):
        raise ValueError(f"CSV missing required headers {sorted(required)}")

    for idx, row in enumerate(reader):
        clean_row = {k.strip(): (v.strip() if v is not None else "") for k, v in row.items() if k}
        missing = [col for col in required if not clean_row.get(col)]
        if missing:
            _reject(result, idx, clean_row, f"Missing required CSV fields: {missing}")
            continue

        team_a = normalize_team_name(clean_row["team_a"])
        team_b = normalize_team_name(clean_row["team_b"])
        winner = normalize_team_name(clean_row["winner"])
        if winner not in {team_a, team_b, "Draw", "Tie", "No Result"}:
            _reject(result, idx, clean_row, f"Winner {winner!r} does not match teams {team_a!r}/{team_b!r}")
            continue

        observed_at = parse_utc_timestamp(clean_row["date"])
        match_id = _slugify_match_id(clean_row["date"], team_a, team_b)
        result.matches.append(
            CleanMatchRecord(
                match_id=match_id,
                name=f"{team_a} vs {team_b}",
                team_a=team_a,
                team_b=team_b,
                venue=clean_row["venue"],
                status="completed",
                match_format="T20",
                target_runs=None,
                winner=winner,
                source_attribution="CSV Inbox Archive (historical)",
                last_updated=observed_at,
            )
        )

    return result


def _reject(result: TransformationResult, row_ref: Any, payload: Any, reason: str) -> None:
    logger.warning("Rejected row %s: %s | raw=%s", row_ref, reason, payload)
    result.rejected_rows.append({"row": row_ref, "reason": reason, "payload": payload})
