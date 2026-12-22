"""Headline metrics and sensitivity-run helpers for Phase 2 / Phase 3.

Pure Python (no Spark), unit-tested locally. Contains no deployment values.

Metric names (plain language, used in every summary):
  gross_approval_rate          approvals / (approvals + every decline)
  decision_rate_strict         approvals / (approvals + decline episodes)          retries collapsed, strict rules
  decision_rate_scenario       same, also merging L3-tagged pairs                  MIT / cross-date scenario
  purchase_first_try_rate      purchase journeys approved at the first attempt / journeys
  purchase_eventual_strict     journeys eventually approved / journeys with full follow-up      (strict journeys)
  purchase_eventual_scenario   same on scenario journeys
  nsf_same_card_recovery_7d_strict / _scenario
                               NSF-first journeys approved on the same card within the horizon / NSF-first
                               journeys with full follow-up. Same-card authorization recovery only: not
                               customer-level recovery and not repayment capacity.
  retry_share_of_declines_strict / _scenario    1 - decline episodes / declines
"""
from __future__ import annotations

import copy
import re
from typing import Dict, Iterable, List, Optional, Tuple

COUNT_COLS = ("A", "D_gross", "E", "E_incl", "J", "J_first_approved", "J_obs", "J_obs_approved",
              "J_obs_incl", "J_obs_approved_incl", "J_nsf_obs", "J_nsf_recovered", "J_nsf_obs_incl",
              "J_nsf_recovered_incl")
SCENARIO_CHANNEL = "MIT"


def _ratio(n, d) -> Optional[float]:
    return (n / d) if d else None


def headline(kpi_rows: Iterable[dict]) -> List[dict]:
    """Aggregate monthly KPI rows (dicts with COUNT_COLS + channel_class) into ALL, ALL_EXCL_MIT and per channel.

    Ratios are recomputed from summed counts (never averaged), so month weights are correct.
    """
    groups: Dict[str, Dict[str, float]] = {}

    def add(name, row):
        g = groups.setdefault(name, {c: 0 for c in COUNT_COLS})
        for c in COUNT_COLS:
            v = row.get(c)
            g[c] += 0 if v is None or v != v else v      # None / NaN count as 0

    for r in kpi_rows:
        ch = r.get("channel_class")
        add("ALL", r)
        if ch != SCENARIO_CHANNEL:
            add("ALL_EXCL_MIT", r)
        add(str(ch), r)

    out = []
    order = ["ALL", "ALL_EXCL_MIT"] + sorted(k for k in groups if k not in ("ALL", "ALL_EXCL_MIT"))
    for name in order:
        g = groups[name]
        out.append({
            "group": name,
            "approvals": int(g["A"]), "declines": int(g["D_gross"]),
            "gross_approval_rate": _ratio(g["A"], g["A"] + g["D_gross"]),
            "decision_rate_strict": _ratio(g["A"], g["A"] + g["E"]),
            "decision_rate_scenario": _ratio(g["A"], g["A"] + g["E_incl"]),
            "purchase_first_try_rate": _ratio(g["J_first_approved"], g["J"]),
            "purchase_eventual_strict": _ratio(g["J_obs_approved"], g["J_obs"]),
            "purchase_eventual_scenario": _ratio(g["J_obs_approved_incl"], g["J_obs_incl"]),
            "nsf_same_card_recovery_7d_strict": _ratio(g["J_nsf_recovered"], g["J_nsf_obs"]),
            "nsf_same_card_recovery_7d_scenario": _ratio(g["J_nsf_recovered_incl"], g["J_nsf_obs_incl"]),
            "retry_share_of_declines_strict": (1 - g["E"] / g["D_gross"]) if g["D_gross"] else None,
            "retry_share_of_declines_scenario": (1 - g["E_incl"] / g["D_gross"]) if g["D_gross"] else None,
        })
    return out


# ------------------------------- sensitivity variants -------------------------------
CNP_CHANNELS = ("CNP_ECOM", "CNP_MOTO")


def _with_gap(cfg: dict, channels: Tuple[str, ...], gap_s: int, span_s: Optional[int] = None) -> dict:
    c = copy.deepcopy(cfg)
    for ch in channels:
        c["WINDOWS"][ch]["W_GAP_S"] = int(gap_s)
        c["WINDOWS"][ch]["W_SPAN_S"] = int(span_s if span_s is not None else 2 * gap_s)
    return c


def window_variants(base: dict) -> List[Tuple[str, dict]]:
    """One-at-a-time variations around the base windows (base itself first).

    Span = 2 x gap for card-present and online/MOTO (the base ratio); MIT keeps its base span, never below the gap.
    N_MAX variations change every channel except MIT, whose N_MAX follows the network reattempt limit.
    """
    for ch in ("CP",) + CNP_CHANNELS + ("MIT",):
        if ch not in base.get("WINDOWS", {}):
            raise ValueError(f"base WINDOWS has no {ch}")
    out = [("base", copy.deepcopy(base))]
    for m in (5, 15, 60):
        out.append((f"cp_gap_{m}min", _with_gap(base, ("CP",), m * 60)))
    for h in (1, 6, 12):
        out.append((f"online_moto_gap_{h}h", _with_gap(base, CNP_CHANNELS, h * 3600)))
    mit_span = base["WINDOWS"]["MIT"]["W_SPAN_S"]
    for d in (1, 3, 7):
        out.append((f"mit_gap_{d}d", _with_gap(base, ("MIT",), d * 86400, max(mit_span, d * 86400))))
    for n in (5, 15):
        c = copy.deepcopy(base)
        for ch in ("CP",) + CNP_CHANNELS:
            c["WINDOWS"][ch]["N_MAX"] = n
        out.append((f"nmax_{n}", c))
    return out


_DATE_PAIR = re.compile(r"BETWEEN\s+DATE\s*'(\d{4}-\d{2}-\d{2})'\s+AND\s+DATE\s*'(\d{4}-\d{2}-\d{2})'", re.I)


def out_of_time(base: dict, start: str, end: str) -> dict:
    """Same rules on another period. Replaces the single date range in SCOPE_FILTER_SQL and SCOPE_START/END.

    EXPECTED_ROWS is cleared: the caller must recount with the new filter (the engine refuses a missing count).
    """
    for v in (start, end):
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", v):
            raise ValueError(f"date must be YYYY-MM-DD, got {v!r}")
    sql = base["SCOPE_FILTER_SQL"]
    if len(_DATE_PAIR.findall(sql)) != 1:
        raise ValueError("SCOPE_FILTER_SQL must contain exactly one \"BETWEEN DATE'...' AND DATE'...'\" range")
    c = copy.deepcopy(base)
    c["SCOPE_FILTER_SQL"] = _DATE_PAIR.sub(f"BETWEEN DATE'{start}' AND DATE'{end}'", sql)
    c["SCOPE_START"], c["SCOPE_END"] = start, end
    c["EXPECTED_ROWS"] = None
    return c


def sensitivity_table(results: Iterable[Tuple[str, List[dict]]], groups=("ALL", "ALL_EXCL_MIT")) -> List[dict]:
    """Flatten (variant, headline rows) into one row per variant x group, with deltas vs the 'base' variant."""
    results = list(results)
    base = {r["group"]: r for name, rows in results if name == "base" for r in rows}
    metrics = ("decision_rate_strict", "decision_rate_scenario", "purchase_eventual_strict",
               "nsf_same_card_recovery_7d_strict", "nsf_same_card_recovery_7d_scenario",
               "retry_share_of_declines_strict")
    out = []
    for name, rows in results:
        for r in rows:
            if r["group"] not in groups:
                continue
            row = {"variant": name, "group": r["group"]}
            for m in metrics:
                row[m] = r.get(m)
                b = base.get(r["group"], {}).get(m)
                row[m + "_delta_pp"] = (None if r.get(m) is None or b is None else (r[m] - b) * 100)
            out.append(row)
    return out


# ------------------------------- monthly production run -------------------------------
import datetime as _dt

_SNAPSHOT = re.compile(r"DL_DATA_DT\s*=\s*(?:DATE\s*)?'(\d{4}-\d{2}-\d{2})'", re.I)
LOOKBACK_DAYS = 15     # longest journey span is 14 days (recurring): attempts this far back can be part of a journey
FOLLOW_DAYS = 8        # NSF recovery needs 7 days of follow-up after the last attempt of the month (+1 day margin)


def previous_month(today: _dt.date) -> str:
    """'YYYY-MM' of the last complete calendar month before `today`."""
    first = today.replace(day=1)
    return (first - _dt.timedelta(days=1)).strftime("%Y-%m")


def month_bounds(month: str) -> tuple:
    """('YYYY-MM-01', 'YYYY-MM-<last day>') for 'YYYY-MM'."""
    if not re.fullmatch(r"\d{4}-\d{2}", month):
        raise ValueError(f"month must be YYYY-MM, got {month!r}")
    start = _dt.date.fromisoformat(month + "-01")
    nxt = (start.replace(day=28) + _dt.timedelta(days=4)).replace(day=1)
    return start.isoformat(), (nxt - _dt.timedelta(days=1)).isoformat()


def earliest_run_date(month: str) -> str:
    """First snapshot date that holds the whole month plus its follow-up days."""
    return (_dt.date.fromisoformat(month_bounds(month)[1]) + _dt.timedelta(days=FOLLOW_DAYS)).isoformat()


def monthly_config(template: dict, month: str, snapshot: str) -> dict:
    """Config for one reporting month, from the frozen (certified) template.

    - reports only `month` (SCOPE_START/END); loads LOOKBACK_DAYS before and FOLLOW_DAYS after it for linking and
      NSF follow-up (the engine counts only rows whose report date is inside the month);
    - points every `DL_DATA_DT = '...'` in SCOPE_FILTER_SQL (source and test-card table) at `snapshot`;
    - clears EXPECTED_ROWS: the caller recounts with the new filter.
    Refuses a snapshot too early to contain the month and its follow-up.
    """
    start, end = month_bounds(month)
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", snapshot):
        raise ValueError(f"snapshot must be YYYY-MM-DD, got {snapshot!r}")
    if snapshot < earliest_run_date(month):
        raise ValueError(f"snapshot {snapshot} is too early for {month}: it must be on or after "
                         f"{earliest_run_date(month)} (month end + {FOLLOW_DAYS} days of follow-up)")
    load_from = (_dt.date.fromisoformat(start) - _dt.timedelta(days=LOOKBACK_DAYS)).isoformat()
    load_to = (_dt.date.fromisoformat(end) + _dt.timedelta(days=FOLLOW_DAYS)).isoformat()
    c = out_of_time(template, load_from, load_to)          # replaces the single date range, clears EXPECTED_ROWS
    c["SCOPE_START"], c["SCOPE_END"] = start, end           # report only the month
    sql = c["SCOPE_FILTER_SQL"]
    if not _SNAPSHOT.search(sql):
        raise ValueError("SCOPE_FILTER_SQL has no DL_DATA_DT = '...' snapshot condition to update")
    c["SCOPE_FILTER_SQL"] = _SNAPSHOT.sub(f"DL_DATA_DT = '{snapshot}'", sql)
    return c


def parse_months(spec: str, today: _dt.date) -> List[str]:
    """Which months to run.

    ''                      -> the previous complete month (the normal monthly schedule)
    '2025-09'               -> that month
    '2025-09,2025-11'       -> those months
    '2025-09..2025-12'      -> every month in the range (backfill), oldest first
    """
    spec = (spec or "").strip()
    if not spec:
        return [previous_month(today)]
    out: List[str] = []
    for part in [p.strip() for p in spec.split(",") if p.strip()]:
        if ".." in part:
            a, b = [x.strip() for x in part.split("..", 1)]
            month_bounds(a), month_bounds(b)
            if a > b:
                raise ValueError(f"range {part!r} runs backwards")
            y, m = int(a[:4]), int(a[5:])
            while f"{y:04d}-{m:02d}" <= b:
                out.append(f"{y:04d}-{m:02d}")
                y, m = (y + 1, 1) if m == 12 else (y, m + 1)
        else:
            month_bounds(part)
            out.append(part)
    return sorted(set(out))


_FROM_TABLE = re.compile(r"\bFROM\s+([A-Za-z0-9_`.]+)", re.I)


def tables_in_filter(sql: str) -> List[str]:
    """Tables referenced inside SCOPE_FILTER_SQL sub-queries (e.g. the test-card table)."""
    return sorted(set(t.strip("`") for t in _FROM_TABLE.findall(sql)))
