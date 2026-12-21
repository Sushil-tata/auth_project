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
