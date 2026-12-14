"""Retry-linking state machine for ONE match key (brief sections 5, 6, 15, 16).

Pure Python: no Spark dependency, so it is unit-tested locally and shipped to Spark workers
by value (see notebooks/phase2_engine.py).

Input: the attempts of one match key (card + canonical merchant + exact source amount + currency +
channel class), each a dict with
    attempt_id, sort_id, event_ts (datetime), event_date (date),
    outcome  ("APPROVED" | "PARTIAL_APPROVED" | "DECLINED"),
    channel  ("CP" | "CNP_ECOM" | "CNP_MOTO" | "MIT" | "UNKNOWN"; other classes never reach here)
Only eligible, linkable rows reach the state machine: exclusions are decided upstream.

Rules implemented (and asserted by tests/test_state_machine.py):
  * Sort by (event_ts, sort_id). Each attempt is compared only with the active episode / previous attempt.
  * Limits per channel: W_GAP (since previous attempt), W_SPAN (since the episode's first decline),
    N_MAX (declines in one episode). N_MAX counts DECLINES only (brief 15.1).
  * A decline joins the active episode when gap, span and day rules pass and fewer than N_MAX declines
    are in it. Otherwise it opens a new episode AND a new journey (reason recorded).
  * An approval joins the active journey when gap, span and day rules pass, whatever the decline count.
    Otherwise it is a new journey approved at first attempt.
  * Any approval closes the episode and the journey: an approval never links to a later attempt.
  * Day rule: CP and UNKNOWN never link across the local calendar date. Other channels link across dates
    only when clock_validated is True.
  * MIT links at L2 only when a validated resubmission indicator exists (mit_resubmission_indicator), on the
    same date or across dates (brief 15.7). Without it, a pair within the limits becomes an L3 tag, not a link.
  * Attempts must arrive with event_ts and sort_id set; NULLs are refused (they would make the order arbitrary).
  * MIT billing cycle (brief 6.4): an MIT attempt whose time since the episode's first decline is at least
    mit_cycle_min_gap_s is never linked to that episode ("the next billing cycle is never a retry"), not even
    as an L3 tag. (Approvals already close the journey, so this guards decline-only runs across cycles.)
  * Solution "A" (strict floor): every channel uses the CP limits and the same-date rule.
  * inclusive=True is the sensitivity variant: pairs that the strict run only TAGS as L3 (MIT without a
    resubmission indicator, CNP/MIT across dates with an unvalidated clock) are merged with link_tier "L3".
    Everything else is identical to the strict run. It is never the headline result.
No defaults: every limit must be supplied.
"""
from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional

APPROVALS = ("APPROVED", "PARTIAL_APPROVED")
LINKABLE_CHANNELS = ("CP", "CNP_ECOM", "CNP_MOTO", "MIT", "UNKNOWN")
SAME_DATE_CHANNELS = ("CP", "UNKNOWN")


LIMIT_KEYS = ("W_GAP_S", "W_SPAN_S", "N_MAX")
REQUIRED_LIMIT_CHANNELS = ("CP", "CNP_ECOM", "CNP_MOTO", "MIT")


def _is_number(v) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


@dataclass(frozen=True)
class Limits:
    w_gap_s: float
    w_span_s: float
    n_max: int

    def __post_init__(self):
        for name in ("w_gap_s", "w_span_s", "n_max"):
            v = getattr(self, name)
            if not _is_number(v) or v <= 0:
                raise ValueError(f"Limits.{name} must be a positive number, got {v!r}")
        if not isinstance(self.n_max, int):
            raise ValueError(f"Limits.n_max must be a whole number, got {self.n_max!r}")


def make_limits(cfg: Dict[str, Dict[str, float]]) -> Dict[str, Limits]:
    """cfg = {"CP": {"W_GAP_S":..,"W_SPAN_S":..,"N_MAX":..}, ...}; UNKNOWN always uses CP limits.

    Keys starting with "_" are notes. Any other channel name must be a linkable channel (a typo such as
    "CNP_ECOMM" would otherwise be ignored silently), and each channel block must have exactly LIMIT_KEYS.
    """
    channels = {ch: v for ch, v in cfg.items() if not ch.startswith("_")}
    missing = [ch for ch in REQUIRED_LIMIT_CHANNELS if ch not in channels]
    if missing:
        raise ValueError(f"window limits missing for channels: {missing} (no defaults by design)")
    unknown = sorted(ch for ch in channels if ch not in REQUIRED_LIMIT_CHANNELS)
    if unknown:
        raise ValueError(f"window limits given for unknown channels {unknown}; allowed: {list(REQUIRED_LIMIT_CHANNELS)}"
                         " (UNKNOWN always uses the CP limits)")
    for ch, v in channels.items():
        if not isinstance(v, dict) or set(v) != set(LIMIT_KEYS):
            got = sorted(v) if isinstance(v, dict) else v
            raise ValueError(f"window limits for {ch} must have exactly the keys {list(LIMIT_KEYS)}, got {got}")
    out = {ch: Limits(v["W_GAP_S"], v["W_SPAN_S"], v["N_MAX"]) for ch, v in channels.items()}
    out["UNKNOWN"] = out["CP"]
    return out


def _hid(*parts) -> str:
    return hashlib.sha256("|".join(str(p) for p in parts).encode()).hexdigest()


OUTPUT_FIELDS = [
    "attempt_id", "prev_attempt_id", "gap_s", "link_tier", "link_reason",
    "decline_episode_id", "journey_id", "duplicate_decline_flag", "adjusted_decline_count",
    "approval_count", "seq_in_journey", "n_max_trip", "l3_tag",
]


def link_key(rows: Iterable[dict], limits: Dict[str, Limits], *, solution: str,
             clock_validated: bool, mit_resubmission_indicator: bool, mit_cycle_min_gap_s: float,
             inclusive: bool = False) -> List[dict]:
    if solution not in ("A", "B"):
        raise ValueError(f"solution must be 'A' or 'B', got {solution!r}")
    if not _is_number(mit_cycle_min_gap_s) or mit_cycle_min_gap_s <= 0:
        raise ValueError(f"mit_cycle_min_gap_s must be a positive number, got {mit_cycle_min_gap_s!r}")
    rows = list(rows)
    bad = [r["attempt_id"] for r in rows if r["sort_id"] is None or r["event_ts"] is None]
    if bad:   # a NULL in the sort key would crash on the first tie, or order rows arbitrarily
        raise ValueError(f"{len(bad)} attempt(s) without event_ts or sort_id reached the state machine; "
                         "they must be link-blocked upstream")
    rows = sorted(rows, key=lambda r: (r["event_ts"], r["sort_id"]))
    out: List[dict] = []
    ep_id: Optional[str] = None
    ep_first_ts = ep_first_date = None
    ep_n = 0
    jr_id: Optional[str] = None
    jr_seq = 0
    prev = None

    for r in rows:
        ch, outcome, ts, d = r["channel"], r["outcome"], r["event_ts"], r["event_date"]
        if ch not in LINKABLE_CHANNELS:
            raise ValueError(f"channel {ch!r} must not reach the state machine")
        if outcome not in APPROVALS and outcome != "DECLINED":
            raise ValueError(f"outcome {outcome!r} must not reach the state machine")
        lim = limits["CP"] if solution == "A" else limits[ch]
        same_date_only = solution == "A" or ch in SAME_DATE_CHANNELS or not clock_validated

        gap = (ts - prev["event_ts"]).total_seconds() if prev is not None else None
        l3_tag = None
        if jr_id is None:
            ok, reason = False, "NO_ACTIVE_JOURNEY"
        else:
            span = (ts - ep_first_ts).total_seconds()
            cross_day = d != ep_first_date or d != prev["event_date"]
            if gap > lim.w_gap_s:
                ok, reason = False, "GAP_EXCEEDED"
            elif span > lim.w_span_s:
                ok, reason = False, "SPAN_EXCEEDED"
            elif ch == "MIT" and span >= mit_cycle_min_gap_s:
                ok, reason = False, "MIT_NEXT_CYCLE"      # never a retry, so no L3 tag either
            elif cross_day and same_date_only:
                ok, reason = False, "CROSS_DATE_NOT_ALLOWED"
                if solution == "B" and ch not in SAME_DATE_CHANNELS:  # CNP/MIT blocked only by the clock
                    l3_tag = "CROSS_DATE_CLOCK_UNVALIDATED"
            elif ch == "MIT" and not mit_resubmission_indicator:
                # Brief 15.7: no MIT L2 link at all without a validated resubmission indicator, same date included
                reason = "MIT_CROSS_DATE_NO_INDICATOR" if cross_day else "MIT_SAME_DATE_NO_INDICATOR"
                ok, l3_tag = False, reason
            else:
                ok, reason = True, "WITHIN_LIMITS"
        # Sensitivity variant: merge the pairs the strict run only tags as L3
        if inclusive and l3_tag is not None:
            ok = True
        link_tier = "L3" if (ok and l3_tag is not None) else "L2"

        n_max_trip = False
        if outcome == "DECLINED":
            if ok and ep_n < lim.n_max:
                tier, dup, adj = link_tier, True, 0
                ep_n += 1
                jr_seq += 1
            else:
                if ok:  # within time limits but the episode is full
                    reason, n_max_trip = "N_MAX_REACHED", True
                tier, dup, adj = "L4", False, 1
                ep_id = _hid(r["attempt_id"], "E")
                ep_first_ts, ep_first_date, ep_n = ts, d, 1
                jr_id, jr_seq = _hid(r["attempt_id"], "J"), 1
            out.append(dict(zip(OUTPUT_FIELDS, (
                r["attempt_id"], prev["attempt_id"] if prev else None, gap, tier, reason,
                ep_id, jr_id, dup, adj, 0, jr_seq, n_max_trip, l3_tag))))
        else:
            if ok:
                tier = link_tier
                jr_seq += 1
            else:
                tier = "L4"
                jr_id, jr_seq = _hid(r["attempt_id"], "J"), 1
            out.append(dict(zip(OUTPUT_FIELDS, (
                r["attempt_id"], prev["attempt_id"] if prev else None, gap, tier, reason,
                None, jr_id, False, 0, 1, jr_seq, False, l3_tag))))
            # an approval closes the episode and the journey
            ep_id = ep_first_ts = ep_first_date = None
            ep_n = 0
            jr_id = None
        prev = r
    return out
