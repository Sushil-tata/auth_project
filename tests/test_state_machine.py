"""Acceptance tests for the retry state machine (brief section 13, plus sections 15 and 16).

Limits below are TEST values only, chosen to make each case unambiguous. They are not policy values.
"""
from datetime import datetime, timedelta

import pytest

from auth_retry.state_machine import link_key, make_limits

LIM = make_limits({
    "CP": {"W_GAP_S": 900, "W_SPAN_S": 3600, "N_MAX": 3},
    "CNP_ECOM": {"W_GAP_S": 6 * 3600, "W_SPAN_S": 48 * 3600, "N_MAX": 5},
    "CNP_MOTO": {"W_GAP_S": 6 * 3600, "W_SPAN_S": 48 * 3600, "N_MAX": 5},
    "MIT": {"W_GAP_S": 3 * 86400, "W_SPAN_S": 7 * 86400, "N_MAX": 5},
})
T0 = datetime(2025, 8, 15, 10, 0, 0)
CYCLE = 25 * 86400   # MIT billing-cycle gap: TEST value only


def seq(spec, channel="CP", start=T0):
    """spec: list of (outcome letter, minutes after start). D = declined, A = approved."""
    rows = []
    for i, (o, m) in enumerate(spec):
        ts = start + timedelta(minutes=m)
        rows.append(dict(attempt_id=f"a{i}", sort_id=i, event_ts=ts, event_date=ts.date(),
                         outcome={"D": "DECLINED", "A": "APPROVED"}[o], channel=channel))
    return rows


def run(rows, solution="B", clock_validated=True, mit_ind=False):
    return link_key(rows, LIM, solution=solution, clock_validated=clock_validated,
                    mit_resubmission_indicator=mit_ind,
                    mit_cycle_min_gap_s=CYCLE)


def counts(out):
    a = sum(r["approval_count"] for r in out)
    d = sum(1 for r in out if r["decline_episode_id"])
    e = sum(r["adjusted_decline_count"] for r in out)
    j = len({r["journey_id"] for r in out})
    return a, d, e, j


def test_01_three_declines_then_approval_cp():
    out = run(seq([("D", 0), ("D", 1), ("D", 2), ("A", 3)]))
    assert counts(out) == (1, 3, 1, 1)
    assert [r["link_tier"] for r in out] == ["L4", "L2", "L2", "L2"]


def test_nmax_counts_declines_only_approval_still_joins():
    # Brief 15.1: N_MAX=3, D, D, D, A at 2-minute gaps -> one journey, eventually approved
    out = run(seq([("D", 0), ("D", 2), ("D", 4), ("A", 6)]))
    assert counts(out) == (1, 3, 1, 1)


def test_14_nmax_plus_one_declines_two_episodes():
    out = run(seq([("D", 0), ("D", 1), ("D", 2), ("D", 3)]))
    a, d, e, j = counts(out)
    assert (a, d, e, j) == (0, 4, 2, 2)
    assert out[3]["link_reason"] == "N_MAX_REACHED" and out[3]["n_max_trip"]


def test_02_cnp_next_day_approval_clock_validated():
    # declines late on day 1, approval early on day 2, within the CNP gap and span limits
    late = datetime(2025, 8, 15, 22, 0)
    out = run(seq([("D", 0), ("D", 5), ("A", 180)], channel="CNP_ECOM", start=late), clock_validated=True)
    assert counts(out) == (1, 2, 1, 1)


def test_03_cnp_next_day_clock_not_validated_is_l3_tag():
    late = datetime(2025, 8, 15, 22, 0)
    out = run(seq([("D", 0), ("D", 5), ("A", 180)], channel="CNP_ECOM", start=late), clock_validated=False)
    assert counts(out) == (1, 2, 1, 2)
    assert out[2]["link_tier"] == "L4" and out[2]["l3_tag"] == "CROSS_DATE_CLOCK_UNVALIDATED"


def test_04_three_approvals_never_linked():
    out = run(seq([("A", 0), ("A", 1), ("A", 2)]))
    assert counts(out) == (3, 0, 0, 3)


def test_05_cp_never_crosses_midnight():
    start = datetime(2025, 8, 15, 23, 58)
    out = run(seq([("D", 0), ("D", 4)], start=start))
    assert counts(out) == (0, 2, 2, 2)
    assert out[1]["link_reason"] == "CROSS_DATE_NOT_ALLOWED"


def test_13_gap_ok_but_span_exceeded_new_episode():
    # CP: gap limit 15 min, span limit 60 min
    out = run(seq([("D", 0), ("D", 14), ("D", 28), ("D", 42), ("D", 56), ("D", 70)]))
    # N_MAX=3 trips first: D0,D14,D28 | D42,D56,D70 -> verify span separately below
    assert counts(out)[2] == 2
    out2 = link_key(seq([("D", 0), ("D", 14), ("D", 28), ("D", 42), ("D", 56), ("D", 70)]),
                    make_limits({"CP": {"W_GAP_S": 900, "W_SPAN_S": 3600, "N_MAX": 50},
                                 "CNP_ECOM": {"W_GAP_S": 1, "W_SPAN_S": 1, "N_MAX": 1},
                                 "CNP_MOTO": {"W_GAP_S": 1, "W_SPAN_S": 1, "N_MAX": 1},
                                 "MIT": {"W_GAP_S": 1, "W_SPAN_S": 1, "N_MAX": 1}}),
                    solution="B", clock_validated=True, mit_resubmission_indicator=False,
                    mit_cycle_min_gap_s=CYCLE)
    assert [r["link_reason"] for r in out2][-1] == "SPAN_EXCEEDED"
    assert counts(out2)[2] == 2


def test_gap_exceeded_new_episode():
    out = run(seq([("D", 0), ("D", 20)]))
    assert out[1]["link_reason"] == "GAP_EXCEEDED" and counts(out)[2] == 2


def test_15_approval_then_decline_two_journeys():
    out = run(seq([("A", 0), ("D", 1)]))
    assert counts(out) == (1, 1, 1, 2)


def test_27_declines_no_approval_one_episode():
    out = run(seq([("D", 0), ("D", 1), ("D", 2)]))
    assert counts(out) == (0, 3, 1, 1)


def test_10_mit_monthly_approvals_separate():
    out = run(seq([("A", 0), ("A", 30 * 24 * 60)], channel="MIT"))
    assert counts(out) == (2, 0, 0, 2)


def test_11_mit_resubmission_two_days_with_indicator():
    out = run(seq([("D", 0), ("A", 2 * 24 * 60)], channel="MIT"), mit_ind=True)
    assert counts(out) == (1, 1, 1, 1)


def test_11b_mit_resubmission_two_days_without_indicator_is_l3():
    out = run(seq([("D", 0), ("A", 2 * 24 * 60)], channel="MIT"), mit_ind=False)
    assert counts(out) == (1, 1, 1, 2)
    assert out[1]["l3_tag"] == "MIT_CROSS_DATE_NO_INDICATOR"


def test_20_cross_month_cnp_linked():
    start = datetime(2025, 8, 31, 23, 50)
    out = run(seq([("D", 0), ("A", 20)], channel="CNP_ECOM", start=start), clock_validated=True)
    assert counts(out) == (1, 1, 1, 1)


def test_solution_a_uses_cp_rules_for_every_channel():
    out = run(seq([("D", 0), ("A", 24 * 60)], channel="CNP_ECOM"), solution="A")
    assert counts(out) == (1, 1, 1, 2)
    assert out[1]["link_reason"] in ("GAP_EXCEEDED", "CROSS_DATE_NOT_ALLOWED")


def test_unknown_channel_uses_cp_limits():
    out = run(seq([("D", 0), ("D", 20)], channel="UNKNOWN"))
    assert out[1]["link_reason"] == "GAP_EXCEEDED"


def test_ties_broken_by_sort_id_deterministically():
    rows = seq([("D", 0), ("A", 0)])
    out1 = run(rows)
    out2 = run(list(reversed(rows)))
    assert out1 == out2
    assert [r["attempt_id"] for r in out1] == ["a0", "a1"]


def test_reconciliation_identity_declines_equal_episodes_plus_merged():
    out = run(seq([("D", 0), ("D", 1), ("A", 2), ("D", 3), ("D", 30), ("D", 31)]))
    d = sum(1 for r in out if r["decline_episode_id"])
    e = sum(r["adjusted_decline_count"] for r in out)
    merged = sum(1 for r in out if r["duplicate_decline_flag"])
    assert d == e + merged


def test_no_episode_contains_an_approval_and_one_approval_per_journey():
    out = run(seq([("D", 0), ("A", 1), ("A", 2), ("D", 3), ("A", 4)]))
    assert all(r["decline_episode_id"] is None for r in out if r["approval_count"])
    per_j = {}
    for r in out:
        per_j[r["journey_id"]] = per_j.get(r["journey_id"], 0) + r["approval_count"]
    assert max(per_j.values()) == 1


def test_missing_limits_refused():
    with pytest.raises(ValueError):
        make_limits({"CP": {"W_GAP_S": 900, "W_SPAN_S": 3600, "N_MAX": 3}})
    with pytest.raises(ValueError):
        make_limits({ch: {"W_GAP_S": None, "W_SPAN_S": 1, "N_MAX": 1} for ch in ("CP", "CNP_ECOM", "CNP_MOTO", "MIT")})


def test_bad_channel_or_outcome_refused():
    rows = seq([("D", 0)])
    rows[0]["channel"] = "IPP"
    with pytest.raises(ValueError):
        run(rows)
    rows = seq([("D", 0)])
    rows[0]["outcome"] = "NOT_A_DECISION"
    with pytest.raises(ValueError):
        run(rows)
