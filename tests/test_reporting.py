"""Tests for auth_retry.reporting (headline metrics, sensitivity variants, out-of-time scope)."""
import pytest

from auth_retry import reporting as R

BASE = {
    "SCOPE_FILTER_SQL": "SNAP = 'x' AND D BETWEEN DATE'2025-06-01' AND DATE'2025-08-31' AND N = 'V'",
    "SCOPE_START": "2025-06-01", "SCOPE_END": "2025-08-31", "EXPECTED_ROWS": 100,
    "WINDOWS": {"_note": "test values",
                "CP": {"W_GAP_S": 1800, "W_SPAN_S": 3600, "N_MAX": 10},
                "CNP_ECOM": {"W_GAP_S": 86400, "W_SPAN_S": 172800, "N_MAX": 10},
                "CNP_MOTO": {"W_GAP_S": 86400, "W_SPAN_S": 172800, "N_MAX": 10},
                "MIT": {"W_GAP_S": 432000, "W_SPAN_S": 1209600, "N_MAX": 15}},
}


def _row(ch, **kw):
    r = {c: 0 for c in R.COUNT_COLS}
    r.update(channel_class=ch, **kw)
    return r


def test_headline_recomputes_ratios_from_summed_counts():
    rows = [_row("CP", A=90, D_gross=10, E=5, E_incl=5, J=95, J_first_approved=90, J_obs=95, J_obs_approved=92),
            _row("CP", A=10, D_gross=10, E=10, E_incl=10, J=20, J_first_approved=10, J_obs=20, J_obs_approved=10)]
    h = {r["group"]: r for r in R.headline(rows)}
    assert h["CP"]["gross_approval_rate"] == pytest.approx(100 / 120)      # not the mean of 0.9 and 0.5
    assert h["CP"]["decision_rate_strict"] == pytest.approx(100 / 115)
    assert h["CP"]["retry_share_of_declines_strict"] == pytest.approx(1 - 15 / 20)


def test_headline_groups_all_and_excl_mit():
    rows = [_row("CP", A=10, D_gross=2, E=1, E_incl=1), _row("MIT", A=5, D_gross=5, E=5, E_incl=2)]
    h = {r["group"]: r for r in R.headline(rows)}
    assert h["ALL"]["approvals"] == 15 and h["ALL_EXCL_MIT"]["approvals"] == 10
    assert h["MIT"]["decision_rate_scenario"] == pytest.approx(5 / 7)
    assert [r["group"] for r in R.headline(rows)][:2] == ["ALL", "ALL_EXCL_MIT"]


def test_headline_handles_missing_and_nan():
    rows = [_row("CP", A=1, D_gross=0, J_nsf_obs=None, J_nsf_recovered=float("nan"))]
    h = {r["group"]: r for r in R.headline(rows)}
    assert h["CP"]["nsf_same_card_recovery_7d_strict"] is None
    assert h["CP"]["retry_share_of_declines_strict"] is None


def test_window_variants_one_at_a_time_and_base_untouched():
    v = dict(R.window_variants(BASE))
    assert list(v)[0] == "base" and v["base"] == BASE
    assert v["cp_gap_5min"]["WINDOWS"]["CP"] == {"W_GAP_S": 300, "W_SPAN_S": 600, "N_MAX": 10}
    assert v["cp_gap_5min"]["WINDOWS"]["CNP_ECOM"] == BASE["WINDOWS"]["CNP_ECOM"]
    assert v["online_moto_gap_6h"]["WINDOWS"]["CNP_MOTO"]["W_GAP_S"] == 21600
    assert v["mit_gap_7d"]["WINDOWS"]["MIT"]["W_SPAN_S"] == 1209600            # base span kept (>= gap)
    assert v["nmax_5"]["WINDOWS"]["MIT"]["N_MAX"] == 15                         # MIT N_MAX untouched
    assert BASE["WINDOWS"]["CP"]["W_GAP_S"] == 1800                             # deep copies


def test_window_variants_spans_never_below_gaps():
    for _, c in R.window_variants(BASE):
        for ch, w in c["WINDOWS"].items():
            if not ch.startswith("_"):
                assert w["W_SPAN_S"] >= w["W_GAP_S"]


def test_out_of_time_replaces_dates_and_clears_count():
    c = R.out_of_time(BASE, "2025-09-01", "2025-11-30")
    assert "DATE'2025-09-01' AND DATE'2025-11-30'" in c["SCOPE_FILTER_SQL"]
    assert "2025-06-01" not in c["SCOPE_FILTER_SQL"] and c["SCOPE_FILTER_SQL"].startswith("SNAP = 'x'")
    assert (c["SCOPE_START"], c["SCOPE_END"], c["EXPECTED_ROWS"]) == ("2025-09-01", "2025-11-30", None)
    assert BASE["EXPECTED_ROWS"] == 100


@pytest.mark.parametrize("sql", ["D >= '2025-06-01'",
                                 "A BETWEEN DATE'2025-01-01' AND DATE'2025-01-02' AND "
                                 "B BETWEEN DATE'2025-01-01' AND DATE'2025-01-02'"])
def test_out_of_time_refuses_ambiguous_filters(sql):
    with pytest.raises(ValueError):
        R.out_of_time(dict(BASE, SCOPE_FILTER_SQL=sql), "2025-09-01", "2025-11-30")


def test_out_of_time_refuses_bad_dates():
    with pytest.raises(ValueError):
        R.out_of_time(BASE, "2025-9-1", "2025-11-30")


def test_sensitivity_table_deltas():
    base_rows = [{"group": "ALL", "decision_rate_strict": 0.94}]
    var_rows = [{"group": "ALL", "decision_rate_strict": 0.935}, {"group": "CP", "decision_rate_strict": 0.9}]
    t = R.sensitivity_table([("base", base_rows), ("cp_gap_5min", var_rows)])
    assert len(t) == 2                                               # CP not in default groups
    assert t[1]["decision_rate_strict_delta_pp"] == pytest.approx(-0.5)
    assert t[0]["decision_rate_strict_delta_pp"] == pytest.approx(0.0)


# ------------------------------- monthly run -------------------------------
import datetime as dt

TEMPLATE = dict(BASE, SCOPE_FILTER_SQL=(
    "DL_DATA_DT = '2026-12-05' AND D BETWEEN DATE'2025-06-01' AND DATE'2025-08-31' AND "
    "C NOT IN (SELECT X FROM T WHERE S = 'TEST' AND (DL_DATA_DT = '2026-12-05'))"))


def test_previous_month_handles_year_boundary():
    assert R.previous_month(dt.date(2026, 1, 10)) == "2025-12"
    assert R.previous_month(dt.date(2026, 3, 31)) == "2026-02"


def test_month_bounds_leap_year_and_bad_input():
    assert R.month_bounds("2024-02") == ("2024-02-01", "2024-02-29")
    assert R.month_bounds("2025-12") == ("2025-12-01", "2025-12-31")
    with pytest.raises(ValueError):
        R.month_bounds("2025-9")


def test_monthly_config_reports_month_loads_buffer_and_moves_snapshot():
    c = R.monthly_config(TEMPLATE, "2025-09", "2025-10-20")
    assert (c["SCOPE_START"], c["SCOPE_END"]) == ("2025-09-01", "2025-09-30")
    assert "BETWEEN DATE'2025-08-17' AND DATE'2025-10-08'" in c["SCOPE_FILTER_SQL"]   # -15 / +8 days
    assert c["SCOPE_FILTER_SQL"].count("DL_DATA_DT = '2025-10-20'") == 2               # source + test-card table
    assert "2026-12-05" not in c["SCOPE_FILTER_SQL"]
    assert c["EXPECTED_ROWS"] is None
    assert TEMPLATE["SCOPE_START"] == "2025-06-01"                                      # template untouched


def test_monthly_config_refuses_snapshot_too_early():
    assert R.earliest_run_date("2025-09") == "2025-10-08"
    with pytest.raises(ValueError, match="too early"):
        R.monthly_config(TEMPLATE, "2025-09", "2025-10-07")
    R.monthly_config(TEMPLATE, "2025-09", "2025-10-08")                                 # boundary accepted


def test_monthly_config_needs_snapshot_condition():
    with pytest.raises(ValueError, match="snapshot"):
        R.monthly_config(dict(BASE), "2025-09", "2025-10-20")


def test_parse_months_default_single_list_and_range():
    today = dt.date(2026, 1, 10)
    assert R.parse_months("", today) == ["2025-12"]
    assert R.parse_months("2025-09", today) == ["2025-09"]
    assert R.parse_months("2025-11, 2025-09", today) == ["2025-09", "2025-11"]
    assert R.parse_months("2025-11..2026-02", today) == ["2025-11", "2025-12", "2026-01", "2026-02"]
    with pytest.raises(ValueError):
        R.parse_months("2025-12..2025-10", today)


def test_tables_in_filter_finds_subquery_tables():
    assert R.tables_in_filter(TEMPLATE["SCOPE_FILTER_SQL"]) == ["T"]
