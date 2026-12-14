"""Tests for the phase2-review fixes. Limits and configs are synthetic test values, not policy values."""
import json
from datetime import datetime, timedelta
from decimal import Context, Decimal
from pathlib import Path

import pytest

from auth_retry import config as AC
from auth_retry.state_machine import LIMIT_KEYS, link_key, make_limits

REPO = Path(__file__).resolve().parents[1]
CH = ("CP", "CNP_ECOM", "CNP_MOTO", "MIT")
LIM = make_limits({
    "CP": {"W_GAP_S": 900, "W_SPAN_S": 3600, "N_MAX": 3},
    "CNP_ECOM": {"W_GAP_S": 6 * 3600, "W_SPAN_S": 48 * 3600, "N_MAX": 5},
    "CNP_MOTO": {"W_GAP_S": 6 * 3600, "W_SPAN_S": 48 * 3600, "N_MAX": 5},
    "MIT": {"W_GAP_S": 3 * 86400, "W_SPAN_S": 7 * 86400, "N_MAX": 5},
})
T0 = datetime(2025, 8, 15, 10, 0, 0)
CYCLE = 25 * 86400   # MIT billing-cycle gap: TEST value only


def seq(spec, channel):
    rows = []
    for i, (o, m) in enumerate(spec):
        ts = T0 + timedelta(minutes=m)
        rows.append(dict(attempt_id=f"a{i}", sort_id=i, event_ts=ts, event_date=ts.date(),
                         outcome={"D": "DECLINED", "A": "APPROVED"}[o], channel=channel))
    return rows


def run(rows, solution="B", mit_ind=False):
    return link_key(rows, LIM, solution=solution, clock_validated=True, mit_resubmission_indicator=mit_ind,
                    mit_cycle_min_gap_s=CYCLE)


# ---- Fix 1: MIT never links at L2 without a resubmission indicator, same date included (brief 15.7) ----
def test_mit_same_date_decline_then_approval_without_indicator_is_l3_not_l2():
    out = run(seq([("D", 0), ("A", 60)], "MIT"))
    assert [r["link_tier"] for r in out] == ["L4", "L4"]
    assert len({r["journey_id"] for r in out}) == 2
    assert out[1]["l3_tag"] == "MIT_SAME_DATE_NO_INDICATOR"


def test_mit_same_date_repeated_declines_without_indicator_stay_separate_episodes():
    out = run(seq([("D", 0), ("D", 30)], "MIT"))
    assert sum(r["adjusted_decline_count"] for r in out) == 2
    assert not any(r["duplicate_decline_flag"] for r in out)


def test_mit_same_date_with_indicator_still_links():
    out = run(seq([("D", 0), ("A", 60)], "MIT"), mit_ind=True)
    assert [r["link_tier"] for r in out] == ["L4", "L2"]


def test_mit_rule_also_applies_to_solution_a():
    out = run(seq([("D", 0), ("D", 5)], "MIT"), solution="A")
    assert out[1]["link_tier"] == "L4"


# ---- Fix 2: NULL sort key refused with a clear error (was a TypeError on the first tie) ----
@pytest.mark.parametrize("field", ["sort_id", "event_ts"])
def test_null_sort_key_is_refused_clearly(field):
    rows = seq([("D", 0), ("D", 0)], "CP")
    rows[0][field] = None
    with pytest.raises(ValueError, match="link-blocked upstream"):
        run(rows)


# ---- Fix 3: window limits are validated strictly ----
def _windows(**override):
    w = {ch: {"W_GAP_S": 900, "W_SPAN_S": 3600, "N_MAX": 3} for ch in CH}
    w.update(override)
    return w


def test_typo_channel_name_refused():
    with pytest.raises(ValueError, match="unknown channels"):
        make_limits(_windows(CNP_ECOMM={"W_GAP_S": 1, "W_SPAN_S": 1, "N_MAX": 1}))


def test_wrong_limit_key_names_refused():
    with pytest.raises(ValueError, match="exactly the keys"):
        make_limits(_windows(CP={"W_GAP": 900, "W_SPAN": 3600, "N_MAX": 3}))


@pytest.mark.parametrize("bad", ["REPLACE_ME", True, None, 0, -5])
def test_placeholder_bool_or_non_positive_limit_refused(bad):
    with pytest.raises(ValueError, match="positive number"):
        make_limits(_windows(CP={"W_GAP_S": bad, "W_SPAN_S": 3600, "N_MAX": 3}))


def test_fractional_n_max_refused():
    with pytest.raises(ValueError, match="whole number"):
        make_limits(_windows(CP={"W_GAP_S": 900, "W_SPAN_S": 3600, "N_MAX": 2.5}))


# ---- Fix 4: the committed template matches what the code reads ----
TEMPLATE = json.loads((REPO / "config" / "phase2.example.json").read_text())


def test_template_window_blocks_use_the_keys_make_limits_reads():
    for ch in CH:
        assert set(TEMPLATE["WINDOWS"][ch]) == set(LIMIT_KEYS)


def test_template_lists_every_required_key_and_holdout_is_one_sql_string():
    assert set(AC.REQUIRED) <= set(TEMPLATE)
    assert isinstance(TEMPLATE["HOLDOUT_SQL"], str)


def test_template_is_refused_until_filled():
    problems = " ".join(AC.validate_config(TEMPLATE))
    for k in ("SOURCE_TABLE", "WINDOWS", "EVENT_TIMEZONE", "REPORT_DATE_COL", "HOLDOUT_SQL"):
        assert k in problems


# ---- Fix 5: config validation (timezone and report date now required) ----
def good_config():
    return {
        "SOURCE_TABLE": "cat.sch.tbl", "SCOPE_FILTER_SQL": "x = 1", "EXPECTED_ROWS": 10, "SCOPE_START": "2025-01-01",
        "SCOPE_END": "2025-01-31", "SOLUTION": "B", "EVENT_TS_COL": "T", "EVENT_TIMEZONE": "Etc/UTC",
        "REPORT_DATE_COL": "D", "CLOCK_VALIDATED": False, "CLOCK_REALTIME_SQL": "true",
        "OUTCOME_CASE_SQL": "'UNKNOWN'", "LIFECYCLE_CASE_SQL": "'OPEN'", "CHANNEL_CASE_SQL": "'CP'",
        "MERCHANT_KEY_SQL": "m", "HOLDOUT_SQL": "NULL", "NSF_SQL": "false", "NO_LINK_MCC": [],
        "NO_LINK_CHANNELS": [], "WINDOWS": _windows(), "MIT_RESUBMISSION_INDICATOR": False,
        "MIT_CYCLE_MIN_GAP_S": 25 * 86400, "H_RECOVERY_S": 60,
        "UNKNOWN_MAX_SHARE": 0.01, "OVERSIZED_KEY_ROWS": 100, "HOLDOUTS_RESOLVED": False, "WRITE_ENABLED": False,
        "OUTPUT_SCHEMA": "cat.sch",
    }


def test_valid_config_has_no_problems():
    assert AC.validate_config(good_config()) == []


@pytest.mark.parametrize("key", ["EVENT_TIMEZONE", "REPORT_DATE_COL"])
def test_timezone_and_report_date_are_required(key):
    cfg = good_config(); del cfg[key]
    assert any(p.startswith(key) for p in AC.validate_config(cfg))


def test_bool_is_not_accepted_as_integer_and_nested_placeholder_is_caught():
    cfg = good_config(); cfg["EXPECTED_ROWS"] = True
    cfg["WINDOWS"]["MIT"]["W_SPAN_S"] = "REPLACE_ME"
    problems = " ".join(AC.validate_config(cfg))
    assert "EXPECTED_ROWS" in problems and "WINDOWS" in problems


def test_solution_must_be_a_or_b():
    cfg = good_config(); cfg["SOLUTION"] = "C"
    assert any("SOLUTION" in p for p in AC.validate_config(cfg))


# ---- Fix 6: decimal conversion neither rounds nor overflows (brief 15.9) ----
@pytest.mark.parametrize("src,ok", [
    ("decimal(18,7)", True), ("decimal(38,7)", True), ("decimal(31,0)", True), ("decimal(12,2)", True),
    ("decimal(20,8)", False),   # would round the 8th decimal
    ("decimal(38,2)", False),   # 36 integer digits do not fit in decimal(38,7)
    ("decimal(32,0)", False),
])
def test_decimal_cast_lossless_rule(src, ok):
    assert AC.decimal_cast_is_lossless(src, 38, 7) is ok


def test_lossless_cast_keeps_extreme_values_exact():
    # the largest decimal(31,0) and the finest decimal(38,7) values survive a 38-digit, 7-place quantize
    ctx = Context(prec=38)
    for v in (Decimal("9" * 31), Decimal("0.0000001"), Decimal("12345678901234567890123.4567891")):
        assert ctx.quantize(v, Decimal("1e-7")) == v


def test_non_decimal_type_refused():
    with pytest.raises(ValueError):
        AC.decimal_cast_is_lossless("double", 38, 7)


# ---- Fix 7: run_id = hash(params + input snapshot + code version), deterministic ----
def test_run_id_deterministic_and_order_independent():
    a = good_config(); b = dict(reversed(list(a.items())))
    assert AC.make_run_id(a, "v1", "c", "7") == AC.make_run_id(b, "v1", "c", "7")


@pytest.mark.parametrize("change", ["code", "input", "config"])
def test_run_id_changes_with_code_input_or_config(change):
    base = AC.make_run_id(good_config(), "v1", "c", "7")
    cfg = good_config()
    if change == "config":
        cfg["SCOPE_END"] = "2025-02-28"
    other = AC.make_run_id(cfg, "v1", "c2" if change == "code" else "c", "8" if change == "input" else "7")
    assert other != base


def test_code_digest_changes_with_file_content():
    assert AC.code_digest([b"a", b"b"]) != AC.code_digest([b"a", b"c"])


# ---- Fix 8: raw card and account numbers are never written ----
def test_output_columns_drop_card_and_account_case_insensitively():
    cols = ["ID", "card_number", "ACCOUNT_NUMBER", "match_key", "CUSTOMER_NAME"]
    assert AC.output_columns(cols) == ["ID", "match_key", "CUSTOMER_NAME"]
    assert AC.output_columns(cols, ["customer_name"]) == ["ID", "match_key"]
