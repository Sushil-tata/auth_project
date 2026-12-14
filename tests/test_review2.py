"""Tests for the phase2-review-2 changes (#11, #12, #13, #15-#18). Limits and secrets are synthetic test values."""
import hashlib
import hmac
import json
import sqlite3
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from auth_retry import config as AC
from auth_retry.state_machine import link_key, make_limits

REPO = Path(__file__).resolve().parents[1]
DAY = 86400
LIM = make_limits({
    "CP": {"W_GAP_S": 900, "W_SPAN_S": 3600, "N_MAX": 3},
    "CNP_ECOM": {"W_GAP_S": 6 * 3600, "W_SPAN_S": 48 * 3600, "N_MAX": 5},
    "CNP_MOTO": {"W_GAP_S": 6 * 3600, "W_SPAN_S": 48 * 3600, "N_MAX": 5},
    "MIT": {"W_GAP_S": 40 * DAY, "W_SPAN_S": 60 * DAY, "N_MAX": 5},
})
CYCLE = 25 * DAY
T0 = datetime(2025, 8, 15, 10, 0, 0)


def seq(spec, channel, unit_minutes=1):
    rows = []
    for i, (o, m) in enumerate(spec):
        ts = T0 + timedelta(minutes=m * unit_minutes)
        rows.append(dict(attempt_id=f"a{i}", sort_id=i, event_ts=ts, event_date=ts.date(),
                         outcome={"D": "DECLINED", "A": "APPROVED"}[o], channel=channel))
    return rows


def run(rows, inclusive=False, clock_validated=True, mit_ind=False):
    return link_key(rows, LIM, solution="B", clock_validated=clock_validated, mit_resubmission_indicator=mit_ind,
                    mit_cycle_min_gap_s=CYCLE, inclusive=inclusive)


def eaar(out):
    a = sum(r["approval_count"] for r in out)
    e = sum(r["adjusted_decline_count"] for r in out)
    return a / (a + e)


# ---- #11 inclusive EAAR: merges only the L3-tagged pairs ----
def test_inclusive_merges_mit_same_date_without_indicator_as_l3():
    rows = seq([("D", 0), ("D", 30), ("A", 60)], "MIT")
    strict, incl = run(rows), run(rows, inclusive=True)
    assert len({r["journey_id"] for r in strict}) == 3
    assert len({r["journey_id"] for r in incl}) == 1
    assert [r["link_tier"] for r in incl] == ["L4", "L3", "L3"]
    assert eaar(incl) > eaar(strict)


def test_inclusive_merges_cnp_cross_date_when_clock_unvalidated():
    start = datetime(2025, 8, 15, 23, 50)
    rows = [dict(attempt_id=f"a{i}", sort_id=i, event_ts=start + timedelta(minutes=m),
                 event_date=(start + timedelta(minutes=m)).date(), outcome=o, channel="CNP_ECOM")
            for i, (o, m) in enumerate([("DECLINED", 0), ("APPROVED", 20)])]
    assert len({r["journey_id"] for r in run(rows, clock_validated=False)}) == 2
    incl = run(rows, clock_validated=False, inclusive=True)
    assert len({r["journey_id"] for r in incl}) == 1 and incl[1]["link_tier"] == "L3"


@pytest.mark.parametrize("rows", [
    seq([("D", 0), ("D", 20)], "CP"),                                   # gap exceeded: not a tag
    seq([("D", 0), ("D", 30 * 24 * 60)], "MIT"),                        # next billing cycle: not a tag
])
def test_inclusive_does_not_merge_untagged_breaks(rows):
    assert run(rows, inclusive=True) == run(rows)


def test_inclusive_keeps_the_reconciliation_identity():
    out = run(seq([("D", 0), ("D", 5), ("A", 10), ("D", 15)], "MIT"), inclusive=True)
    d = sum(1 for r in out if r["decline_episode_id"])
    assert d == sum(r["adjusted_decline_count"] for r in out) + sum(r["duplicate_decline_flag"] for r in out)


# ---- #12 oversized keys are link-blocked; boundary is "more than OVERSIZED_KEY_ROWS" ----
def _sqlite_case(rules, rows, columns):
    con = sqlite3.connect(":memory:")
    con.execute(f"CREATE TABLE t ({', '.join(columns)})")
    con.executemany(f"INSERT INTO t VALUES ({', '.join('?' * len(columns))})", rows)
    return [r[0] for r in con.execute(f"SELECT {AC.case_sql(rules)} FROM t").fetchall()]


def test_oversized_rule_boundary():
    got = _sqlite_case(AC.oversized_rule(100), [(99,), (100,), (101,)], ["key_rows"])
    assert got == [None, None, "oversized_key"]


@pytest.mark.parametrize("bad", [0, -1, True, 10.5, "100"])
def test_oversized_limit_must_be_positive_int(bad):
    with pytest.raises(ValueError):
        AC.oversized_rule(bad)


# ---- #15 MIT billing cycle: never a retry, not even an L3 tag ----
def test_mit_next_cycle_starts_new_episode_even_with_indicator():
    out = run(seq([("D", 0), ("D", 30 * 24 * 60)], "MIT"), mit_ind=True)
    assert out[1]["link_reason"] == "MIT_NEXT_CYCLE" and out[1]["l3_tag"] is None
    assert sum(r["adjusted_decline_count"] for r in out) == 2


def test_mit_within_cycle_with_indicator_links():
    out = run(seq([("D", 0), ("A", 2 * 24 * 60)], "MIT"), mit_ind=True)
    assert out[1]["link_tier"] == "L2"


@pytest.mark.parametrize("bad", [None, 0, True, "REPLACE_ME"])
def test_cycle_gap_required(bad):
    with pytest.raises(ValueError, match="mit_cycle_min_gap_s"):
        link_key(seq([("D", 0)], "MIT"), LIM, solution="B", clock_validated=True,
                 mit_resubmission_indicator=False, mit_cycle_min_gap_s=bad)


# ---- #16 NULL currency blocks linking; #17 NULL amount has its own reason (SQL run in SQLite) ----
LB_COLS = ["clock_realtime", "sort_id", "CARD_NUMBER", "SOURCE_CURRENCY", "merchant_key", "merchant_key_quality",
           "channel_class", "MERCHANT_CATEGORY_CODE"]


def test_link_block_null_currency_and_priority():
    ok = (1, 1, "c", "X", "m", "FULL", "CP", "1111")
    rows = [ok, (1, 1, "c", None, "m", "FULL", "CP", "1111"),       # no currency
            (1, 1, None, None, "m", "FULL", "CP", "1111"),         # card checked before currency
            (1, 1, "c", "X", "m", "FULL", "IPP", "1111"),          # channel not linked
            (1, 1, "c", "X", "m", "FULL", "CP", "9999"),           # no-link MCC
            (0, 1, "c", "X", "m", "FULL", "CP", "1111")]           # batch clock first
    got = _sqlite_case(AC.link_block_rules(["IPP"], ["9999"]), rows, LB_COLS)
    assert got == [None, "no_currency", "no_card", "channel_not_linked", "no_link_mcc", "clock_not_realtime"]


def test_link_block_lists_may_be_empty_and_values_are_quoted():
    rules = AC.link_block_rules([], ["O'X"])
    assert not any("channel_class" in c for c, _ in rules)
    got = _sqlite_case(rules, [(1, 1, "c", "X", "m", "FULL", "CP", "O'X")], LB_COLS)
    assert got == ["no_link_mcc"]


def test_exclusion_null_amount_is_no_amount_not_zero_or_negative():
    cols = ["holdout", "decision_outcome", "SOURCE_CURRENCY_AMOUNT_dec", "event_ts"]
    rows = [(None, "DECLINED", None, "t"), (None, "DECLINED", 0, "t"), (None, "DECLINED", -5, "t"),
            ("A", "DECLINED", None, "t"), (None, "UNKNOWN", 10, "t"), (None, "APPROVED", 10, None),
            (None, "APPROVED", 10, "t")]
    got = _sqlite_case(AC.EXCLUSION_RULES, rows, cols)
    assert got == ["no_amount", "zero_or_negative_amount", "zero_or_negative_amount", "holdout_A",
                   "unknown_outcome", "no_event_ts", None]


# ---- #18 outcome-mapping coverage ----
def test_coverage_rows_shares_and_order():
    rows = AC.coverage_rows({"UNKNOWN": 1, "APPROVED": 7, "DECLINED": 2})
    assert [r["decision_outcome"] for r in rows] == ["APPROVED", "DECLINED", "UNKNOWN"]
    assert abs(sum(r["share"] for r in rows) - 1) < 1e-12 and rows[2]["share"] == 0.1


def test_coverage_rows_empty():
    assert AC.coverage_rows({}) == []


# ---- #13 keyed hash: the two-sha2 SQL construction equals HMAC-SHA256 ----
def _simulate_sql_hmac(payload: str, ipad_hex: str, opad_hex: str) -> str:
    inner = hashlib.sha256(bytes.fromhex(ipad_hex) + payload.encode("utf-8")).hexdigest()
    return hashlib.sha256(bytes.fromhex(opad_hex) + bytes.fromhex(inner)).hexdigest()


@pytest.mark.parametrize("secret", [b"k", b"test-secret-not-real", b"x" * 64, b"y" * 200])
def test_keyed_hash_construction_equals_hmac_sha256(secret):
    payload = "card|merchant|10.0000000|XXX|CP"
    ipad, opad = AC.hmac_pads(secret)
    assert _simulate_sql_hmac(payload, ipad, opad) == hmac.new(secret, payload.encode(), hashlib.sha256).hexdigest()


def test_keyed_hash_sql_shape_and_secret_not_embedded():
    secret = b"test-secret-not-real"
    ipad, opad = AC.hmac_pads(secret)
    sql = AC.keyed_hash_sql("payload_col", ipad, opad)
    assert sql.count("sha2(") == 2 and ipad in sql and opad in sql
    assert secret.decode() not in sql and secret.hex() not in sql


def test_empty_secret_refused():
    with pytest.raises(ValueError):
        AC.hmac_pads(b"")


def test_secret_key_name_required_when_scope_set():
    cfg = {"KEY_HASH_SECRET_SCOPE": "scope"}
    assert any(p.startswith("KEY_HASH_SECRET_KEY") for p in AC.validate_config(cfg))
    cfg["KEY_HASH_SECRET_KEY"] = "key"
    assert not any(p.startswith("KEY_HASH") for p in AC.validate_config(cfg))


def test_template_leaves_keyed_hash_off_and_requires_cycle_gap():
    tpl = json.loads((REPO / "config" / "phase2.example.json").read_text())
    assert tpl["KEY_HASH_SECRET_SCOPE"] is None
    assert not any(p.startswith("KEY_HASH") for p in AC.validate_config(tpl))
    assert any(p.startswith("MIT_CYCLE_MIN_GAP_S") for p in AC.validate_config(tpl))
