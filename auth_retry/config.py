"""Config validation, run identity and output guards for the Phase 2 engine.

Pure Python (no Spark), so it is unit-tested locally. Contains no deployment values: every business setting
comes from the private config file named in the notebook widget.
"""
from __future__ import annotations

import hashlib
import json
import re
from typing import Dict, Iterable, List, Optional

# Required config keys and their JSON types. No defaults: a missing or placeholder value stops the run.
REQUIRED: Dict[str, type] = {
    "SOURCE_TABLE": str, "SCOPE_FILTER_SQL": str, "EXPECTED_ROWS": int, "SCOPE_START": str, "SCOPE_END": str,
    "SOLUTION": str, "EVENT_TS_COL": str, "EVENT_TIMEZONE": str, "REPORT_DATE_COL": str,
    "CLOCK_VALIDATED": bool, "CLOCK_REALTIME_SQL": str,
    "OUTCOME_CASE_SQL": str, "LIFECYCLE_CASE_SQL": str, "CHANNEL_CASE_SQL": str, "MERCHANT_KEY_SQL": str,
    "HOLDOUT_SQL": str, "NSF_SQL": str, "NO_LINK_MCC": list, "NO_LINK_CHANNELS": list, "WINDOWS": dict,
    "MIT_RESUBMISSION_INDICATOR": bool, "MIT_CYCLE_MIN_GAP_S": int, "H_RECOVERY_S": int,
    "UNKNOWN_MAX_SHARE": float,
    "OVERSIZED_KEY_ROWS": int, "HOLDOUTS_RESOLVED": bool, "WRITE_ENABLED": bool, "OUTPUT_SCHEMA": str,
}
PLACEHOLDER = "REPLACE_ME"


def _type_ok(v, typ) -> bool:
    if isinstance(v, bool):
        return typ is bool
    if typ is float:
        return isinstance(v, (int, float))
    return isinstance(v, typ)


def validate_config(cfg: dict) -> List[str]:
    """Return a list of problems; empty means the config is usable. Never fills anything in."""
    problems = []
    for k, typ in REQUIRED.items():
        v = cfg.get(k)
        if v is None or not _type_ok(v, typ):
            problems.append(f"{k} (expected {typ.__name__}, got {v!r})")
        elif PLACEHOLDER in json.dumps(v) or (isinstance(v, str) and not v.strip()):
            problems.append(f"{k} (placeholder or empty)")
    if cfg.get("SOLUTION") not in (None, "A", "B") and "SOLUTION" not in " ".join(problems):
        problems.append("SOLUTION (must be 'A' or 'B')")
    # Optional keyed hash for match keys: if the secret scope is named, the key name must be too
    scope = cfg.get("KEY_HASH_SECRET_SCOPE")
    if scope is not None:
        for k in ("KEY_HASH_SECRET_SCOPE", "KEY_HASH_SECRET_KEY"):
            v = cfg.get(k)
            if not isinstance(v, str) or not v.strip() or PLACEHOLDER in v:
                problems.append(f"{k} (required when KEY_HASH_SECRET_SCOPE is set; got {v!r})")
    return problems


_DECIMAL = re.compile(r"^decimal\((\d+),\s*(\d+)\)$")


def decimal_cast_is_lossless(source_type: str, precision: int, scale: int) -> bool:
    """True when casting a column of Spark type `source_type` to decimal(precision, scale) can neither round
    (source scale larger than target scale) nor overflow (more integer digits than the target holds)."""
    m = _DECIMAL.match(source_type.strip().lower())
    if not m:
        raise ValueError(f"not a decimal type: {source_type!r}")
    p, s = int(m.group(1)), int(m.group(2))
    return s <= scale and (p - s) <= (precision - scale)


def code_digest(sources: Iterable[bytes]) -> str:
    """Digest of the code that produced a run (the bytes of each source file, in a fixed order)."""
    h = hashlib.sha256()
    for b in sources:
        h.update(hashlib.sha256(b).digest())
    return h.hexdigest()


def make_run_id(cfg: dict, engine_version: str, code_hash: str, input_version: Optional[str]) -> str:
    """run_id = hash(parameters + input snapshot + code version) (brief 15.11). No wall clock.
    input_version is e.g. the source Delta table version; None when unknown (the config's snapshot filter
    still identifies the extract)."""
    payload = json.dumps({"cfg": cfg, "engine": engine_version, "code": code_hash, "input": input_version},
                         sort_keys=True, default=str)
    return hashlib.sha256(payload.encode()).hexdigest()[:16]


# Columns that must never be written or displayed: raw card and account identifiers.
SENSITIVE_COLUMNS = frozenset({"CARD_NUMBER", "ACCOUNT_NUMBER"})


def output_columns(columns: Iterable[str], extra_sensitive: Iterable[str] = ()) -> List[str]:
    """Columns safe to write: everything except sensitive ones (case-insensitive)."""
    banned = {c.upper() for c in SENSITIVE_COLUMNS} | {c.upper() for c in extra_sensitive}
    return [c for c in columns if c.upper() not in banned]


# ---------------------------------------------------------------------------------------------------------
# Exclusion and link-block rules as SQL, in priority order (first match wins). Kept here, not inline in the
# notebook, so the exact SQL is tested locally (tests run it in SQLite; it is plain ANSI SQL).
# ---------------------------------------------------------------------------------------------------------
def sql_literal(v) -> str:
    return "'" + str(v).replace("'", "''") + "'"


def case_sql(rules) -> str:
    """rules: [(condition_sql, value_sql), ...] -> CASE WHEN ... END (NULL when nothing matches)."""
    if not rules:
        return "CAST(NULL AS STRING)"
    return "CASE " + " ".join(f"WHEN {c} THEN {v}" for c, v in rules) + " END"


EXCLUSION_RULES = [
    ("holdout IS NOT NULL", "'holdout_' || holdout"),
    ("decision_outcome = 'NOT_A_DECISION'", "'not_a_decision'"),
    ("decision_outcome = 'UNKNOWN'", "'unknown_outcome'"),
    ("SOURCE_CURRENCY_AMOUNT_dec IS NULL", "'no_amount'"),
    ("SOURCE_CURRENCY_AMOUNT_dec <= 0", "'zero_or_negative_amount'"),
    ("event_ts IS NULL", "'no_event_ts'"),
]


def link_block_rules(no_link_channels, no_link_mcc):
    """Reasons an eligible row is not linked (evaluated only when exclusion_reason is NULL)."""
    rules = [
        ("NOT clock_realtime", "'clock_not_realtime'"),
        ("sort_id IS NULL", "'no_numeric_id'"),
        ("CARD_NUMBER IS NULL", "'no_card'"),
        ("SOURCE_CURRENCY IS NULL", "'no_currency'"),
        ("merchant_key IS NULL", "'no_merchant'"),
        ("merchant_key_quality <> 'FULL'", "'merchant_descriptor_only'"),
    ]
    if no_link_channels:
        rules.append((f"channel_class IN ({', '.join(map(sql_literal, no_link_channels))})", "'channel_not_linked'"))
    if no_link_mcc:
        rules.append((f"MERCHANT_CATEGORY_CODE IN ({', '.join(map(sql_literal, no_link_mcc))})", "'no_link_mcc'"))
    return rules


def oversized_rule(max_rows: int):
    """A match key with more than max_rows attempts is link-blocked (brief 15.12), never linked silently."""
    if isinstance(max_rows, bool) or not isinstance(max_rows, int) or max_rows <= 0:
        raise ValueError(f"OVERSIZED_KEY_ROWS must be a positive integer, got {max_rows!r}")
    return [(f"key_rows > {max_rows}", "'oversized_key'")]


# ---------------------------------------------------------------------------------------------------------
# Keyed match-key hash: HMAC-SHA256 built from two sha2() calls, so it runs as plain Spark SQL.
#   inner = sha2(unhex(ipad) || payload_bytes, 256);  hmac = sha2(unhex(opad) || unhex(inner), 256)
# The pads are derived from the secret and are as sensitive as the secret itself.
# ---------------------------------------------------------------------------------------------------------
_BLOCK = 64


def hmac_pads(secret: bytes):
    if not secret:
        raise ValueError("empty key-hash secret")
    key = hashlib.sha256(secret).digest() if len(secret) > _BLOCK else secret
    key = key.ljust(_BLOCK, b"\x00")
    return bytes(b ^ 0x36 for b in key).hex(), bytes(b ^ 0x5C for b in key).hex()


def keyed_hash_sql(payload_sql: str, ipad_hex: str, opad_hex: str) -> str:
    inner = f"sha2(concat(unhex('{ipad_hex}'), encode({payload_sql}, 'UTF-8')), 256)"
    return f"sha2(concat(unhex('{opad_hex}'), unhex({inner})), 256)"


def coverage_rows(counts: Dict[str, int]):
    """Outcome-mapping coverage (brief 15.3): rows and share per mapped outcome, largest first."""
    total = sum(counts.values())
    return [{"decision_outcome": k, "rows": v, "share": (v / total) if total else None}
            for k, v in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))]
