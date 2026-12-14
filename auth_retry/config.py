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
    "MIT_RESUBMISSION_INDICATOR": bool, "H_RECOVERY_S": int, "UNKNOWN_MAX_SHARE": float,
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
