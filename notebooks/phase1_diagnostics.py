# Databricks notebook source
# MAGIC %md
# MAGIC # Auth retry consolidation: Phase 1 diagnostics
# MAGIC
# MAGIC **Read-only.** This notebook only runs `SELECT`s against the source table. It creates no tables and writes no files.
# MAGIC Every output is an **aggregate**. No card number, account number or other cardholder value is ever displayed:
# MAGIC `emit()` refuses any result that carries such a column.
# MAGIC
# MAGIC | Cell | Diagnostic (brief §12, Phase 1) |
# MAGIC |---|---|
# MAGIC | D0 | Scope, row-count reconciliation, schema, fill rates, value *shape* patterns, timestamp parse rates |
# MAGIC | D0e | `TRANSACTION_DATE`: exists?, type, fill, date agreement with `DATE_AND_TIME` and the three clocks by `DOMESTIC_YN`, scope crossings. Reports and continues if absent |
# MAGIC | D1 | Clock tests: midnight/whole-minute shares, hour and second histograms, pairwise offsets by country, rows per exact second, STAN monotonicity (acq + terminal + local date, wraps separate), reversal-before-parent, ties |
# MAGIC | D2 | Outcome profile: status × response × auth type × txn type, lifecycle-field presence |
# MAGIC | D3 | Ingestion-copy test, three key variants side by side (CREATED second, DATE_TIME_STAMP second, date only) |
# MAGIC | D4 | Reference reuse (STAN, RRN, TRANSACTION_REFERENCE_*), each with its exact key, split by lifecycle fields populated vs not |
# MAGIC | D5 | Channel indicator combinations |
# MAGIC | D6 | Merchant identity: descriptors per ID, IDs per descriptor, shared terminals |
# MAGIC | P1-L0..L7 | Lifecycle evidence (brief §16.6), all POTENTIAL: lifecycle representation, schema and reference-format search by card scheme, parent coverage, orphans by window position, chronology, amounts, attributes by outcome. P1-L3, L4, L5(a), L6 report SKIPPED until `LIFECYCLE_MSG_SQL` and `PARENT_CANDIDATE_SQL` are approved |
# MAGIC | D7 | Gap curves after decline vs after approval. **Gated:** this cell raises until the clock, outcome crosswalk, channel map and merchant key are approved |
# MAGIC | BUNDLE | Prints every result as CSV text so you can paste it back in one block |
# MAGIC
# MAGIC Run D0 to D6 first and paste the BUNDLE output. D7 runs in a second round, after you approve the mappings.

# COMMAND ----------

# =========================== PARAMETERS ===========================
# Deployment-specific scope is NOT stored in this notebook. It is read from a local JSON file that is never committed
# (template: config/scope.example.json). Every key is required: a missing file, a missing key or a leftover
# REPLACE_ME placeholder stops the notebook. There are no defaults.
#   SOURCE_TABLE      catalog.schema.table of the authorization log
#   SCOPE_FILTER_SQL  ONE filter carrying both the snapshot and the date window (attribution month ± buffers)
#   EXPECTED_ROWS     row count of the agreed extract; D0 prints the actual count and stops if it differs
#   SCOPE_START/END   attribution month, inclusive, YYYY-MM-DD; buffer rows are used for linking only
#
# The config path is a notebook WIDGET (top of the notebook), so the code is never edited in Databricks.
# Enter the full workspace path of your filled-in JSON, e.g. /Workspace/Users/<you>/auth_retry/scope.local.json
SCOPE_CONFIG_KEYS = ("SOURCE_TABLE", "SCOPE_FILTER_SQL", "EXPECTED_ROWS", "SCOPE_START", "SCOPE_END")
dbutils.widgets.text("SCOPE_CONFIG_PATH", "", "Scope config JSON (full workspace path)")
SCOPE_CONFIG_PATH = dbutils.widgets.get("SCOPE_CONFIG_PATH").strip()

import json, os, datetime as _dt
if not SCOPE_CONFIG_PATH:
    raise FileNotFoundError(
        "STOP: scope config not found: the SCOPE_CONFIG_PATH widget is empty. Copy config/scope.example.json, fill in "
        "every value, save it in your workspace, and enter its full path (/Workspace/...) in the widget.")
if not os.path.isfile(SCOPE_CONFIG_PATH):
    raise FileNotFoundError(
        f"STOP: scope config not found at {SCOPE_CONFIG_PATH!r} (cwd={os.getcwd()!r}). Enter the full workspace path "
        "(/Workspace/...) of the filled-in JSON in the SCOPE_CONFIG_PATH widget.")
with open(SCOPE_CONFIG_PATH) as _fh:
    _scope_cfg = json.load(_fh)
_bad = [k for k in SCOPE_CONFIG_KEYS
        if _scope_cfg.get(k) in (None, "") or "REPLACE_ME" in str(_scope_cfg.get(k))]
if _bad:
    raise ValueError(f"STOP: scope config {SCOPE_CONFIG_PATH!r} is missing or still has placeholders for: {_bad}")
SOURCE_TABLE = str(_scope_cfg["SOURCE_TABLE"])
SCOPE_FILTER_SQL = str(_scope_cfg["SCOPE_FILTER_SQL"])
if isinstance(_scope_cfg["EXPECTED_ROWS"], bool) or not isinstance(_scope_cfg["EXPECTED_ROWS"], int) \
        or _scope_cfg["EXPECTED_ROWS"] <= 0:
    raise ValueError(f"STOP: EXPECTED_ROWS must be a positive integer, got {_scope_cfg['EXPECTED_ROWS']!r}")
EXPECTED_ROWS = _scope_cfg["EXPECTED_ROWS"]
SCOPE_START, SCOPE_END = str(_scope_cfg["SCOPE_START"]), str(_scope_cfg["SCOPE_END"])
if _dt.date.fromisoformat(SCOPE_START) > _dt.date.fromisoformat(SCOPE_END):   # also rejects non-ISO dates
    raise ValueError(f"STOP: SCOPE_START {SCOPE_START} is after SCOPE_END {SCOPE_END}")
BUFFER_DAYS = 7
ALLOW_ROWCOUNT_MISMATCH = False    # True only to explore; results are then NOT comparable with the agreed extract

# Candidate intraday clocks (short label -> column)
CLOCK_COLS = {"CREATED": "CREATED_DATETIME", "DTS": "DATE_TIME_STAMP", "LOCAL": "LOCAL_TRANSACTION_DATE_TIME"}

# Parse formats are only used when a time column is stored as STRING. D0 reports the parse rate of each format,
# so a wrong format shows up as a low parse rate rather than silently dropping rows.
STRING_TS_FORMATS = [
    "yyyy-MM-dd HH:mm:ss.SSSSSS", "yyyy-MM-dd HH:mm:ss.SSS", "yyyy-MM-dd HH:mm:ss",
    "yyyy-MM-dd'T'HH:mm:ss.SSS", "yyyy-MM-dd'T'HH:mm:ss", "yyyyMMddHHmmss", "yyyy-MM-dd",
]

# Profiling knobs. These shape the diagnostics only; none of them is a matching rule.
TOP_N = 60                          # max rows per emitted table
TOP_COUNTRIES = 15                  # countries shown individually in offset tables; others pooled as OTHER
DESCRIPTOR_PREFIX_LENS = [22, 25]   # ISO 8583 DE43 name-subfield widths (Mastercard 22, Visa 25): profiled, not chosen

# D1e STAN wrap (diagnostic definition, not a matching rule): a step from a previous STAN >= STAN_WRAP_PREV_MIN
# ("9999xx") down to a STAN <= STAN_WRAP_NEXT_MAX is a counter wrap, not an ordering violation.
# D1e also reports how wrap-like drops spread across next-STAN buckets, so the choice of STAN_WRAP_NEXT_MAX is visible.
STAN_WRAP_PREV_MIN = 999900
STAN_WRAP_NEXT_MAX = 999            # illustrative diagnostic threshold for "a low value"

# ---- Round-2 gates: read from the SAME private config file; absent = None = gated cell stays locked ----
# Deployment-specific meanings (status codes, channel labels) never live in this public notebook. Expressions marked
# "on b" are evaluated on the D0 base view: ID/code columns as trimmed strings, amounts as <COL>_dec decimals,
# timestamps as ts_<COL>, plus mid_<CLOCK> (bool) and d_date. Expressions marked "on raw" use source column names.
ROUND = int(_scope_cfg.get("ROUND", 1))                      # 1 = full profiling bundle; 2 = R + lifecycle + D7 bundle
EVENT_TS_KEY = _scope_cfg.get("EVENT_TS_KEY")                # one of CLOCK_COLS keys, e.g. "CREATED"
OUTCOME_CASE_SQL = _scope_cfg.get("OUTCOME_CASE_SQL")        # on b: total CASE -> APPROVED|PARTIAL_APPROVED|DECLINED|NOT_A_DECISION|UNKNOWN
CHANNEL_CASE_SQL = _scope_cfg.get("CHANNEL_CASE_SQL")        # on b: total CASE -> CP|CNP_ECOM|CNP_MOTO|MIT|IPP|UNKNOWN
MERCHANT_KEY_SQL = _scope_cfg.get("MERCHANT_KEY_SQL")        # on b: canonical merchant (NULL = none)
CLOCK_REALTIME_SQL = _scope_cfg.get("CLOCK_REALTIME_SQL")    # on b: TRUE where the event clock is usable intraday
HOLDOUT_SQL = _scope_cfg.get("HOLDOUT_SQL")                  # on b: label of a held-out population, NULL otherwise
_gate_bad = [k for k, v in _scope_cfg.items() if isinstance(v, str) and "REPLACE_ME" in v]
if _gate_bad:
    raise ValueError(f"STOP: scope config still has placeholders for: {_gate_bad}")
GAP_BIN_EDGES_S = [0, 1, 2, 5, 10, 20, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 14400,
                   21600, 43200, 86400, 172800, 259200, 432000, 604800]   # profiling bins (seconds), not windows

# COMMAND ----------

# =========================== SETUP ===========================
import pandas as pd
from pyspark.sql import functions as F, Window as W

FORBIDDEN_OUTPUT_COLS = {"CARD_NUMBER", "ACCOUNT_NUMBER", "card", "account", "mkey"}
RESULTS = {}   # name -> (pandas df, note, truncated)

def _require(cond, msg):
    if not cond:
        raise ValueError("STOP: " + msg)

def emit(name, df, order=None, max_rows=TOP_N, total=None, note=""):
    """Collect an aggregate result, refuse cardholder columns, display it and keep it for the BUNDLE."""
    if hasattr(df, "toPandas"):
        if order is not None:
            df = df.orderBy(*order)
        pdf = df.limit(max_rows + 1).toPandas()
    else:
        pdf = df.copy()
    bad = FORBIDDEN_OUTPUT_COLS & set(pdf.columns)
    _require(not bad, f"result '{name}' would expose {bad}")
    truncated = len(pdf) > max_rows
    pdf = pdf.head(max_rows)
    if total and "n" in pdf.columns:
        pdf["share"] = (pdf["n"] / total).round(6)
        note = (note + f" | shown rows cover {pdf['n'].sum() / total:.4%} of {total:,}").strip(" |")
    RESULTS[name] = (pdf, note, truncated)
    print(f"[{name}] {len(pdf)} rows{' (TRUNCATED)' if truncated else ''} {note}")
    try:
        display(pdf)   # Databricks
    except NameError:
        print(pdf.to_string())
    return pdf

def bundle(prefix=None, exclude=()):
    """Print emitted results as CSV text for pasting back. prefix (str or tuple) limits to names starting with it.
    If the config has BUNDLE_PATH (a /Workspace/... file path), the same text is also written there, so a long
    bundle survives the notebook's output-size limit. Aggregates only, like everything emitted."""
    lines = ["=== auth-retry Phase 1 bundle ===",
             f"table={SOURCE_TABLE} | scope: {SCOPE_FILTER_SQL} | "
             f"session_tz={spark.conf.get('spark.sql.session.timeZone')}"]
    for name, (pdf, note, truncated) in RESULTS.items():
        if (prefix and not name.startswith(prefix)) or name in exclude:
            continue
        lines.append(f"\n### {name}{' [TRUNCATED]' if truncated else ''}{(' -- ' + note) if note else ''}")
        lines.append(pdf.to_csv(index=False).strip())
    text = "\n".join(lines)
    print(text)
    path = _scope_cfg.get("BUNDLE_PATH")
    if path:
        with open(path, "w") as fh:
            fh.write(text)
        print(f"\n(bundle also written to {path})")

def sh(cond):
    """Share of rows where cond is true; NULL counts as false so every share has the same denominator."""
    return F.avg(F.coalesce(cond, F.lit(False)).cast("int"))

def nstr(c):
    v = F.trim(F.col(c).cast("string"))
    return F.when(v == "", F.lit(None)).otherwise(v)

def is_midnight(tscol):
    return F.date_format(tscol, "HH:mm:ss") == "00:00:00"

def secs(a, b):
    """a - b in seconds (double, microsecond precision); works under ANSI mode."""
    return (F.expr(f"unix_micros({a})") - F.expr(f"unix_micros({b})")) / 1e6

print("Spark session time zone:", spark.conf.get("spark.sql.session.timeZone"))
print("ANSI mode:", spark.conf.get("spark.sql.ansi.enabled", "unset"))
print("Runtime:", spark.conf.get("spark.databricks.clusterUsageTags.sparkVersion", "unknown"))

# COMMAND ----------

# =========================== D0: scope, schema, base view ===========================
ID_COLS = ["ID", "CARD_NUMBER", "ACCOUNT_NUMBER", "MERCHANT_ID", "CARD_ACCEPTOR_ID_CODE", "CARD_ACCEPTOR_TERMINAL",
           "TERMINAL_ID", "ACQUIRING_INSTITUTION_ID", "SYSTEMS_TRACE_AUDIT_NUMBER", "RETRIEVAL_REFERENCE_NUMBER",
           "TRANSACTION_REFERENCE_NUMBER", "TRANSACTION_REFERENCE_IDENTI", "REFERENCE_NUMBER"]
AMT_COLS = ["SOURCE_CURRENCY_AMOUNT", "CARDHOLDER_BILLING_AMOUNT", "AUTHORISED_AMOUNT", "ORIGINAL_TRX_AMOUNT"]
CODE_COLS = ["SOURCE_CURRENCY", "MERCHANT_CATEGORY_CODE", "CARD_ACCEPTOR_NAMELOCATION", "COUNTRY_CODE", "DOMESTIC_YN",
             "AUTHORISATION_STATUS", "RESPONSE_CODE", "REJECT_REASON_CODE", "TYPE_OF_AUTHORISATION", "TRANSACTION_TYPE",
             "ADVICE_REASON_CODE", "CARD_PRESENT_FLAG", "POS_ENTRY_MODE", "ISO_POS_ENTRY_MODE", "ELECTRONIC_COMMERCE_IND",
             "FLAG_3DSECURE", "CONTACTLESS", "PAYMENT_SERVICE_INDICATOR", "POS_CONDITION_CODE", "DB_VERSION"]
TIME_COLS = ["DATE_AND_TIME", "CREATED_DATETIME", "DATE_TIME_STAMP", "LOCAL_TRANSACTION_DATE_TIME",
             "CANCELLATION_DATE", "AUTH_REVERSAL_DATE_TIME", "UPDATED_DATETIME", "DL_LOAD_TS"]
ALL_FIELDS = ID_COLS + AMT_COLS + CODE_COLS + TIME_COLS + ["DL_DATA_DT"]

raw = spark.table(SOURCE_TABLE)
emit("D0_table_schema", pd.DataFrame(raw.dtypes, columns=["column", "dtype"]), max_rows=1000,
     note="all columns of the source table (metadata only)")
missing = [c for c in ALL_FIELDS if c not in raw.columns]
_require(not missing, f"fields named in the brief are missing from {SOURCE_TABLE}: {missing}. Not substituting; report back.")

dtypes = dict(raw.dtypes)
scoped = raw.where(F.expr(SCOPE_FILTER_SQL))

def to_ts(c):
    t = dtypes[c]
    if t.startswith("timestamp") or t == "date":
        return F.col(c).cast("timestamp")
    if t == "string":
        return F.coalesce(*[F.expr(f"try_to_timestamp(trim(`{c}`), '{f}')") for f in STRING_TS_FORMATS])
    raise ValueError(f"STOP: {c} is stored as {t}; no conversion rule has been agreed. Report the D0 pattern table.")

b = scoped.select(
    *[nstr(c).alias(c) for c in ID_COLS + CODE_COLS],
    *[nstr(c).alias(c) for c in AMT_COLS],
    *[F.expr(f"try_cast(trim(cast(`{c}` as string)) as decimal(38,6))").alias(c + "_dec") for c in AMT_COLS],
    *[to_ts(c).alias("ts_" + c) for c in TIME_COLS],
    F.expr("try_cast(SYSTEMS_TRACE_AUDIT_NUMBER as bigint)").alias("stan_num"),
    F.expr("try_cast(ID as bigint)").alias("id_num"),
    # lifecycle split for D4: raw field populated (non-empty), whether or not it parses as a timestamp
    (nstr("CANCELLATION_DATE").isNotNull() | nstr("AUTH_REVERSAL_DATE_TIME").isNotNull()).alias("has_lifecycle"),
)
b = b.withColumn("d_date", F.to_date("ts_DATE_AND_TIME"))
for k, c in CLOCK_COLS.items():
    b = b.withColumn(f"mid_{k}", is_midnight(F.col("ts_" + c)))
# Population on which the three clocks can be compared like for like
b = b.withColumn("common_clock", F.lit(True))
for k, c in CLOCK_COLS.items():
    b = b.withColumn("common_clock", F.col("common_clock") & F.col("ts_" + c).isNotNull() & ~F.col(f"mid_{k}"))

try:
    b = b.persist()
except Exception as e:   # serverless compute does not allow persist; correctness is unaffected
    print("persist not available:", type(e).__name__)

n_rows = b.count()
print(f"Scoped row count: {n_rows:,} (expected {EXPECTED_ROWS:,}; difference {n_rows - EXPECTED_ROWS:+,})")
print(f"Scope filter: {SCOPE_FILTER_SQL}")
_require(n_rows == EXPECTED_ROWS or ALLOW_ROWCOUNT_MISMATCH,
         f"row count {n_rows:,} != expected {EXPECTED_ROWS:,}. Adjust SCOPE_FILTER_SQL to the brief's extract.")
n_ids = b.select("ID").distinct().count()
n_null_id = b.where(F.col("ID").isNull()).count()
emit("D0_rowcount", pd.DataFrame([{"rows": n_rows, "expected": EXPECTED_ROWS, "distinct_ID": n_ids,
                                   "null_ID": n_null_id, "scope_filter": SCOPE_FILTER_SQL}]))

# COMMAND ----------

# D0b: fill rates (null or empty after trim) for every field the brief names, plus parsed-value failures
fill_aggs = [sh(F.col(c).isNull()).alias(c) for c in ID_COLS + CODE_COLS + AMT_COLS]
fill_aggs += [sh(F.col(c + "_dec").isNull() & F.col(c).isNotNull()).alias(c + "__unparseable_amount") for c in AMT_COLS]
fill_aggs += [sh(F.col("ts_" + c).isNull()).alias("ts_" + c + "__null_or_unparsed") for c in TIME_COLS]
fill_aggs += [sh(F.col("stan_num").isNull() & F.col("SYSTEMS_TRACE_AUDIT_NUMBER").isNotNull()).alias("STAN__non_numeric"),
              sh(F.col("id_num").isNull() & F.col("ID").isNotNull()).alias("ID__non_numeric")]
fill = b.agg(*fill_aggs).toPandas().T.reset_index()
fill.columns = ["field", "share_null_or_empty"]
emit("D0_fill_rates", fill, max_rows=200)

# D0c: value SHAPE patterns (digits -> 9, letters -> A). Shows formats without showing any value.
PATTERN_COLS = ["ID", "SYSTEMS_TRACE_AUDIT_NUMBER", "RETRIEVAL_REFERENCE_NUMBER", "TRANSACTION_REFERENCE_NUMBER",
                "TRANSACTION_REFERENCE_IDENTI", "MERCHANT_ID", "CARD_ACCEPTOR_ID_CODE", "TERMINAL_ID",
                "CARD_ACCEPTOR_TERMINAL", "ACQUIRING_INSTITUTION_ID"] + AMT_COLS
pat_src = scoped.select(
    F.explode(F.array(*[
        F.struct(F.lit(c).alias("field"),
                 F.regexp_replace(F.regexp_replace(F.coalesce(F.col(c).cast("string"), F.lit("<NULL>")), "[0-9]", "9"),
                                  "[A-Za-z]", "A").alias("pattern"))
        for c in PATTERN_COLS + TIME_COLS + ["DL_DATA_DT"]])).alias("p")).select("p.*")
pat = (pat_src.groupBy("field", "pattern").count()
       .withColumn("rk", F.row_number().over(W.partitionBy("field").orderBy(F.desc("count"))))
       .where("rk <= 8").drop("rk"))
emit("D0_value_patterns", pat, order=["field", F.desc("count")], max_rows=400,
     note="raw (untrimmed) shapes; 9=digit A=letter")

# D0d: parse rate of each format, for time columns stored as strings
str_time = [c for c in TIME_COLS if dtypes[c] == "string"]
if str_time:
    pr = scoped.agg(*[sh(F.expr(f"try_to_timestamp(trim(`{c}`), '{f}')").isNotNull()).alias(f"{c}|{f}")
                      for c in str_time for f in STRING_TS_FORMATS]).toPandas().T.reset_index()
    pr.columns = ["column|format", "parse_rate"]
    emit("D0_ts_parse_rates", pr, max_rows=200)
else:
    print("All time columns are typed (timestamp/date): no string parsing involved.")

# COMMAND ----------

# =========================== D0e: TRANSACTION_DATE check (aggregates only) ===========================
# Open question Q-16: should the scope filter use DATE_AND_TIME or TRANSACTION_DATE?
# TRANSACTION_DATE is not in the brief's field list, so it is checked here and never required: if it is absent,
# or stored as a type with no agreed conversion, this cell reports that and the notebook continues.
# Every date below is a calendar date in the Spark session time zone printed by the setup cell.
# _dt (datetime) is imported in the parameter cell.
TXN_DATE_COL = "TRANSACTION_DATE"
TXN_DATE_EXTRA_FORMATS = ["yyyyMMdd"]   # tried after STRING_TS_FORMATS, only if the column is a string

_txn_matches = [c for c in raw.columns if c.upper() == TXN_DATE_COL]
txn_col = _txn_matches[0] if _txn_matches else None
txn_dtype = dtypes.get(txn_col) if txn_col else None
_win_lo = (_dt.date.fromisoformat(SCOPE_START) - _dt.timedelta(days=BUFFER_DAYS)).isoformat()
_win_hi = (_dt.date.fromisoformat(SCOPE_END) + _dt.timedelta(days=BUFFER_DAYS)).isoformat()

if txn_col is None:
    txn_status = "absent: nothing else computed"
elif txn_dtype == "date" or txn_dtype.startswith("timestamp") or txn_dtype == "string":
    txn_status = "checked"
else:
    txn_status = f"present as {txn_dtype}: no agreed conversion, so only shape patterns are reported"
emit("D0e_txn_date_presence", pd.DataFrame([{
        "column": TXN_DATE_COL, "exists": txn_col is not None, "dtype": txn_dtype, "status": txn_status,
        "attribution_month": f"{SCOPE_START}..{SCOPE_END}",
        "derived_window": f"{_win_lo}..{_win_hi} (month +/- BUFFER_DAYS)"}]))

if txn_col is not None:
    # Value SHAPE patterns (digits -> 9, letters -> A): shows the format without showing any value
    _shape = F.regexp_replace(F.regexp_replace(F.coalesce(F.col(f"`{txn_col}`").cast("string"), F.lit("<NULL>")),
                                               "[0-9]", "9"), "[A-Za-z]", "A")
    emit("D0e_txn_date_patterns", scoped.groupBy(_shape.alias("pattern")).count(), order=[F.desc("count")],
         max_rows=8, note="raw (untrimmed) shapes; 9=digit A=letter")

if txn_status == "checked":
    if txn_dtype == "string":
        _fmts = STRING_TS_FORMATS + TXN_DATE_EXTRA_FORMATS
        _txn_ts = F.coalesce(*[F.expr(f"try_to_timestamp(trim(`{txn_col}`), '{f}')") for f in _fmts])
        _pr = scoped.agg(*[sh(F.expr(f"try_to_timestamp(trim(`{txn_col}`), '{f}')").isNotNull()).alias(f)
                           for f in _fmts]).toPandas().T.reset_index()
        _pr.columns = ["format", "parse_rate"]
        emit("D0e_txn_date_parse_rates", _pr)
    else:
        _txn_ts = F.col(f"`{txn_col}`").cast("timestamp")

    t = scoped.select(
        F.coalesce(nstr("DOMESTIC_YN"), F.lit("<NULL>")).alias("DOMESTIC_YN"),
        (F.col(f"`{txn_col}`").isNull() | (F.trim(F.col(f"`{txn_col}`").cast("string")) == "")).alias("txn_empty"),
        _txn_ts.alias("txn_ts"),
        F.to_date(to_ts("DATE_AND_TIME")).alias("d_DATE_AND_TIME"),
        *[F.to_date(to_ts(c)).alias("d_" + c) for c in CLOCK_COLS.values()],
    ).withColumn("txn_d", F.to_date("txn_ts"))

    # Type and fill, by DOMESTIC_YN
    emit("D0e_txn_date_fill",
         t.groupBy("DOMESTIC_YN").agg(
             F.count("*").alias("n"),
             sh(F.col("txn_empty")).alias("share_null_or_empty"),
             sh(~F.col("txn_empty") & F.col("txn_d").isNull()).alias("share_present_but_unparsed"),
             sh(F.col("txn_ts").isNotNull() & ~is_midnight(F.col("txn_ts"))).alias("share_with_time_of_day")),
         order=["DOMESTIC_YN"])

    # Date agreement: TRANSACTION_DATE minus each other date, in whole days, by DOMESTIC_YN
    _comps = ["DATE_AND_TIME"] + list(CLOCK_COLS.values())
    _long = t.select("DOMESTIC_YN", "txn_d", F.explode(F.array(*[
                F.struct(F.lit(c).alias("compared_with"), F.col("d_" + c).alias("other_d")) for c in _comps])).alias("x")
            ).select("DOMESTIC_YN", "txn_d", "x.*")
    _diff = F.datediff("txn_d", "other_d")
    _bucket = (F.when(F.col("txn_d").isNull() & F.col("other_d").isNull(), "both_missing")
                .when(F.col("txn_d").isNull(), "txn_date_missing")
                .when(F.col("other_d").isNull(), "other_missing")
                .when(_diff <= -2, "txn_2plus_days_earlier")
                .when(_diff == -1, "txn_1_day_earlier")
                .when(_diff == 0, "same_date")
                .when(_diff == 1, "txn_1_day_later")
                .otherwise("txn_2plus_days_later"))
    emit("D0e_txn_date_agreement",
         _long.groupBy("DOMESTIC_YN", "compared_with", _bucket.alias("txn_vs_other")).count(),
         order=["DOMESTIC_YN", "compared_with", "txn_vs_other"], max_rows=200,
         note="missing = null or unparsed; midnight clock values still count as a date")

    # Scope crossings: in or out of the attribution month and of the derived window, on each date
    def _in(col, lo, hi):
        return (F.when(F.col(col).isNull(), "missing")
                 .when(F.col(col).between(F.to_date(F.lit(lo)), F.to_date(F.lit(hi))), "in").otherwise("out"))
    emit("D0e_txn_date_scope_crossing",
         t.groupBy("DOMESTIC_YN",
                   _in("d_DATE_AND_TIME", SCOPE_START, SCOPE_END).alias("month_by_DATE_AND_TIME"),
                   _in("txn_d", SCOPE_START, SCOPE_END).alias("month_by_TRANSACTION_DATE"),
                   _in("d_DATE_AND_TIME", _win_lo, _win_hi).alias("window_by_DATE_AND_TIME"),
                   _in("txn_d", _win_lo, _win_hi).alias("window_by_TRANSACTION_DATE")).count(),
         order=["DOMESTIC_YN", "month_by_DATE_AND_TIME", "month_by_TRANSACTION_DATE",
                "window_by_DATE_AND_TIME", "window_by_TRANSACTION_DATE"], max_rows=300,
         note=("only rows already in the scoped extract: rows whose TRANSACTION_DATE is in the window but whose "
               "DATE_AND_TIME is outside it are not in the extract, so that direction is not counted here"))
else:
    print(f"D0e: {TXN_DATE_COL} {txn_status}. Continuing.")

# COMMAND ----------

# =========================== D1: clock tests ===========================
# D1a: per clock: null, midnight, whole-minute shares, range, and agreement of its date with DATE_AND_TIME's date
rows = []
for k, c in CLOCK_COLS.items():
    t = F.col("ts_" + c)
    r = b.agg(
        F.count("*").alias("n"),
        sh(t.isNull()).alias("sh_null"),
        sh(F.col(f"mid_{k}")).alias("sh_midnight"),
        sh(F.second(t) == 0).alias("sh_whole_minute"),
        sh((F.second(t) == 0) & (F.minute(t) == 0)).alias("sh_whole_hour"),
        F.min(t).cast("string").alias("min"), F.max(t).cast("string").alias("max"),
        sh(F.datediff(F.to_date(t), F.col("d_date")) == 0).alias("sh_date_eq_DATE_AND_TIME"),
        sh(F.datediff(F.to_date(t), F.col("d_date")) == -1).alias("sh_date_minus1"),
        sh(F.datediff(F.to_date(t), F.col("d_date")) == 1).alias("sh_date_plus1"),
        sh(F.abs(F.datediff(F.to_date(t), F.col("d_date"))) > 1).alias("sh_date_off_gt1"),
    ).toPandas()
    r.insert(0, "clock", k)
    rows.append(r)
emit("D1a_clock_summary", pd.concat(rows, ignore_index=True))

# D1b: hour-of-day and second-of-minute histograms (non-midnight rows). Timezone shifts and truncation show here.
for unit, fn, nb in [("hour", F.hour, 24), ("second", F.second, 60)]:
    parts = []
    for k, c in CLOCK_COLS.items():
        parts.append(b.where(F.col("ts_" + c).isNotNull() & ~F.col(f"mid_{k}"))
                      .groupBy(fn(F.col("ts_" + c)).alias(unit)).count()
                      .withColumn("clock", F.lit(k)))
    u = parts[0]
    for p in parts[1:]:
        u = u.unionByName(p)
    wide = u.toPandas().pivot(index=unit, columns="clock", values="count").fillna(0).astype("int64").reset_index()
    emit(f"D1b_{unit}_histogram", wide, max_rows=nb)

# COMMAND ----------

# D1c: pairwise offsets between clocks, by country and domestic flag, split by whether either side is midnight
top_ctry = [r[0] for r in b.groupBy("COUNTRY_CODE").count().orderBy(F.desc("count")).limit(TOP_COUNTRIES).collect()]
bc = b.withColumn("ctry", F.when(F.col("COUNTRY_CODE").isin(top_ctry), F.col("COUNTRY_CODE")).otherwise(F.lit("OTHER")))
pairs = [("CREATED", "DTS"), ("CREATED", "LOCAL"), ("DTS", "LOCAL")]
off = None
for a, z in pairs:
    p = bc.select(F.lit(f"{a}-{z}").alias("pair"), "ctry", "DOMESTIC_YN",
                  (F.col(f"mid_{a}") | F.col(f"mid_{z}")).alias("either_midnight"),
                  secs("ts_" + CLOCK_COLS[a], "ts_" + CLOCK_COLS[z]).alias("d"))
    off = p if off is None else off.unionByName(p)
dims = ["pair", "ctry", "DOMESTIC_YN", "either_midnight"]
summ = off.groupBy(*dims).agg(
    F.count("*").alias("n"), sh(F.col("d").isNull()).alias("sh_null"),
    sh(F.col("d") == 0).alias("sh_eq0"), sh(F.abs("d") <= 2).alias("sh_abs_le_2s"),
    sh(F.abs("d") <= 60).alias("sh_abs_le_60s"), sh(F.abs("d") <= 3600).alias("sh_abs_le_1h"),
    F.percentile_approx("d", [0.01, 0.1, 0.5, 0.9, 0.99], 1000).alias("pct_01_10_50_90_99_s"))
mode = (off.where(F.col("d").isNotNull())
        .groupBy(*dims, (F.round(F.col("d") / 900) * 0.25).alias("mode_offset_h")).count()
        .withColumn("rk", F.row_number().over(W.partitionBy(*dims).orderBy(F.desc("count"))))
        .where("rk = 1").select(*dims, "mode_offset_h", F.col("count").alias("n_at_mode")))
d1c = summ.join(mode, dims, "left").withColumn("pct_01_10_50_90_99_s", F.col("pct_01_10_50_90_99_s").cast("string"))
emit("D1c_pairwise_offsets", d1c, order=["pair", F.desc("n")], max_rows=200,
     note="d = first clock minus second, seconds; mode_offset_h rounded to 15 min")

# COMMAND ----------

# D1d: rows per exact second (non-midnight rows). Batch stamping shows as a heavy upper tail.
rows, tops = [], []
for k, c in CLOCK_COLS.items():
    g = (b.where(F.col("ts_" + c).isNotNull() & ~F.col(f"mid_{k}"))
          .groupBy(F.date_trunc("second", F.col("ts_" + c)).alias("sec")).count())
    r = g.agg(F.count("*").alias("n_seconds"), F.sum("count").alias("n_rows"), F.avg("count").alias("mean"),
              F.percentile_approx("count", [0.5, 0.9, 0.99, 0.999], 1000).cast("string").alias("p50_90_99_999"),
              F.max("count").alias("max")).toPandas()
    r.insert(0, "clock", k)
    rows.append(r)
    t = g.orderBy(F.desc("count")).limit(10).toPandas()
    t.insert(0, "clock", k)
    t["sec"] = t["sec"].astype(str)
    tops.append(t)
emit("D1d_rows_per_second", pd.concat(rows, ignore_index=True))
emit("D1d_top_seconds", pd.concat(tops, ignore_index=True), note="busiest seconds per clock")

# COMMAND ----------

# D1e: ordering consistency, run on TWO populations per clock:
#   common_clock : all three clocks valid and non-midnight (like-for-like comparison between clocks)
#   own_valid    : this clock valid and non-midnight (each clock judged on all of its own usable rows)
# D1e_common_clock_exclusions reports, by DOMESTIC_YN, how many rows the common filter removes and why.
# Test 1 (A-07, A-16): within ACQUIRING_INSTITUTION_ID + CARD_ACCEPTOR_TERMINAL + local date, ordered by the clock
#   (then ID), classify each STAN step: increase / equal / wrap / decrease_violation.
#   wrap = previous STAN >= STAN_WRAP_PREV_MIN and this STAN <= STAN_WRAP_NEXT_MAX (counter roll-over).
#   Wraps are reported separately (D1e_stan_wraps) and are never counted as violations.
#   local date = calendar date of LOCAL_TRANSACTION_DATE_TIME (a midnight LOCAL value still gives a valid date).
#   Rows without acquirer, terminal or local date are not testable and are counted in D1e_stan_population.
# Test 2: ID within card, ordered by the clock (is ID usable as the final tie-breaker?).
_require(STAN_WRAP_PREV_MIN is not None and STAN_WRAP_NEXT_MAX is not None, "STAN wrap thresholds not set")

# Rows removed by the common_clock filter, by domestic flag and reason (reasons overlap; one row can have several)
ex_aggs = [F.count("*").alias("rows"), F.sum(F.col("common_clock").cast("int")).alias("rows_common_clock")]
for k, c in CLOCK_COLS.items():
    ex_aggs += [F.sum(F.col("ts_" + c).isNull().cast("int")).alias(f"{k}_null_or_unparsed"),
                F.sum(F.coalesce(F.col(f"mid_{k}"), F.lit(False)).cast("int")).alias(f"{k}_midnight")]
ex = b.groupBy("DOMESTIC_YN").agg(*ex_aggs).toPandas()
ex.insert(3, "rows_excluded", ex["rows"] - ex["rows_common_clock"])
ex.insert(4, "sh_excluded", (ex["rows_excluded"] / ex["rows"]).round(6))
emit("D1e_common_clock_exclusions", ex.sort_values("rows", ascending=False))

POPULATIONS = {"common_clock": lambda k, c: F.col("common_clock"),
               "own_valid": lambda k, c: F.col("ts_" + c).isNotNull() & ~F.col(f"mid_{k}")}
bl = b.withColumn("local_date", F.to_date("ts_LOCAL_TRANSACTION_DATE_TIME"))
stan_ok = (F.col("ACQUIRING_INSTITUTION_ID").isNotNull() & F.col("CARD_ACCEPTOR_TERMINAL").isNotNull()
           & F.col("local_date").isNotNull())
stan_part = ["ACQUIRING_INSTITUTION_ID", "CARD_ACCEPTOR_TERMINAL", "local_date"]
next_bucket = (F.when(F.col("stan_num") <= 99, "a:<=99").when(F.col("stan_num") <= 999, "b:100-999")
                .when(F.col("stan_num") <= 9999, "c:1000-9999").otherwise("d:>=10000"))
d1e, wraps, pops = None, None, []
for pname, pfn in POPULATIONS.items():
    for k, c in CLOCK_COLS.items():
        pop = bl.where(pfn(k, c))
        pc = pop.agg(F.count("*").alias("rows_in_population"),
                     F.sum((~stan_ok).cast("int")).alias("rows_not_stan_testable")).toPandas()
        pc.insert(0, "clock", k)
        pc.insert(0, "population", pname)
        pops.append(pc)

        w = W.partitionBy(*stan_part).orderBy(F.col("ts_" + c), "ID")
        x = pop.where(stan_ok).withColumn("prev_stan", F.lag("stan_num").over(w))
        delta = F.col("stan_num") - F.col("prev_stan")
        wrap_like = (F.col("prev_stan") >= STAN_WRAP_PREV_MIN) & (delta < 0)
        step = (F.when(F.col("stan_num").isNull() | F.col("prev_stan").isNull(), "first_or_null")
                 .when(delta > 0, "increase").when(delta == 0, "equal")
                 .when(wrap_like & (F.col("stan_num") <= STAN_WRAP_NEXT_MAX), "wrap")
                 .otherwise("decrease_violation"))
        x = x.withColumn("stan_step", step).withColumn("wrap_like", F.coalesce(wrap_like, F.lit(False)))
        p = (x.groupBy("DOMESTIC_YN", "stan_step").count()
              .withColumn("clock", F.lit(k)).withColumn("population", F.lit(pname))
              .withColumn("test", F.lit("STAN within acq+CA_terminal+local_date")))
        wl = (x.where("wrap_like").groupBy(next_bucket.alias("next_stan_bucket"), "stan_step").count()
               .withColumn("clock", F.lit(k)).withColumn("population", F.lit(pname)))

        wid = W.partitionBy("CARD_NUMBER").orderBy(F.col("ts_" + c), "stan_num", "ID")
        did = F.col("id_num") - F.lag("id_num").over(wid)
        step2 = F.when(did.isNull(), "first_or_null").when(did > 0, "increase").when(did == 0, "equal").otherwise("decrease")
        q = (pop.where(F.col("CARD_NUMBER").isNotNull()).select("DOMESTIC_YN", step2.alias("stan_step"))
                .groupBy("DOMESTIC_YN", "stan_step").count()
                .withColumn("clock", F.lit(k)).withColumn("population", F.lit(pname))
                .withColumn("test", F.lit("ID within card")))
        d1e = p.unionByName(q) if d1e is None else d1e.unionByName(p).unionByName(q)
        wraps = wl if wraps is None else wraps.unionByName(wl)
emit("D1e_stan_population", pd.concat(pops, ignore_index=True))
emit("D1e_order_consistency", d1e, order=["test", "population", "clock", "DOMESTIC_YN", "stan_step"], max_rows=300,
     note=f"wrap = prev STAN >= {STAN_WRAP_PREV_MIN} and STAN <= {STAN_WRAP_NEXT_MAX}; not a violation")
emit("D1e_stan_wraps", wraps, order=["population", "clock", "next_stan_bucket", "stan_step"], max_rows=100,
     note=f"all drops from prev STAN >= {STAN_WRAP_PREV_MIN}, by next-STAN bucket; stan_step shows how each was classified")

# COMMAND ----------

# D1f(i): reversal / cancellation timestamps relative to each clock on the same row
bins_rev = (lambda d: F.when(d.isNull(), "no_reversal_or_clock").when(d < -86400, "a:<-1d").when(d < -1, "b:-1d..-1s")
            .when(d <= 1, "c:±1s").when(d <= 3600, "d:1s..1h").when(d <= 86400, "e:1h..1d").otherwise("f:>1d"))
u = None
for k, c in CLOCK_COLS.items():
    d = secs("ts_AUTH_REVERSAL_DATE_TIME", "ts_" + c)
    p = (b.where(F.col("ts_AUTH_REVERSAL_DATE_TIME").isNotNull())
          .groupBy("AUTHORISATION_STATUS", bins_rev(d).alias("reversal_minus_clock")).count()
          .withColumn("clock", F.lit(k)))
    u = p if u is None else u.unionByName(p)
emit("D1f_reversal_vs_clock", u, order=["clock", "AUTHORISATION_STATUS", "reversal_minus_clock"], max_rows=200)

cd = F.datediff(F.to_date("ts_CANCELLATION_DATE"), F.to_date("ts_" + CLOCK_COLS["CREATED"]))
emit("D1f_cancellation_vs_created",
     b.where(F.col("ts_CANCELLATION_DATE").isNotNull())
      .groupBy("AUTHORISATION_STATUS",
               F.when(cd.isNull(), "null").when(cd < 0, "before").when(cd == 0, "same_day")
                .when(cd <= 7, "1-7d").otherwise(">7d").alias("cancel_date_vs_created")).count(),
     order=["AUTHORISATION_STATUS", "cancel_date_vs_created"])

# D1f(ii): rows sharing card + acquirer + STAN + RRN (2..5 rows): which message signature comes first under each clock?
# A reversal-like signature appearing before its parent points to a clock (or ordering) problem.
sig = F.concat_ws("|", F.coalesce("AUTHORISATION_STATUS", F.lit("-")), F.coalesce("RESPONSE_CODE", F.lit("-")),
                  F.coalesce("TYPE_OF_AUTHORISATION", F.lit("-")), F.coalesce("TRANSACTION_TYPE", F.lit("-")),
                  F.coalesce("ADVICE_REASON_CODE", F.lit("-")),
                  F.when(F.col("ts_AUTH_REVERSAL_DATE_TIME").isNotNull(), "REV").otherwise("-"))
gk = ["CARD_NUMBER", "ACQUIRING_INSTITUTION_ID", "SYSTEMS_TRACE_AUDIT_NUMBER", "RETRIEVAL_REFERENCE_NUMBER"]
bg = (b.where(" AND ".join(f"{c} IS NOT NULL" for c in gk))
       .withColumn("gsize", F.count("*").over(W.partitionBy(*gk))).where("gsize BETWEEN 2 AND 5")
       .withColumn("sig", sig))
u = None
for k, c in CLOCK_COLS.items():
    w = W.partitionBy(*gk).orderBy(F.col("ts_" + c), "stan_num", "ID")
    p = (bg.withColumn("next_sig", F.lead("sig").over(w))
           .withColumn("tie", F.lead("ts_" + c).over(w) == F.col("ts_" + c))
           .where(F.col("next_sig").isNotNull())
           .groupBy("sig", "next_sig").agg(F.count("*").alias("n"), sh(F.col("tie")).alias("sh_tie"))
           .withColumn("clock", F.lit(k)))
    u = p if u is None else u.unionByName(p)
u = u.withColumn("rk", F.row_number().over(W.partitionBy("clock").orderBy(F.desc("n")))).where("rk <= 40").drop("rk")
emit("D1f_message_order_in_stan_rrn_groups", u, order=["clock", F.desc("n")], max_rows=150,
     note="sig = STATUS|RESPONSE|TYPE_OF_AUTH|TXN_TYPE|ADVICE_REASON|REV-flag")

# COMMAND ----------

# D1g: tie frequency (consecutive rows with identical timestamps) under each clock, non-midnight rows
rows = []
for k, c in CLOCK_COLS.items():
    base = b.where(F.col("ts_" + c).isNotNull() & ~F.col(f"mid_{k}") & F.col("CARD_NUMBER").isNotNull())
    for lvl, keys in [("card", ["CARD_NUMBER"]),
                      ("card+merchant_id+amount+ccy",
                       ["CARD_NUMBER", "MERCHANT_ID", "SOURCE_CURRENCY_AMOUNT", "SOURCE_CURRENCY"])]:
        w = W.partitionBy(*keys).orderBy(F.col("ts_" + c), "ID")
        prev = F.lag("ts_" + c).over(w)
        r = (base.select(prev.isNotNull().alias("has_prev"), (prev == F.col("ts_" + c)).alias("tie"))
                 .where("has_prev").agg(F.count("*").alias("n_consecutive_pairs"), sh(F.col("tie")).alias("sh_tie"))
                 .toPandas())
        r.insert(0, "level", lvl)
        r.insert(0, "clock", k)
        rows.append(r)
emit("D1g_ties", pd.concat(rows, ignore_index=True))

# COMMAND ----------

# =========================== D2: outcome profile ===========================
amt_eq = lambda a, z: F.col(a + "_dec") == F.col(z + "_dec")
outcome_dims = ["AUTHORISATION_STATUS", "RESPONSE_CODE", "TYPE_OF_AUTHORISATION", "TRANSACTION_TYPE"]
d2 = b.groupBy(*outcome_dims).agg(
    F.count("*").alias("n"),
    sh(F.col("ts_CANCELLATION_DATE").isNotNull()).alias("sh_cancel_date"),
    sh(F.col("ts_AUTH_REVERSAL_DATE_TIME").isNotNull()).alias("sh_reversal_ts"),
    sh(F.col("ADVICE_REASON_CODE").isNotNull()).alias("sh_advice_reason"),
    sh(F.col("REJECT_REASON_CODE").isNotNull()).alias("sh_reject_reason"),
    F.countDistinct("REJECT_REASON_CODE").alias("n_reject_reasons"),
    sh(F.col("SOURCE_CURRENCY_AMOUNT_dec") == 0).alias("sh_src_amt_zero"),
    sh(F.col("AUTHORISED_AMOUNT_dec") == 0).alias("sh_auth_amt_zero"),
    sh(F.col("AUTHORISED_AMOUNT").isNull()).alias("sh_auth_amt_null"),
    sh(amt_eq("AUTHORISED_AMOUNT", "SOURCE_CURRENCY_AMOUNT")).alias("sh_auth_eq_src"),
    sh(amt_eq("AUTHORISED_AMOUNT", "CARDHOLDER_BILLING_AMOUNT")).alias("sh_auth_eq_billing"),
    sh((F.col("AUTHORISED_AMOUNT_dec") > 0) & (F.col("AUTHORISED_AMOUNT_dec") < F.col("CARDHOLDER_BILLING_AMOUNT_dec")))
        .alias("sh_auth_lt_billing"),
    sh(F.col("ORIGINAL_TRX_AMOUNT").isNotNull()).alias("sh_original_amt"),
)
emit("D2_outcome_profile", d2, order=[F.desc("n")], max_rows=250, total=n_rows)

d2b = b.groupBy("AUTHORISATION_STATUS", "RESPONSE_CODE", "REJECT_REASON_CODE").count().withColumnRenamed("count", "n")
emit("D2_status_response_reject", d2b, order=[F.desc("n")], max_rows=250, total=n_rows)

d2c = (b.groupBy("AUTHORISATION_STATUS", "ADVICE_REASON_CODE",
                 F.col("ts_CANCELLATION_DATE").isNotNull().alias("has_cancel"),
                 F.col("ts_AUTH_REVERSAL_DATE_TIME").isNotNull().alias("has_reversal"))
        .count().withColumnRenamed("count", "n"))
emit("D2_status_lifecycle", d2c, order=[F.desc("n")], max_rows=150, total=n_rows)

# COMMAND ----------

# =========================== D3: ingestion-copy test ===========================
# Three key variants, reported side by side. Common part (exact):
#   CARD_NUMBER + SYSTEMS_TRACE_AUDIT_NUMBER + RETRIEVAL_REFERENCE_NUMBER + ACQUIRING_INSTITUTION_ID
#   + SOURCE_CURRENCY_AMOUNT (decimal) + RESPONSE_CODE
# plus a time part:
#   CREATED_second : CREATED_DATETIME truncated to the second (midnight rows not testable)
#   DTS_second     : DATE_TIME_STAMP truncated to the second (midnight rows not testable)
#   DATE_day       : to_date(DATE_AND_TIME), date only
# Rows with any key field NULL are not tested and are counted as such.
DIFF_COLS = ["AUTHORISATION_STATUS", "TYPE_OF_AUTHORISATION", "TRANSACTION_TYPE", "ADVICE_REASON_CODE",
             "REJECT_REASON_CODE", "AUTHORISED_AMOUNT", "MERCHANT_ID", "TERMINAL_ID", "POS_ENTRY_MODE",
             "DB_VERSION", "ts_DL_LOAD_TS", "ts_UPDATED_DATETIME", "ts_CANCELLATION_DATE", "ts_AUTH_REVERSAL_DATE_TIME",
             "ts_CREATED_DATETIME", "ts_DATE_TIME_STAMP"]
BASE_KEY = ["CARD_NUMBER", "SYSTEMS_TRACE_AUDIT_NUMBER", "RETRIEVAL_REFERENCE_NUMBER", "ACQUIRING_INSTITUTION_ID",
            "SOURCE_CURRENCY_AMOUNT_dec", "RESPONSE_CODE"]
VARIANTS = {
    "CREATED_second": (F.date_trunc("second", F.col("ts_" + CLOCK_COLS["CREATED"])), "NOT mid_CREATED"),
    "DTS_second": (F.date_trunc("second", F.col("ts_" + CLOCK_COLS["DTS"])), "NOT mid_DTS"),
    "DATE_day": (F.col("d_date"), None),
}
size_bin = lambda s: F.when(s == 1, "1").when(s == 2, "2").when(s == 3, "3").when(s <= 5, "4-5").otherwise("6+")
dists, diffs, testab = [], [], []
for v, (tkey, extra) in VARIANTS.items():
    key = BASE_KEY + ["tkey"]
    x = b.withColumn("tkey", tkey)
    elig = " AND ".join(f"{q} IS NOT NULL" for q in key) + (f" AND {extra}" if extra else "")
    n_test = x.where(elig).count()
    testab.append({"variant": v, "rows_testable": n_test, "rows_not_testable": n_rows - n_test})
    g = x.where(elig).groupBy(*key).agg(
        F.count("*").alias("size"),
        *[F.countDistinct(F.coalesce(F.col(q).cast("string"), F.lit("<NULL>"))).alias("nd_" + q) for q in DIFF_COLS])
    d = g.groupBy(size_bin(F.col("size")).alias("group_size")).agg(F.count("*").alias("groups"),
                                                                    F.sum("size").alias("rows")).toPandas()
    d["variant"] = v
    dists.append(d)
    dd = (g.where("size >= 2").agg(F.count("*").alias("groups_ge2"), F.sum("size").alias("rows_in_groups_ge2"),
                                   *[sh(F.col("nd_" + q) > 1).alias("sh_differs_" + q) for q in DIFF_COLS])
          .toPandas().T.reset_index())
    dd.columns = ["metric", v]
    diffs.append(dd.set_index("metric"))

emit("D3_copy_testability", pd.DataFrame(testab))
dist = pd.concat(dists, ignore_index=True).pivot_table(index="group_size", columns="variant",
                                                       values=["groups", "rows"], aggfunc="sum", fill_value=0)
dist.columns = [f"{v}|{m}" for m, v in dist.columns]
dist = dist[[f"{v}|{m}" for v in VARIANTS for m in ("groups", "rows") if f"{v}|{m}" in dist.columns]].reset_index()
emit("D3_copy_group_sizes", dist)
emit("D3_copy_group_differences", pd.concat(diffs, axis=1).reset_index(), max_rows=100,
     note="among groups of size>=2: share of groups where the column takes >1 value (NULL counted as a value)")

# COMMAND ----------

# =========================== D4: reference reuse ===========================
# For each reference field and EXACT grouping key below: group sizes, and among groups of size >=2 how often the
# group spans several cards / merchants / amounts / responses / dates, and how long it spans in time (CREATED clock).
# Every key is run on three row subsets:
#   all_rows             : every scoped row (also reports how many groups mix lifecycle and non-lifecycle rows)
#   lifecycle_populated  : rows with CANCELLATION_DATE or AUTH_REVERSAL_DATE_TIME populated
#   lifecycle_empty      : rows with neither populated
# "same_ref_diff_response" (one card, one merchant, one amount, >1 status|response) is DESCRIPTIVE ONLY. It is not an
# L1-candidate measure: reversal/advice-type messages that carry no lifecycle field cannot be excluded until the
# outcome crosswalk / message type is confirmed (OPEN_QUESTIONS Q-02, Q-03).
# K1a and K1b differ only in the date: DATE_AND_TIME's date vs the date of LOCAL_TRANSACTION_DATE_TIME (the date the
# D1e STAN-order test uses; terminals usually reset STAN by local day). Rows with no local date are NULL-key for K1b.
REF_KEYS = {
    "K1a STAN | acq + CA_terminal + DATE_AND_TIME date": ["SYSTEMS_TRACE_AUDIT_NUMBER", "ACQUIRING_INSTITUTION_ID", "CARD_ACCEPTOR_TERMINAL", "d_date"],
    "K1b STAN | acq + CA_terminal + local date": ["SYSTEMS_TRACE_AUDIT_NUMBER", "ACQUIRING_INSTITUTION_ID", "CARD_ACCEPTOR_TERMINAL", "local_date"],
    "K2 STAN | acq + date": ["SYSTEMS_TRACE_AUDIT_NUMBER", "ACQUIRING_INSTITUTION_ID", "d_date"],
    "K3 STAN | card": ["SYSTEMS_TRACE_AUDIT_NUMBER", "CARD_NUMBER"],
    "K4 RRN | global": ["RETRIEVAL_REFERENCE_NUMBER"],
    "K5 RRN | acq": ["RETRIEVAL_REFERENCE_NUMBER", "ACQUIRING_INSTITUTION_ID"],
    "K6 RRN | card": ["RETRIEVAL_REFERENCE_NUMBER", "CARD_NUMBER"],
    "K7 STAN+RRN | acq + card": ["SYSTEMS_TRACE_AUDIT_NUMBER", "RETRIEVAL_REFERENCE_NUMBER", "ACQUIRING_INSTITUTION_ID", "CARD_NUMBER"],
    "K8 TXN_REF_IDENTI | global": ["TRANSACTION_REFERENCE_IDENTI"],
    "K9 TXN_REF_IDENTI | card": ["TRANSACTION_REFERENCE_IDENTI", "CARD_NUMBER"],
    "K10 TXN_REF_NUMBER | global": ["TRANSACTION_REFERENCE_NUMBER"],
    "K11 TXN_REF_NUMBER | card": ["TRANSACTION_REFERENCE_NUMBER", "CARD_NUMBER"],
}
SUBSETS = {"all_rows": None, "lifecycle_populated": "has_lifecycle", "lifecycle_empty": "NOT has_lifecycle"}
created = "ts_" + CLOCK_COLS["CREATED"]
bs = (b.withColumn("local_date", F.to_date("ts_LOCAL_TRANSACTION_DATE_TIME"))
       .withColumn("resp_sig", F.concat_ws("|", F.coalesce("AUTHORISATION_STATUS", F.lit("-")),
                                           F.coalesce("RESPONSE_CODE", F.lit("-")))))
subset_rows = bs.agg(F.count("*").alias("all_rows"),
                     F.sum(F.col("has_lifecycle").cast("int")).alias("lifecycle_populated")).collect()[0]
subset_n = {"all_rows": subset_rows["all_rows"], "lifecycle_populated": subset_rows["lifecycle_populated"],
            "lifecycle_empty": subset_rows["all_rows"] - subset_rows["lifecycle_populated"]}
rows = []
for name, key in REF_KEYS.items():
    for sname, sfilter in SUBSETS.items():
        elig = " AND ".join(f"{q} IS NOT NULL" for q in key)
        src = bs.where(elig) if sfilter is None else bs.where(sfilter).where(elig)
        g = src.groupBy(*key).agg(
            F.count("*").alias("size"),
            F.countDistinct("CARD_NUMBER").alias("nd_card"), F.countDistinct("MERCHANT_ID").alias("nd_merchant"),
            F.countDistinct("SOURCE_CURRENCY_AMOUNT_dec").alias("nd_amount"), F.countDistinct("resp_sig").alias("nd_resp"),
            F.countDistinct("d_date").alias("nd_date"),
            F.countDistinct("has_lifecycle").alias("nd_lifecycle"),
            secs(f"max({created})", f"min({created})").alias("span_s"))
        r = g.agg(
            F.count("*").alias("groups"), F.sum("size").alias("rows_in_groups"),
            sh(F.col("size") == 1).alias("sh_groups_size1"), sh(F.col("size") == 2).alias("sh_groups_size2"),
            sh(F.col("size").between(3, 5)).alias("sh_groups_size3_5"), sh(F.col("size") > 5).alias("sh_groups_size6p"),
            F.max("size").alias("max_size"),
            F.sum(F.when(F.col("size") >= 2, F.col("size")).otherwise(0)).alias("rows_in_groups_ge2"),
        ).toPandas()
        r2 = g.where("size >= 2").agg(
            sh(F.col("nd_card") > 1).alias("ge2__sh_multi_card"), sh(F.col("nd_merchant") > 1).alias("ge2__sh_multi_merchant"),
            sh(F.col("nd_amount") > 1).alias("ge2__sh_multi_amount"), sh(F.col("nd_resp") > 1).alias("ge2__sh_multi_resp"),
            sh(F.col("nd_date") > 1).alias("ge2__sh_multi_date"),
            sh((F.col("nd_card") == 1) & (F.col("nd_merchant") == 1) & (F.col("nd_amount") == 1) & (F.col("nd_resp") > 1))
                .alias("ge2__sh_same_ref_diff_response_DESCRIPTIVE"),
            sh(F.col("nd_lifecycle") > 1).alias("ge2__sh_mixed_lifecycle"),
            F.percentile_approx("span_s", [0.5, 0.9, 0.99], 1000).cast("string").alias("ge2__span_s_p50_90_99"),
        ).toPandas()
        r = pd.concat([r, r2], axis=1)
        r.insert(0, "rows_null_key", subset_n[sname] - int(r["rows_in_groups"].fillna(0).iloc[0]))
        r.insert(0, "subset_rows", subset_n[sname])
        r.insert(0, "subset", sname)
        r.insert(0, "key", name)
        rows.append(r)
emit("D4_reference_reuse", pd.concat(rows, ignore_index=True), max_rows=60,
     note="same_ref_diff_response is descriptive only, NOT an L1 candidate until reversal-type messages are excluded")

# COMMAND ----------

# =========================== D5: channel indicators ===========================
CH_COLS = ["CARD_PRESENT_FLAG", "POS_ENTRY_MODE", "ISO_POS_ENTRY_MODE", "ELECTRONIC_COMMERCE_IND", "POS_CONDITION_CODE",
           "PAYMENT_SERVICE_INDICATOR", "FLAG_3DSECURE", "CONTACTLESS"]
d5 = b.groupBy(*CH_COLS).agg(F.count("*").alias("n"), sh(F.col("DOMESTIC_YN") == "Y").alias("sh_domestic"))
emit("D5_channel_combinations", d5, order=[F.desc("n")], max_rows=250, total=n_rows)
u = None
for c in CH_COLS:
    p = b.groupBy(F.col(c).alias("value")).agg(F.count("*").alias("n")).withColumn("field", F.lit(c))
    u = p if u is None else u.unionByName(p)
u = u.withColumn("rk", F.row_number().over(W.partitionBy("field").orderBy(F.desc("n")))).where("rk <= 30").drop("rk")
emit("D5_channel_marginals", u, order=["field", F.desc("n")], max_rows=300, total=n_rows)

# COMMAND ----------

# =========================== D6: merchant identity ===========================
desc = F.trim(F.regexp_replace(F.upper(F.col("CARD_ACCEPTOR_NAMELOCATION")), r"\s+", " "))
b6 = b.select("MERCHANT_ID", "CARD_ACCEPTOR_ID_CODE", "ACQUIRING_INSTITUTION_ID", "MERCHANT_CATEGORY_CODE", "COUNTRY_CODE",
              "TERMINAL_ID", "CARD_ACCEPTOR_TERMINAL", desc.alias("desc_full"),
              *[F.trim(F.substring(desc, 1, L)).alias(f"desc_{L}") for L in DESCRIPTOR_PREFIX_LENS])
both = lambda a, z: F.when(F.col(a).isNotNull() & F.col(z).isNotNull(), F.concat_ws("#", a, z))
CANDIDATES = {"MERCHANT_ID": F.col("MERCHANT_ID"), "CARD_ACCEPTOR_ID_CODE": F.col("CARD_ACCEPTOR_ID_CODE"),
              "ACQ+CARD_ACCEPTOR_ID_CODE": both("ACQUIRING_INSTITUTION_ID", "CARD_ACCEPTOR_ID_CODE"),
              "ACQ+MERCHANT_ID": both("ACQUIRING_INSTITUTION_ID", "MERCHANT_ID"),
              "desc_full": F.col("desc_full"), **{f"desc_{L}": F.col(f"desc_{L}") for L in DESCRIPTOR_PREFIX_LENS}}
METRICS = {"nd_desc_full": "desc_full", "nd_mcc": "MERCHANT_CATEGORY_CODE", "nd_acq": "ACQUIRING_INSTITUTION_ID",
           "nd_country": "COUNTRY_CODE", "nd_merchant_id": "MERCHANT_ID", "nd_terminal": "TERMINAL_ID"}
nbin = lambda m: F.when(m == 0, "0").when(m == 1, "1").when(m == 2, "2").when(m <= 5, "3-5").when(m <= 20, "6-20").otherwise("21+")
summ, dist = [], None
for cname, expr in CANDIDATES.items():
    x = b6.withColumn("k", expr)
    n_null = x.where(F.col("k").isNull()).count()
    g = x.where(F.col("k").isNotNull()).groupBy("k").agg(
        F.count("*").alias("n"), *[F.countDistinct(src).alias(m) for m, src in METRICS.items()])
    s = g.agg(F.count("*").alias("distinct_keys"), F.sum("n").alias("rows")).toPandas()
    s.insert(0, "rows_null_key", n_null)
    s.insert(0, "candidate", cname)
    summ.append(s)
    for m in METRICS:
        p = (g.groupBy(nbin(F.col(m)).alias("bin")).agg(F.count("*").alias("keys"), F.sum("n").alias("rows"))
              .withColumn("candidate", F.lit(cname)).withColumn("metric", F.lit(m)))
        dist = p if dist is None else dist.unionByName(p)
emit("D6_merchant_candidates", pd.concat(summ, ignore_index=True))
emit("D6_merchant_candidate_distributions", dist, order=["candidate", "metric", "bin"], max_rows=400,
     note="per candidate key: how many distinct X each key value carries; keys and rows per bin")

emit("D6_id_field_agreement", b6.agg(
    sh(F.col("MERCHANT_ID") == F.col("CARD_ACCEPTOR_ID_CODE")).alias("sh_merchant_id_eq_caic"),
    sh(F.col("TERMINAL_ID") == F.col("CARD_ACCEPTOR_TERMINAL")).alias("sh_terminal_id_eq_ca_terminal"),
    sh(F.col("MERCHANT_ID").isNull() & F.col("CARD_ACCEPTOR_ID_CODE").isNotNull()).alias("sh_mid_null_caic_present"),
    sh(F.col("MERCHANT_ID").isNull() & F.col("desc_full").isNotNull()).alias("sh_mid_null_desc_present"),
).toPandas())

TERM_KEYS = {"TERMINAL_ID": F.col("TERMINAL_ID"), "CARD_ACCEPTOR_TERMINAL": F.col("CARD_ACCEPTOR_TERMINAL"),
             "ACQ+TERMINAL_ID": both("ACQUIRING_INSTITUTION_ID", "TERMINAL_ID"),
             "ACQ+CARD_ACCEPTOR_TERMINAL": both("ACQUIRING_INSTITUTION_ID", "CARD_ACCEPTOR_TERMINAL")}
u = None
for tname, expr in TERM_KEYS.items():
    g = (b6.withColumn("k", expr).where(F.col("k").isNotNull()).groupBy("k")
           .agg(F.count("*").alias("n"), F.countDistinct("MERCHANT_ID").alias("nd_mid"),
                F.countDistinct("desc_full").alias("nd_desc")))
    for m in ["nd_mid", "nd_desc"]:
        p = (g.groupBy(nbin(F.col(m)).alias("bin")).agg(F.count("*").alias("terminals"), F.sum("n").alias("rows"))
              .withColumn("terminal_key", F.lit(tname)).withColumn("metric", F.lit(m)))
        u = p if u is None else u.unionByName(p)
emit("D6_terminal_sharing", u, order=["terminal_key", "metric", "bin"], max_rows=100,
     note="terminals carrying >1 merchant ID / descriptor")

# Optional: merchant IDs with most descriptors. Contains MERCHANT_ID and MCC values (business identifiers, not
# cardholder data). Paste only if your data policy allows; otherwise skip this table in the bundle.
top_m = (b6.where("MERCHANT_ID IS NOT NULL").groupBy("MERCHANT_ID")
           .agg(F.count("*").alias("n"), F.countDistinct("desc_full").alias("nd_desc"),
                F.countDistinct("MERCHANT_CATEGORY_CODE").alias("nd_mcc"),
                F.mode("MERCHANT_CATEGORY_CODE").alias("top_mcc")))
emit("D6_OPTIONAL_top_multi_descriptor_merchants", top_m, order=[F.desc("nd_desc")], max_rows=30)

# COMMAND ----------

# =========================== P1-L0: lifecycle diagnostics parameters (brief §16.6) ===========================
# Gates stay None until P1-L1 / P1-L2 are reviewed and you approve a value. Gated parts report SKIPPED and the
# notebook continues, so Run all still reaches the bundle.
import re
from functools import reduce

# Read from the private config (absent = None = gated). On raw: SQL predicates use source column names.
LIFECYCLE_MSG_SQL = _scope_cfg.get("LIFECYCLE_MSG_SQL")            # on raw: rows treated as lifecycle children
PARENT_CANDIDATE_SQL = _scope_cfg.get("PARENT_CANDIDATE_SQL")      # on raw: rows that can be an original authorization
TID_CANDIDATE_COL = _scope_cfg.get("TID_CANDIDATE_COL")            # network transaction identifier column (O-01)
TID_VALID_REGEX = _scope_cfg.get("TID_VALID_REGEX")                # values not matching are treated as missing (placeholders)
REPLACEMENT_AMOUNT_COL = _scope_cfg.get("REPLACEMENT_AMOUNT_COL")  # partial-reversal replacement amount column (O-02)

# Column-NAME search terms for P1-L1 (MTI) and P1-L2 (regex, case-insensitive). Illustrative search terms, not
# issuer facts. A name match proves nothing about meaning (working rule 6): P1-L2 only lists candidates.
P1L_NAME_PATTERNS = {
    "network_txn_id":     r"TRAN.*ID|TXN.*ID|TRANS.*IDENT|NETWORK|NTWK|VISA|BANKNET|TRACE.*ID|(^|_)TID($|_)|62",
    "mti":                r"(^|_)MTI($|_)|MSG.*TYPE|MESSAGE.*TYPE",
    "message_reason":     r"REASON",
    "incr_est_indicator": r"INCREM|ESTIM|PARTIAL|CHARACTERISTIC|(^|_)ACI($|_)|ADDITIONAL.*AUTH|INDICATOR|_IND($|_)",
    "replacement_amount": r"REPLAC|ACTUAL.*AMOUNT|FINAL.*AMOUNT|ORIGINAL.*AMOUNT|ORIGINAL_TRX",
    "card_scheme":        r"SCHEME|BRAND|ASSOCIATION|CARD_ORG|CARD_TYPE|(^|_)NETWORK(_NAME|_CODE|_TYPE)?$",
}
P1L_EDGE_DAYS = BUFFER_DAYS    # P1-L4: "first / last N days" of the scope window = the linking buffer

# P1-L2 reference-column formats (value SHAPES only, same masking as D0), split by card scheme
P1L_REF_COLS = ["TRANSACTION_REFERENCE_IDENTI", "TRANSACTION_REFERENCE_NUMBER", "RETRIEVAL_REFERENCE_NUMBER"]
P1L_SCHEME_MAX_DISTINCT = 20   # profiling knob: a scheme-name candidate column is used as a split only if it has
                               # at most this many distinct values (approx); otherwise it is listed, not used
P1L_TOP_FORMATS = 10           # formats shown per (scheme split, column)

# COMMAND ----------

# =========================== P1-L1: lifecycle representation (POTENTIAL) ===========================
# Q-02: are reversals / cancellations separate rows, attributes on the original row, or both?
# Combinations of the message-describing fields, next to the lifecycle attributes. Aggregates only.
P1L_DIMS = ["TYPE_OF_AUTHORISATION", "TRANSACTION_TYPE", "AUTHORISATION_STATUS", "ADVICE_REASON_CODE"]
_mti_found = [c for c in raw.columns if re.search(P1L_NAME_PATTERNS["mti"], c, re.I)]
if len(_mti_found) == 1:
    P1L_DIMS = P1L_DIMS + _mti_found
    _mti_note = f"MTI-like column included by NAME only, meaning unverified: {_mti_found[0]}"
elif _mti_found:
    _mti_note = f"several MTI-like column names, none included (see P1-L2): {_mti_found}"
else:
    _mti_note = "no MTI-like column name found"
print("P1-L1:", _mti_note)

_l1 = scoped.select(
    *[F.coalesce(nstr(c), F.lit("<NULL>")).alias(c) for c in P1L_DIMS],
    nstr("CANCELLATION_DATE").isNotNull().alias("has_cancel"),
    nstr("AUTH_REVERSAL_DATE_TIME").isNotNull().alias("has_rev_attr"),
    (F.expr("try_cast(trim(cast(SOURCE_CURRENCY_AMOUNT as string)) as decimal(38,6))") == 0).alias("amt_zero"),
)
try:
    _l1 = _l1.persist()
except Exception as e:   # serverless: no persist; correctness unaffected
    print("persist not available:", type(e).__name__)

_l1_aggs = [F.count("*").alias("n"),
            sh(F.col("has_cancel")).alias("share_CANCELLATION_DATE_populated"),
            sh(F.col("has_rev_attr")).alias("share_AUTH_REVERSAL_DATE_TIME_populated"),
            sh(F.col("has_cancel") & F.col("has_rev_attr")).alias("share_both_populated"),
            sh(F.col("amt_zero")).alias("share_source_amount_zero")]
emit("P1L1_lifecycle_crosstab_POTENTIAL", _l1.groupBy(*P1L_DIMS).agg(*_l1_aggs),
     order=[F.desc("n")], max_rows=300, total=n_rows, note=_mti_note)
for _c in P1L_DIMS:
    emit(f"P1L1_marginal_{_c}", _l1.groupBy(_c).agg(*_l1_aggs), order=[F.desc("n")], max_rows=TOP_N, total=n_rows)
emit("P1L1_attribute_presence", _l1.groupBy("has_cancel", "has_rev_attr").agg(F.count("*").alias("n")),
     order=["has_cancel", "has_rev_attr"], total=n_rows)

# COMMAND ----------

# =========================== P1-L2: schema search for lifecycle reference fields (POTENTIAL) ===========================
# O-01 / O-02: candidate columns for the network transaction identifier, estimated/incremental indicators,
# message reason code, replacement amount (and MTI). Column NAMES, types and fill rates only: no values.
_cand = [(cat, c, dtypes[c]) for cat, pat in P1L_NAME_PATTERNS.items() for c in raw.columns if re.search(pat, c, re.I)]
_cand_cols = sorted({c for _, c, _ in _cand})
_fr = (scoped.agg(*[sh(nstr(c).isNull()).alias(c) for c in _cand_cols]).toPandas().iloc[0].to_dict()
       if _cand_cols else {})
emit("P1L2_schema_candidates_POTENTIAL",
     pd.DataFrame([{"category": cat, "column": c, "dtype": t,
                    "share_null_or_empty": round(float(_fr[c]), 6), "in_brief_field_list": c in ALL_FIELDS}
                   for cat, c, t in _cand],
                  columns=["category", "column", "dtype", "share_null_or_empty", "in_brief_field_list"]),
     max_rows=300, note="name match only; a column can appear under several categories; meaning unverified")

# ---- Value formats of the existing reference columns, by card scheme (POTENTIAL) ----
# A network transaction ID may sit under a vague column name, so the formats of the existing reference columns are
# profiled as well. Same masking as D0 (raw, untrimmed; digit -> 9, letter -> A) plus the raw length. No values.
def _mask(c):
    return F.regexp_replace(F.regexp_replace(F.coalesce(F.col(c).cast("string"), F.lit("<NULL>")), "[0-9]", "9"),
                            "[A-Za-z]", "A")

_ref_struct = F.array(*[F.struct(F.lit(c).alias("column"), _mask(c).alias("pattern"),
                                 F.length(F.col(c).cast("string")).alias("raw_length")) for c in P1L_REF_COLS])

def _ref_formats(name, split_expr, note):
    _f = (scoped.select(split_expr.alias("scheme_split"), F.explode(_ref_struct).alias("x"))
                .select("scheme_split", "x.*")
                .groupBy("scheme_split", "column", "pattern", "raw_length").agg(F.count("*").alias("n")))
    _f = (_f.withColumn("rk", F.row_number().over(
                W.partitionBy("scheme_split", "column").orderBy(F.desc("n"))))
            .where(f"rk <= {P1L_TOP_FORMATS}").drop("rk"))
    emit(name, _f, order=["scheme_split", "column", F.desc("n")], max_rows=600, note=note)

# Scheme from a scheme/brand column, if the schema has one: name candidates with few distinct values only.
_scheme_cands = [c for c in raw.columns if re.search(P1L_NAME_PATTERNS["card_scheme"], c, re.I)]
if _scheme_cands:
    _nd = scoped.agg(*[F.approx_count_distinct(nstr(c)).alias(c) for c in _scheme_cands]).first().asDict()
    _scheme_used = [c for c in _scheme_cands if _nd[c] <= P1L_SCHEME_MAX_DISTINCT]
    emit("P1L2_scheme_column_candidates",
         pd.DataFrame([{"column": c, "dtype": dtypes[c], "approx_distinct": int(_nd[c]),
                        "used_as_split": c in _scheme_used} for c in _scheme_cands]),
         note=f"name match only; used as a split if approx_distinct <= {P1L_SCHEME_MAX_DISTINCT}")
else:
    _scheme_used = []
    emit("P1L2_scheme_column_candidates",
         pd.DataFrame([{"column": None, "dtype": None, "approx_distinct": None, "used_as_split": False}]),
         note="no scheme/brand-like column name found; only the first-digit split below is available")
for c in _scheme_used:
    _ref_formats(f"P1L2_ref_formats_by_{c}_NAME_MATCH", F.coalesce(nstr(c), F.lit("<NULL>")),
                 note=f"split by {c}: chosen by column name, meaning unverified")

# Scheme derived from the first character of CARD_NUMBER: always reported, as an aggregate only.
# UNVERIFIED pending Q-09: meaningful only if CARD_NUMBER holds real card numbers, not tokens or hashes.
# If it is a real card number, the usual convention is 4 = Visa, 2 or 5 = Mastercard, 3 = Amex / JCB / Diners.
# The digit itself is emitted, never a scheme name, and never the card number.
_card_t = F.trim(F.col("CARD_NUMBER").cast("string"))
_first = (F.when(_card_t.isNull() | (_card_t == ""), "<NULL>")
           .when(F.substring(_card_t, 1, 1).rlike("^[0-9]$"), F.concat(F.lit("first_digit_"), F.substring(_card_t, 1, 1)))
           .otherwise("first_char_not_a_digit"))
_ref_formats("P1L2_ref_formats_by_card_first_digit_UNVERIFIED", _first,
             note="scheme split = first character of CARD_NUMBER; UNVERIFIED pending Q-09")
# Q-09 evidence for the derivation: length and all-digits of CARD_NUMBER, per first-digit class (no values)
emit("P1L2_card_number_shape_UNVERIFIED",
     scoped.groupBy(_first.alias("scheme_split"), F.length(_card_t).alias("trimmed_length"),
                    _card_t.rlike("^[0-9]+$").alias("all_digits")).agg(F.count("*").alias("n")),
     order=["scheme_split", "trimmed_length", "all_digits"], max_rows=200, total=n_rows,
     note="shape of CARD_NUMBER only, to judge whether the first-digit split is meaningful (Q-09)")

# COMMAND ----------

# =========================== P1-L3: potential parent coverage by key (POTENTIAL, GATED) ===========================
# For lifecycle-looking rows (LIFECYCLE_MSG_SQL): is there at least one parent candidate (PARENT_CANDIDATE_SQL)
# sharing the key, and is one of them earlier on each clock? Group sizes. A shared key is NOT a confirmed match.
# Keys: TID candidate (if set); RRN + acquirer + card; STAN + acquirer + card + date, with the date taken from
# DATE_AND_TIME and, separately, from LOCAL_TRANSACTION_DATE_TIME (as in D4 K1a/K1b).
def _p1l_skip(name, reason):
    emit(name, pd.DataFrame([{"status": "SKIPPED", "reason": reason}]))

def _p1l_candidate_counts(name):
    """Possible-original count per lifecycle-looking row, per key: shows the share a unique-parent table leaves out."""
    _bin = (F.when(F.col("key_status") == "no_key", "no_key").when(F.col("n_par") == 0, "0")
             .when(F.col("n_par") == 1, "1").when(F.col("n_par") <= 5, "2-5").otherwise("6+"))
    _pdf = (p1l_child.groupBy("key", _bin.alias("possible_originals")).agg(F.count("*").alias("n"))
                     .toPandas().sort_values(["key", "possible_originals"]).reset_index(drop=True))
    _pdf["share_of_key"] = (_pdf["n"] / _pdf.groupby("key")["n"].transform("sum")).round(6)
    emit(name, _pdf, max_rows=100, note="only the '1' bin enters the unique-parent table that follows")

p1l_child = None
if LIFECYCLE_MSG_SQL is None or PARENT_CANDIDATE_SQL is None:
    _p1l_skip("P1L3_status", "LIFECYCLE_MSG_SQL / PARENT_CANDIDATE_SQL not set: review P1-L1 and approve them first")
else:
    for _c in (TID_CANDIDATE_COL, REPLACEMENT_AMOUNT_COL):
        _require(_c is None or _c in raw.columns, f"P1-L0 names column {_c!r}, which is not in the source table")
    lb = scoped.select(
        F.expr(f"coalesce(({LIFECYCLE_MSG_SQL}), false)").alias("is_child"),
        F.expr(f"coalesce(({PARENT_CANDIDATE_SQL}), false)").alias("is_parent"),
        nstr("CARD_NUMBER").alias("card"),
        nstr("ACQUIRING_INSTITUTION_ID").alias("acq"),
        nstr("RETRIEVAL_REFERENCE_NUMBER").alias("rrn"),
        nstr("SYSTEMS_TRACE_AUDIT_NUMBER").alias("stan"),
        F.to_date(to_ts("DATE_AND_TIME")).alias("d_date"),
        F.to_date(to_ts("LOCAL_TRANSACTION_DATE_TIME")).alias("local_date"),
        ((F.when(nstr(TID_CANDIDATE_COL).rlike(TID_VALID_REGEX), nstr(TID_CANDIDATE_COL)) if TID_VALID_REGEX
          else nstr(TID_CANDIDATE_COL)) if TID_CANDIDATE_COL else F.lit(None).cast("string")).alias("tid"),
        F.expr("try_cast(trim(cast(SOURCE_CURRENCY_AMOUNT as string)) as decimal(38,6))").alias("amt"),
        nstr("SOURCE_CURRENCY").alias("ccy"),
        (nstr(REPLACEMENT_AMOUNT_COL).isNotNull() if REPLACEMENT_AMOUNT_COL
         else F.lit(None).cast("boolean")).alias("repl_present"),
        *[to_ts(c).alias("ts_" + k) for k, c in CLOCK_COLS.items()],
    )
    try:
        lb = lb.persist()
    except Exception as e:
        print("persist not available:", type(e).__name__)
    _role = lb.groupBy("is_child", "is_parent").agg(F.count("*").alias("n"))
    emit("P1L3_row_roles", _role, order=["is_child", "is_parent"], total=n_rows,
         note="rows matching neither predicate take no part in P1-L3..L6")
    _both = int(_role.where("is_child AND is_parent").agg(F.coalesce(F.sum("n"), F.lit(0))).first()[0])
    _require(_both == 0, f"{_both:,} rows match both LIFECYCLE_MSG_SQL and PARENT_CANDIDATE_SQL; they must not overlap")
    _require(lb.where("is_child").limit(1).count() == 1, "LIFECYCLE_MSG_SQL matches no rows")

    P1L_KEYS = {"K_RRN_ACQ_CARD": ["rrn", "acq", "card"],
                "K_STAN_ACQ_CARD_DATE": ["stan", "acq", "card", "d_date"],
                "K_STAN_ACQ_CARD_LOCALDATE": ["stan", "acq", "card", "local_date"]}
    if TID_CANDIDATE_COL:
        P1L_KEYS = {"K_TID": ["tid"], **P1L_KEYS}

    _parts = []
    for _k, _cols in P1L_KEYS.items():
        _has_key = reduce(lambda a, c: a & F.col(c).isNotNull(), _cols, F.lit(True))
        _par = (lb.where(F.col("is_parent") & _has_key).groupBy(*_cols).agg(
                    F.count("*").alias("n_par"),
                    *[F.min("ts_" + k).alias("pmin_" + k) for k in CLOCK_COLS],
                    F.min("amt").alias("p_amt"), F.max("amt").alias("p_amt_max"),
                    F.min("ccy").alias("p_ccy"), F.max("ccy").alias("p_ccy_max")))
        _j = lb.where("is_child").join(_par, on=_cols, how="left")   # null key parts never join
        _parts.append(_j.select(
            F.lit(_k).alias("key"), "d_date", "amt", "ccy", "repl_present",
            F.when(~_has_key, "no_key").when(F.col("n_par").isNull(), "no_parent_with_key")
             .otherwise("parent_with_key").alias("key_status"),
            F.coalesce(F.col("n_par"), F.lit(0)).alias("n_par"),
            *["ts_" + k for k in CLOCK_COLS], *["pmin_" + k for k in CLOCK_COLS],
            "p_amt", "p_amt_max", "p_ccy", "p_ccy_max"))
    p1l_child = reduce(lambda a, c: a.unionByName(c), _parts)
    try:
        p1l_child = p1l_child.persist()
    except Exception as e:
        print("persist not available:", type(e).__name__)

    _size_bin = (F.when(F.col("n_par") == 0, "0").when(F.col("n_par") == 1, "1").when(F.col("n_par") == 2, "2")
                  .when(F.col("n_par") <= 5, "3-5").otherwise("6+"))
    emit("P1L3_parent_coverage_POTENTIAL",
         p1l_child.groupBy("key", "key_status", _size_bin.alias("parents_sharing_key")).agg(F.count("*").alias("n")),
         order=["key", "key_status", "parents_sharing_key"], max_rows=200,
         note="per lifecycle-looking row and key; n sums to (lifecycle rows x keys)")
    _earlier = F.array(*[F.struct(
        F.lit(k).alias("clock"),
        F.when(F.col("n_par") == 0, "no_key_or_no_parent")
         .when(F.col("ts_" + k).isNull() | F.col("pmin_" + k).isNull(), "clock_missing")
         .when(F.col("pmin_" + k) < F.col("ts_" + k), "earlier_parent_exists")
         .when(F.col("pmin_" + k) == F.col("ts_" + k), "earliest_parent_same_time")
         .otherwise("all_parents_later").alias("status")) for k in CLOCK_COLS])
    emit("P1L3_earlier_parent_by_clock_POTENTIAL",
         p1l_child.select("key", F.explode(_earlier).alias("x")).select("key", "x.*")
                  .groupBy("key", "clock", "status").agg(F.count("*").alias("n")),
         order=["key", "clock", "status"], max_rows=200)

# COMMAND ----------

# =========================== P1-L4: potential orphans by window position (POTENTIAL, GATED) ===========================
# Lifecycle-looking rows with no parent sharing the key, split by where the row sits in the scope window
# (DATE_AND_TIME date): first P1L_EDGE_DAYS days, middle, last P1L_EDGE_DAYS days. Separates buffer-edge effects
# (parent outside the extract) from real gaps.
if p1l_child is None:
    _p1l_skip("P1L4_status", "P1-L3 gate not set")
else:
    _lo = _dt.date.fromisoformat(SCOPE_START) - _dt.timedelta(days=BUFFER_DAYS)
    _hi = _dt.date.fromisoformat(SCOPE_END) + _dt.timedelta(days=BUFFER_DAYS)
    _first_end = (_lo + _dt.timedelta(days=P1L_EDGE_DAYS - 1)).isoformat()
    _last_start = (_hi - _dt.timedelta(days=P1L_EDGE_DAYS - 1)).isoformat()
    _pos = (F.when(F.col("d_date").isNull(), "date_missing")
             .when(F.col("d_date") <= F.to_date(F.lit(_first_end)), f"first_{P1L_EDGE_DAYS}_days")
             .when(F.col("d_date") >= F.to_date(F.lit(_last_start)), f"last_{P1L_EDGE_DAYS}_days")
             .otherwise("middle"))
    emit("P1L4_orphans_by_window_position_POTENTIAL",
         p1l_child.groupBy("key", _pos.alias("window_position"), "key_status").agg(F.count("*").alias("n")),
         order=["key", "window_position", "key_status"], max_rows=200,
         note=f"window {_lo}..{_hi}; first = up to {_first_end}, last = from {_last_start}")

# COMMAND ----------

# =========================== P1-L5: potential chronology conflicts (POTENTIAL) ===========================
# (a) GATED. Keyed pairs where exactly one parent shares the key: child time vs parent time, per clock.
if p1l_child is None:
    _p1l_skip("P1L5a_status", "P1-L3 gate not set")
else:
    _p1l_candidate_counts("P1L5a_possible_original_counts_POTENTIAL")
    _pair = F.array(*[F.struct(
        F.lit(k).alias("clock"),
        (is_midnight(F.col("ts_" + k)) | is_midnight(F.col("pmin_" + k))).alias("midnight_involved"),
        F.when(F.col("ts_" + k).isNull() | F.col("pmin_" + k).isNull(), "clock_missing")
         .when(F.col("ts_" + k) < F.col("pmin_" + k), "child_before_parent")
         .when(F.col("ts_" + k) == F.col("pmin_" + k), "same_time")
         .otherwise("child_after_parent").alias("order")) for k in CLOCK_COLS])
    emit("P1L5a_keyed_pair_order_POTENTIAL",
         p1l_child.where("n_par = 1").select("key", F.explode(_pair).alias("x")).select("key", "x.*")
                  .groupBy("key", "clock", "midnight_involved", "order").agg(F.count("*").alias("n")),
         order=["key", "clock", "midnight_involved", "order"], max_rows=200,
         note="unique-parent pairs only; midnight_involved = either value is exactly 00:00:00")

# (b) NOT GATED. Lifecycle attributes vs the row's own clocks, at timestamp level and at date level.
_attrs = ["CANCELLATION_DATE", "AUTH_REVERSAL_DATE_TIME"]
_a = scoped.select(*[nstr(a).isNotNull().alias("pop_" + a) for a in _attrs],
                   *[to_ts(a).alias("ats_" + a) for a in _attrs],
                   *[to_ts(c).alias("cts_" + k) for k, c in CLOCK_COLS.items()])

def _rel(x, y, before, after):
    return (F.when(x.isNull(), "attribute_unparsed").when(y.isNull(), "clock_missing")
             .when(x < y, before).when(x == y, "same").otherwise(after))

_attr_rows = F.array(*[F.struct(
    F.lit(a).alias("attribute"), F.lit(k).alias("clock"), F.col("pop_" + a).alias("populated"),
    is_midnight(F.col("ats_" + a)).alias("attribute_is_midnight"),
    _rel(F.col("ats_" + a), F.col("cts_" + k), "attr_before_clock", "attr_after_clock").alias("timestamp_relation"),
    _rel(F.to_date(F.col("ats_" + a)), F.to_date(F.col("cts_" + k)),
         "attr_date_before", "attr_date_after").alias("date_relation"))
    for a in _attrs for k in CLOCK_COLS])
emit("P1L5b_attribute_vs_own_clock_POTENTIAL",
     _a.select(F.explode(_attr_rows).alias("x")).select("x.*").where("populated")
       .groupBy("attribute", "clock", "attribute_is_midnight", "timestamp_relation", "date_relation")
       .agg(F.count("*").alias("n")),
     order=["attribute", "clock", "attribute_is_midnight", "timestamp_relation", "date_relation"], max_rows=300,
     note="populated attributes only; overlaps D1f, adds the date-level view; dates in the session time zone")

# COMMAND ----------

# =========================== P1-L6: amount relation in keyed pairs (POTENTIAL, GATED) ===========================
# Unique-parent pairs: child SOURCE amount vs parent SOURCE amount (exact decimal, no rounding), and whether a
# replacement amount is present (only if REPLACEMENT_AMOUNT_COL is set).
if p1l_child is None:
    _p1l_skip("P1L6_status", "P1-L3 gate not set")
else:
    _p1l_candidate_counts("P1L6_possible_original_counts_POTENTIAL")
    _amt_rel = (F.when(F.col("amt").isNull() | F.col("p_amt").isNull(), "amount_missing")
                 .when(F.col("ccy").isNull() | F.col("p_ccy").isNull() | (F.col("ccy") != F.col("p_ccy")),
                       "currency_missing_or_differs")
                 .when(F.col("amt") == F.col("p_amt"), "equal")
                 .when(F.col("amt") > F.col("p_amt"), "child_gt_parent")
                 .otherwise("child_lt_parent"))
    _repl = (F.lit("not_searched") if REPLACEMENT_AMOUNT_COL is None
             else F.when(F.col("repl_present"), "replacement_present").otherwise("replacement_absent"))
    emit("P1L6_amount_relation_POTENTIAL",
         p1l_child.where("n_par = 1").groupBy("key", _amt_rel.alias("amount_relation"), _repl.alias("replacement"))
                  .agg(F.count("*").alias("n")),
         order=["key", "amount_relation", "replacement"], max_rows=200,
         note="unique-parent pairs only; equality is not an orphan test (brief §16.1.6)")

# COMMAND ----------

# =========================== P1-L7: lifecycle attributes by outcome profile (POTENTIAL) ===========================
# Q-14 evidence: how often CANCELLATION_DATE / AUTH_REVERSAL_DATE_TIME are populated, per status x response.
_l7 = scoped.select(F.coalesce(nstr("AUTHORISATION_STATUS"), F.lit("<NULL>")).alias("AUTHORISATION_STATUS"),
                    F.coalesce(nstr("RESPONSE_CODE"), F.lit("<NULL>")).alias("RESPONSE_CODE"),
                    nstr("CANCELLATION_DATE").isNotNull().alias("has_cancel"),
                    nstr("AUTH_REVERSAL_DATE_TIME").isNotNull().alias("has_rev_attr"))
emit("P1L7_attributes_by_outcome_POTENTIAL",
     _l7.groupBy("AUTHORISATION_STATUS", "RESPONSE_CODE").agg(
         F.count("*").alias("n"),
         F.sum(F.col("has_cancel").cast("int")).alias("n_CANCELLATION_DATE_populated"),
         F.sum(F.col("has_rev_attr").cast("int")).alias("n_AUTH_REVERSAL_DATE_TIME_populated"),
         F.sum((F.col("has_cancel") & F.col("has_rev_attr")).cast("int")).alias("n_both_populated")),
     order=[F.desc("n")], max_rows=300, total=n_rows)

# COMMAND ----------

# =========================== BUNDLE (round 1): paste this output back ===========================
if ROUND == 1:
    bundle()
else:
    print("ROUND = 2: round-1 bundle skipped; the round-2 bundle prints at the end of the notebook.")

# COMMAND ----------

# =========================== R: round-1b profiles (aggregates only) ===========================
# Identify the two large populations, finalise the channel map, find the scheme field, test the network-ID candidate,
# explain the empty acquirer, and profile the two crosswalk unknowns. Population flags are DIAGNOSTIC definitions:
#   popA = ORIGINAL_TRX_AMOUNT filled OR source amount negative
#   popB = DATE_TIME_STAMP exactly midnight (dts) / LOCAL_TRANSACTION_DATE_TIME exactly midnight (local)
_rc = lambda c: nstr(c) if c in raw.columns else F.lit(None).cast("string")
_amt = F.col("SOURCE_CURRENCY_AMOUNT").cast("decimal(38,7)")
_otx = F.col("ORIGINAL_TRX_AMOUNT").cast("decimal(38,7)")
_mid = lambda c: F.coalesce(F.date_format(F.col(c), "HH:mm:ss") == "00:00:00", F.lit(False))
_popA = _otx.isNotNull() | F.coalesce(_amt < 0, F.lit(False))
_label = (F.when(_popA, "A").when(_mid("DATE_TIME_STAMP") & _mid("LOCAL_TRANSACTION_DATE_TIME"), "B_both")
           .when(_mid("DATE_TIME_STAMP"), "B_dts_only").when(_mid("LOCAL_TRANSACTION_DATE_TIME"), "B_local_only")
           .otherwise("other"))
rs = scoped.select(
    _label.alias("pop"),
    _rc("AUTHORISATION_STATUS").alias("status"), _rc("RESPONSE_CODE").alias("resp"),
    _rc("TYPE_OF_AUTHORISATION").alias("auth_type"), _rc("TRANSACTION_TYPE").alias("txn_type"),
    _rc("CARD_PRESENT_FLAG").alias("cp_flag"),
    F.substring(F.coalesce(_rc("POS_ENTRY_MODE"), F.lit("--")), 1, 2).alias("pos2"),
    _rc("POS_CONDITION_CODE").alias("pos_cond"), _rc("ELECTRONIC_COMMERCE_IND").isNotNull().alias("eci_filled"),
    F.when(_amt.isNull(), "null").when(_amt < 0, "neg").when(_amt == 0, "zero").otherwise("pos").alias("amt_sign"),
    _rc("DOMESTIC_YN").alias("domestic"), _rc("MERCHANT_CATEGORY_CODE").alias("mcc"),
    _rc("ACQUIRING_INSTITUTION_ID").isNull().alias("acq_empty"),
    F.substring(_rc("CARD_NUMBER"), 1, 1).alias("card_first_digit"),
    F.hour(F.col("CREATED_DATETIME")).alias("created_hour"),
    _rc("AUTHORISATION_SOURCE").alias("auth_source"), _rc("NETWORK_AFFILIATION_ID").alias("network_affiliation"),
    _rc("TRANSACTION_CODE_GROUP").alias("txn_code_group"), _rc("TRANSACTION_CODE_GROUP_2").alias("txn_code_group_2"),
    _rc("AUTHORISATION_GROUP").alias("auth_group"), _rc("STATUS_CODE").alias("status_code"),
    _rc("GL_SOURCE_SYSTEM_ID").alias("gl_source_system"), _rc("CREATED_DOMAIN").alias("created_domain"),
    _rc("REJECT_REASON_CODE").alias("reject_reason"),
)
try:
    rs = rs.persist()
except Exception as e:
    print("persist not available:", type(e).__name__)
_cnt = F.count("*").alias("n")
_appr_like = F.sum(F.col("status").isin("001", "002", "004").cast("int")).alias("n_status_001_002_004")
_s999 = F.sum((F.col("status") == "999").cast("int")).alias("n_status_999")

# R1: what populations A and B are
emit("R1a_population_sizes", rs.groupBy("pop").agg(_cnt), order=["pop"], total=n_rows)
emit("R1b_population_profile", rs.groupBy("pop", "status", "resp", "auth_type", "txn_type", "cp_flag", "pos2", "pos_cond",
                                          "amt_sign", "domestic").agg(_cnt),
     order=[F.desc("n")], max_rows=200, total=n_rows)
_m = rs.groupBy("pop", "mcc").agg(_cnt)
emit("R1c_population_top_mcc", _m.withColumn("rk", F.row_number().over(W.partitionBy("pop").orderBy(F.desc("n"))))
     .where("rk <= 10").drop("rk"), order=["pop", F.desc("n")], max_rows=60)
emit("R1d_population_created_hour", rs.groupBy("pop", "created_hour").agg(_cnt), order=["pop", "created_hour"], max_rows=150)
emit("R1e_population_system_fields", rs.groupBy("pop", "auth_source", "txn_code_group", "auth_group", "status_code",
                                                "gl_source_system", "created_domain").agg(_cnt),
     order=[F.desc("n")], max_rows=120, total=n_rows)

# R2: channel map evidence
emit("R2_channel_evidence", rs.groupBy("txn_type", "cp_flag", "pos2", "eci_filled", "pos_cond")
     .agg(_cnt, _appr_like, _s999, F.sum((F.col("pop") == "A").cast("int")).alias("n_popA"),
          F.sum(F.col("pop").startswith("B").cast("int")).alias("n_popB")),
     order=[F.desc("n")], max_rows=200, total=n_rows)

# R3: scheme / system marker fields (value counts, by card first digit)
_r3 = []
for _f in ["network_affiliation", "auth_source", "txn_code_group", "txn_code_group_2", "auth_group", "status_code",
           "gl_source_system", "created_domain"]:
    _r3.append(rs.groupBy(F.lit(_f).alias("field"), F.col(_f).alias("value"), "card_first_digit").agg(_cnt))
_r3df = reduce(lambda a, c: a.unionByName(c), _r3)
emit("R3_system_field_values", _r3df.withColumn("rk", F.row_number().over(W.partitionBy("field").orderBy(F.desc("n"))))
     .where("rk <= 40").drop("rk"), order=["field", F.desc("n")], max_rows=320)

# R4: network-ID candidate behaviour (only values matching TID_VALID_REGEX, if set)
if TID_CANDIDATE_COL and TID_CANDIDATE_COL in raw.columns:
    _tid = nstr(TID_CANDIDATE_COL)
    if TID_VALID_REGEX:
        _tid = F.when(_tid.rlike(TID_VALID_REGEX), _tid)
    t4 = (scoped.select(_tid.alias("tid"), nstr("CARD_NUMBER").alias("card"), nstr("AUTHORISATION_STATUS").alias("status"),
                        F.col("CREATED_DATETIME").alias("cts"))
                .where(F.col("tid").isNotNull()))
    g4 = t4.groupBy("card", "tid").agg(F.count("*").alias("size"), F.collect_set("status").alias("st"),
                                       secs("max(cts)", "min(cts)").alias("span_s"))
    _sz = F.when(F.col("size") == 1, "1").when(F.col("size") == 2, "2").when(F.col("size") <= 5, "3-5").otherwise("6+")
    emit("R4a_tid_group_sizes_within_card", g4.groupBy(_sz.alias("size")).agg(F.count("*").alias("groups"),
         F.sum("size").alias("rows"),
         sh(F.array_contains("st", "001") & (F.array_contains("st", "002") | F.array_contains("st", "004"))).alias("sh_001_with_002_004"),
         sh(F.size("st") > 1).alias("sh_multi_status"),
         F.percentile_approx("span_s", [0.5, 0.9, 0.99], 1000).cast("string").alias("span_s_p50_90_99")),
         order=["size"])
    emit("R4b_tid_reuse_across_cards", t4.groupBy("tid").agg(F.countDistinct("card").alias("nd")).groupBy(
         F.when(F.col("nd") == 1, "1").when(F.col("nd") <= 5, "2-5").otherwise("6+").alias("cards_per_tid"))
         .agg(F.count("*").alias("tids")), order=["cards_per_tid"])
else:
    emit("R4_status", pd.DataFrame([{"status": "SKIPPED", "reason": "TID_CANDIDATE_COL not set in config"}]))

# R5: empty acquirer
emit("R5_acquirer_empty", rs.groupBy("card_first_digit", "txn_type", "pop", "acq_empty").agg(_cnt),
     order=[F.desc("n")], max_rows=150, total=n_rows)

# R6: the two crosswalk unknowns
emit("R6a_status003_nonzero", rs.where("status = '003' AND amt_sign <> 'zero'")
     .groupBy("resp", "txn_type", "auth_source", "pop", "mcc").agg(_cnt), order=[F.desc("n")], max_rows=80)
emit("R6b_status999_resp00", rs.where("status = '999' AND resp = '00'")
     .groupBy("reject_reason", "txn_type", "auth_source", "amt_sign").agg(_cnt), order=[F.desc("n")], max_rows=80)

# COMMAND ----------

# =========================== D7: gap curves (GATED) ===========================
# Runs only after the clock, outcome crosswalk, channel map and merchant key are approved (brief rule 2).
# D7a: for each in-scope anchor attempt, gap to the NEXT attempt on the same provisional match key
#      (card + merchant key + exact source amount + currency + channel class), split by anchor outcome.
#      Rate(bin) = anchors whose next attempt falls in that gap bin / all anchors of that outcome.
#      Excess(bin) = rate after decline - rate after approval. Cumulative positive excess -> 95% / 99% points.
# D7b: uncapped decline runs (consecutive declines on a key): length and span, terminated by approval or not.
_require(EVENT_TS_KEY in CLOCK_COLS, "EVENT_TS_KEY not set. Choose the clock after D1 is reviewed.")
for pname in ["OUTCOME_CASE_SQL", "CHANNEL_CASE_SQL", "MERCHANT_KEY_SQL"]:
    _require(globals()[pname], f"{pname} not set. It must be the approved mapping, not a guess.")

OUTCOMES = {"APPROVED", "PARTIAL_APPROVED", "DECLINED", "NOT_A_DECISION", "UNKNOWN"}
CHANNELS = {"CP", "CNP_ECOM", "CNP_MOTO", "MIT", "IPP", "UNKNOWN"}
ets = "ts_" + CLOCK_COLS[EVENT_TS_KEY]
d7 = (b.withColumn("outcome", F.expr(OUTCOME_CASE_SQL)).withColumn("ch", F.expr(CHANNEL_CASE_SQL))
       .withColumn("merchant_key", F.expr(MERCHANT_KEY_SQL)).withColumn("ets", F.col(ets))
       .withColumn("holdout", F.expr(HOLDOUT_SQL) if HOLDOUT_SQL else F.lit(None).cast("string"))
       .withColumn("clock_rt", F.coalesce(F.expr(CLOCK_REALTIME_SQL), F.lit(False)) if CLOCK_REALTIME_SQL
                   else F.lit(True)))
if not CLOCK_REALTIME_SQL:
    print("WARNING: CLOCK_REALTIME_SQL not set: batch-stamped rows are NOT separated from the gap curves.")
chk = d7.groupBy("outcome", "ch").count().toPandas()
bad = chk[~chk["outcome"].isin(OUTCOMES) | ~chk["ch"].isin(CHANNELS)]
_require(bad.empty, f"crosswalk/channel map not total or out of vocabulary:\n{bad}")

excl = (F.when(F.col("holdout").isNotNull(), F.concat(F.lit("holdout_"), F.col("holdout")))
         .when(F.col("ets").isNull(), "no_event_ts").when(~F.col("clock_rt"), "clock_not_realtime")
         .when(F.col("CARD_NUMBER").isNull(), "no_card")
         .when(F.col("merchant_key").isNull(), "no_canonical_merchant")
         .when(F.col("SOURCE_CURRENCY_AMOUNT_dec").isNull() | F.col("SOURCE_CURRENCY").isNull(), "no_amount_or_ccy")
         .when(~F.col("outcome").isin("APPROVED", "PARTIAL_APPROVED", "DECLINED"), F.concat(F.lit("outcome_"), "outcome")))
d7 = d7.withColumn("exclusion_reason", excl)
emit("D7_reconciliation", d7.groupBy("exclusion_reason", "ch").count().withColumnRenamed("count", "n"),
     order=["exclusion_reason", "ch"], total=n_rows, note="every scoped row is in exactly one line")

e = (d7.where(F.col("exclusion_reason").isNull())
       .withColumn("mkey", F.sha2(F.concat_ws("|", "CARD_NUMBER", "merchant_key",
                                              F.col("SOURCE_CURRENCY_AMOUNT_dec").cast("string"),
                                              "SOURCE_CURRENCY", "ch"), 256))
       .withColumn("is_dec", F.col("outcome") == "DECLINED"))
w = W.partitionBy("mkey").orderBy("ets", "stan_num", "ID")
e = (e.withColumn("next_ts", F.lead("ets").over(w)).withColumn("next_outcome", F.lead("outcome").over(w))
      .withColumn("gap_s", secs("next_ts", "ets")))
horizon = BUFFER_DAYS * 86400
edges = GAP_BIN_EDGES_S
_require(edges == sorted(edges) and edges[-1] <= horizon, "GAP_BIN_EDGES_S must be sorted and end within the buffer horizon")
# bin i holds edges[i-1] < gap <= edges[i]; bin len(edges) = no next attempt within the horizon (NULL or beyond)
gbin = F.lit(len(edges))
for i in range(len(edges) - 1, -1, -1):
    gbin = F.when(F.col("gap_s") <= edges[i], F.lit(i)).otherwise(gbin)
in_scope = F.to_date("ets").between(F.lit(SCOPE_START).cast("date"), F.lit(SCOPE_END).cast("date"))
a = (e.where(in_scope)
      .withColumn("anchor", F.when(F.col("is_dec"), "DECLINED").otherwise("APPROVED_ANY"))
      .withColumn("gap_bin", gbin)
      .withColumn("same_date", F.to_date("next_ts") == F.to_date("ets")))
agg7 = a.groupBy("ch", "anchor", "gap_bin", "same_date", "next_outcome").count().toPandas()
emit("D7a_gap_counts", agg7.sort_values(["ch", "anchor", "gap_bin"]), max_rows=2000,
     note=f"gap_bin i = (edge[i-1], edge[i]] s, edges={edges}; bin {len(edges)} = none within {BUFFER_DAYS}d")

# Curves and proposed W_SPAN points (95% / 99% of cumulative positive excess), per channel, plus CP same-date variant
curves, props = [], []
for ch in sorted(agg7["ch"].unique()):
    for variant in (["all", "same_date_only"] if ch in ("CP", "UNKNOWN") else ["all"]):
        s = agg7[agg7["ch"] == ch]
        tot = s.groupby("anchor")["count"].sum()
        if variant == "same_date_only":
            s = s[s["same_date"] == True]
        r = (s[s["gap_bin"] < len(edges)].groupby(["anchor", "gap_bin"])["count"].sum().unstack(0)
             .reindex(range(len(edges))).fillna(0))
        for col in ["DECLINED", "APPROVED_ANY"]:
            r[col] = r[col] / tot.get(col, float("nan")) if col in r else 0.0
        r["excess"] = r["DECLINED"] - r["APPROVED_ANY"]
        r["cum_pos_excess"] = r["excess"].clip(lower=0).cumsum()
        total_ex = r["cum_pos_excess"].iloc[-1]
        r["edge_s"] = edges
        r.insert(0, "variant", variant)
        r.insert(0, "ch", ch)
        curves.append(r.reset_index())
        for q in (0.95, 0.99):
            hit = r[r["cum_pos_excess"] >= q * total_ex]["edge_s"]
            props.append({"ch": ch, "variant": variant, "quantile": q,
                          "proposed_W_SPAN_s (research, not policy)": int(hit.iloc[0]) if total_ex > 0 and len(hit) else None,
                          "decline_anchors": int(tot.get("DECLINED", 0)), "approval_anchors": int(tot.get("APPROVED_ANY", 0)),
                          "total_positive_excess": round(float(total_ex), 6)})
emit("D7a_curves", pd.concat(curves, ignore_index=True), max_rows=500)
emit("D7a_proposed_spans", pd.DataFrame(props), max_rows=50,
     note="bin upper edge where cumulative positive excess first reaches the quantile")

try:
    import matplotlib.pyplot as plt
    cv = pd.concat(curves, ignore_index=True)
    keys = cv[["ch", "variant"]].drop_duplicates().values.tolist()
    fig, axes = plt.subplots(len(keys), 1, figsize=(9, 3.2 * len(keys)), squeeze=False)
    for ax, (ch, variant) in zip(axes[:, 0], keys):
        s = cv[(cv["ch"] == ch) & (cv["variant"] == variant)]
        x = s["edge_s"].clip(lower=0.5)
        ax.step(x, s["DECLINED"].cumsum(), where="post", label="after decline")
        ax.step(x, s["APPROVED_ANY"].cumsum(), where="post", label="after approval (baseline)")
        ax.step(x, s["cum_pos_excess"], where="post", label="cumulative positive excess")
        ax.set_xscale("log"); ax.set_title(f"{ch} ({variant})"); ax.set_xlabel("gap to next same-key attempt (s)")
        ax.set_ylabel("cumulative share of anchors"); ax.legend(fontsize=8); ax.grid(alpha=0.3)
    plt.tight_layout(); display(fig)
except Exception as ex:
    print("plot skipped:", type(ex).__name__, ex)

# D7b: uncapped decline runs
lag_out = F.lag("outcome").over(w)
r = (e.withColumn("new_run", (F.col("is_dec") & (lag_out.isNull() | (lag_out != "DECLINED"))).cast("int"))
      .withColumn("run_no", F.sum("new_run").over(w.rowsBetween(W.unboundedPreceding, W.currentRow)))
      .where("is_dec")
      .groupBy("mkey", "ch", "run_no")
      .agg(F.min("ets").alias("t_first"), F.max("ets").alias("t_last"), F.count("*").alias("n"),
           F.max(F.struct("ets", "stan_num", "ID", "next_outcome", "next_ts")).alias("last")))
r = (r.where(F.to_date("t_first").between(F.lit(SCOPE_START).cast("date"), F.lit(SCOPE_END).cast("date")))
      .withColumn("span_last_s", secs("t_last", "t_first"))
      .withColumn("approved_next", F.col("last.next_outcome").isin("APPROVED", "PARTIAL_APPROVED"))
      .withColumn("span_to_approval_s", F.when(F.col("approved_next"), secs("last.next_ts", "t_first"))))
lbin = F.when(F.col("n") <= 5, F.col("n").cast("string")).when(F.col("n") <= 10, "6-10").otherwise("11+")
emit("D7b_run_lengths", r.groupBy("ch", lbin.alias("run_len"))
     .agg(F.count("*").alias("runs"), sh(F.col("approved_next")).alias("sh_next_is_approval")),
     order=["ch", "run_len"], max_rows=100)
emit("D7b_run_spans", r.groupBy("ch").agg(
     F.count("*").alias("runs"), sh(F.col("n") >= 2).alias("sh_multi_decline"),
     F.percentile_approx("span_last_s", [0.5, 0.9, 0.95, 0.99], 1000).cast("string").alias("span_last_s_p50_90_95_99_multi"),
     F.percentile_approx("span_to_approval_s", [0.5, 0.9, 0.95, 0.99], 1000).cast("string").alias("span_to_approval_s_p50_90_95_99"),
     sh(F.col("approved_next")).alias("sh_run_ends_in_approval")), max_rows=20,
     note="uncapped runs; span percentiles include single-decline runs (span 0) in the first column")

print("\n\n")
bundle(prefix=("R", "P1L3", "P1L4", "P1L5a", "P1L6", "D7"), exclude=("D7a_gap_counts",))   # round-2 bundle
