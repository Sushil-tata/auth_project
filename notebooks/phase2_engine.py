# Databricks notebook source
# MAGIC %md
# MAGIC # Auth retry consolidation: Phase 2 engine (V1)
# MAGIC
# MAGIC Builds attempts, decline episodes, purchase journeys and KPIs. **Solution A** (strict floor) or **B**
# MAGIC (hierarchical rules + state machine) is chosen in the config. Deployment-specific meanings (status codes,
# MAGIC channel labels, holdouts, windows) live only in the private config file named in the widget.
# MAGIC
# MAGIC Safeguards: no defaults (missing settings stop the run); every source row ends in the attempt table with a
# MAGIC result or an exclusion reason; CRITICAL checks block publication; results stay DIAGNOSTIC until the clock is
# MAGIC validated and held-out populations are resolved; writes are off unless `WRITE_ENABLED` is true and then
# MAGIC replace this run's rows (no appends of duplicates).
# MAGIC
# MAGIC | Cell | Purpose |
# MAGIC |---|---|
# MAGIC | 1 | Config and run identity |
# MAGIC | 2 | Base view (same column conventions as the Phase 1 base view) |
# MAGIC | 3 | Outcome, lifecycle, channel, merchant, holdout, exclusions |
# MAGIC | 4 | Retry state machine per match key |
# MAGIC | 5 | L3 tags (possible retries, never consolidated) |
# MAGIC | 6 | Attempt, episode and journey tables |
# MAGIC | 7 | KPIs and reconciliation |
# MAGIC | 8 | Checks, publication status, output |
# MAGIC | 9 | Headline (plain metric names), merchant-category diagnostic, optional spot-check sample, summaries |

# COMMAND ----------

# =========================== 1. CONFIG AND RUN IDENTITY ===========================
ENGINE_VERSION = "phase2-v1.3"   # bump on every notebook logic change: run_id hashes it, not the notebook text

import json, os, sys
import pandas as pd
from pyspark.sql import functions as F, Window as W, types as T

dbutils.widgets.text("CONFIG_PATH", "", "Config JSON (full workspace path)")
CONFIG_PATH = dbutils.widgets.get("CONFIG_PATH").strip()
if not CONFIG_PATH or not os.path.isfile(CONFIG_PATH):
    raise FileNotFoundError(f"STOP: config not found at {CONFIG_PATH!r}. Enter the full /Workspace/... path in the widget.")
with open(CONFIG_PATH) as _fh:
    CFG = json.load(_fh)

# Pure-Python modules from the repo (state machine, config checks), shipped to workers by value
_REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), ".."))
sys.path.insert(0, _REPO_ROOT)
import auth_retry.state_machine as SM
import auth_retry.config as AC
import auth_retry.reporting as AR
try:
    from pyspark import cloudpickle as _cp
    _cp.register_pickle_by_value(SM)
except Exception as _e:
    print("register_pickle_by_value unavailable:", type(_e).__name__, "- workers must be able to import auth_retry")

_problems = AC.validate_config(CFG)
if _problems:
    raise ValueError("STOP: config missing or invalid (no defaults by design):\n  " + "\n  ".join(_problems))
MERCHANT_KEY_QUALITY_SQL = CFG.get("MERCHANT_KEY_QUALITY_SQL")   # optional: 'FULL' | 'DESCRIPTOR_ONLY'
EXTRA_SENSITIVE_COLUMNS = CFG.get("SENSITIVE_COLUMNS", [])       # optional: more columns never written
LIMITS = SM.make_limits(CFG["WINDOWS"])

# Event time is interpreted explicitly in the configured zone (brief 15.10): calendar dates, the same-date
# rules and month attribution all depend on it, so it is never left to the cluster default.
spark.conf.set("spark.sql.session.timeZone", CFG["EVENT_TIMEZONE"])

# run_id = hash(parameters + input snapshot + code version), no wall clock (brief 15.11)
_code_files = [os.path.join(_REPO_ROOT, "auth_retry", f) for f in ("state_machine.py", "config.py")]
CODE_HASH = AC.code_digest(open(p, "rb").read() for p in _code_files)
try:
    INPUT_VERSION = str(spark.sql(f"DESCRIBE HISTORY {CFG['SOURCE_TABLE']} LIMIT 1").first()["version"])
except Exception as _e:   # not a Delta table, or no history access: the snapshot filter still identifies the input
    INPUT_VERSION = None
    print("source table version unavailable:", type(_e).__name__)
_cfg_json = json.dumps(CFG, sort_keys=True, default=str)
RUN_ID = AC.make_run_id(CFG, ENGINE_VERSION, CODE_HASH, INPUT_VERSION)
print(f"RUN_ID {RUN_ID} | engine {ENGINE_VERSION} | code {CODE_HASH[:12]} | input version {INPUT_VERSION} | "
      f"solution {CFG['SOLUTION']} | session tz {spark.conf.get('spark.sql.session.timeZone')}")

def _require(cond, msg):
    if not cond:
        raise ValueError("STOP: " + msg)

def secs(a, b):
    return (F.expr(f"unix_micros({a})") - F.expr(f"unix_micros({b})")) / 1e6

# COMMAND ----------

# =========================== 2. BASE VIEW ===========================
# Same conventions as the Phase 1 base view, so config expressions are written once for both:
#   string columns trimmed, empty -> NULL (same name); decimals also as <COL>_dec; timestamps/dates as ts_<COL>;
#   mid_CREATED / mid_DTS / mid_LOCAL = clock value exactly midnight.
raw = spark.table(CFG["SOURCE_TABLE"])
scoped = raw.where(F.expr(CFG["SCOPE_FILTER_SQL"]))
_sel = []
for c, t in raw.dtypes:
    if t == "string":
        v = F.trim(F.col(c))
        _sel.append(F.when(v == "", F.lit(None)).otherwise(v).alias(c))
    else:
        _sel.append(F.col(c))
        if t.startswith("decimal"):
            # Amounts are matched exactly (brief 15.9): cast to decimal(38,7) only when that cannot round or
            # overflow; otherwise keep the source decimal type unchanged.
            _sel.append((F.col(c).cast("decimal(38,7)") if AC.decimal_cast_is_lossless(t, 38, 7) else F.col(c))
                        .alias(c + "_dec"))
        if t.startswith("timestamp") or t == "date":
            _sel.append(F.col(c).cast("timestamp").alias("ts_" + c))
_amt_type = dict(raw.dtypes).get("SOURCE_CURRENCY_AMOUNT", "missing")
_require(_amt_type.startswith("decimal"),
         f"SOURCE_CURRENCY_AMOUNT is {_amt_type}: exact amount matching needs a decimal source; no conversion agreed")
base = scoped.select(*_sel)
for k, c in {"CREATED": "CREATED_DATETIME", "DTS": "DATE_TIME_STAMP", "LOCAL": "LOCAL_TRANSACTION_DATE_TIME"}.items():
    if c in raw.columns:
        base = base.withColumn(f"mid_{k}", F.coalesce(F.date_format(F.col("ts_" + c), "HH:mm:ss") == "00:00:00",
                                                      F.lit(False)))
n_g0 = base.count()
print(f"Scoped rows: {n_g0:,} (expected {CFG['EXPECTED_ROWS']:,})")
_require(n_g0 == CFG["EXPECTED_ROWS"], "row count differs from EXPECTED_ROWS")

# COMMAND ----------

# =========================== 3. CLASSIFICATION AND EXCLUSIONS ===========================
OUTCOMES = {"APPROVED", "PARTIAL_APPROVED", "DECLINED", "NOT_A_DECISION", "UNKNOWN"}
CHANNELS = {"CP", "CNP_ECOM", "CNP_MOTO", "MIT", "IPP", "UNKNOWN"}
LIFECYCLES = {"OPEN", "REVERSED", "PARTIALLY_REVERSED", "UNKNOWN"}

amt = F.col("SOURCE_CURRENCY_AMOUNT_dec")
_rd_type = dict(raw.dtypes).get(CFG["REPORT_DATE_COL"], "missing")
_require(_rd_type == "date" or _rd_type.startswith("timestamp"),
         f"REPORT_DATE_COL {CFG['REPORT_DATE_COL']} is {_rd_type}: needs a date or timestamp column")
g1 = (base
      .withColumn("attempt_id", F.sha2(F.col("ID").cast("string"), 256))
      .withColumn("sort_id", F.expr("try_cast(ID AS decimal(38,0))"))
      .withColumn("event_ts", F.col("ts_" + CFG["EVENT_TS_COL"]))
      .withColumn("event_date", F.to_date("event_ts"))
      # Reporting date (scope and month attribution) is the configured scope date, not the event clock:
      # batch-stamped rows carry an event_ts on the following night.
      .withColumn("report_date", F.to_date("ts_" + CFG["REPORT_DATE_COL"]))
      .withColumn("clock_realtime", F.coalesce(F.expr(CFG["CLOCK_REALTIME_SQL"]), F.lit(False)))
      .withColumn("decision_outcome", F.coalesce(F.expr(CFG["OUTCOME_CASE_SQL"]), F.lit("UNKNOWN")))
      .withColumn("lifecycle_state", F.coalesce(F.expr(CFG["LIFECYCLE_CASE_SQL"]), F.lit("UNKNOWN")))
      .withColumn("channel_class", F.coalesce(F.expr(CFG["CHANNEL_CASE_SQL"]), F.lit("UNKNOWN")))
      .withColumn("merchant_key", F.expr(CFG["MERCHANT_KEY_SQL"]))
      .withColumn("merchant_key_quality", F.expr(MERCHANT_KEY_QUALITY_SQL) if MERCHANT_KEY_QUALITY_SQL
                  else F.when(F.col("merchant_key").isNotNull(), F.lit("FULL")))
      .withColumn("holdout", F.expr(CFG["HOLDOUT_SQL"]))
      .withColumn("is_nsf", F.coalesce(F.expr(CFG["NSF_SQL"]), F.lit(False))))

# Exclusion and link-block reasons: the SQL rules live in auth_retry/config.py (tested locally), first match wins
g1 = g1.withColumn("exclusion_reason", F.expr(AC.case_sql(AC.EXCLUSION_RULES)))
g1 = g1.withColumn("link_block_reason", F.when(F.col("exclusion_reason").isNull(),
    F.expr(AC.case_sql(AC.link_block_rules(CFG["NO_LINK_CHANNELS"], CFG["NO_LINK_MCC"])))))

# Match key = card + merchant key + exact amount + currency + channel, hashed. Keyed hash (HMAC-SHA256) when a
# secret scope is configured; otherwise a plain SHA-256, which can be brute-forced from known card ranges.
_payload = ("concat_ws('|', CARD_NUMBER, merchant_key, CAST(SOURCE_CURRENCY_AMOUNT_dec AS STRING), "
            "SOURCE_CURRENCY, channel_class)")
if CFG.get("KEY_HASH_SECRET_SCOPE"):
    _ipad, _opad = AC.hmac_pads(dbutils.secrets.get(CFG["KEY_HASH_SECRET_SCOPE"], CFG["KEY_HASH_SECRET_KEY"]).encode())
    _key_sql, KEY_HASH_MODE = AC.keyed_hash_sql(_payload, _ipad, _opad), "HMAC_SHA256"
else:
    _key_sql, KEY_HASH_MODE = f"sha2({_payload}, 256)", "SHA256_UNKEYED"
    print("WARNING: KEY_HASH_SECRET_SCOPE not set: match_key is an unkeyed SHA-256 of the card number and other "
          "fields. Set a secret scope before writing outputs that others can read.")
_linkable_now = F.col("exclusion_reason").isNull() & F.col("link_block_reason").isNull()
g1 = g1.withColumn("_key", F.when(_linkable_now, F.expr(_key_sql)))

# Oversized match keys are link-blocked (brief 15.12) and reported, never linked silently
# (group-and-join, not a window: a window would put every NULL-key row into one partition)
_key_rows = g1.where(F.col("_key").isNotNull()).groupBy("_key").agg(F.count("*").alias("key_rows"))
g1 = g1.join(_key_rows, "_key", "left")
g1 = g1.withColumn("link_block_reason", F.coalesce(
    "link_block_reason",
    F.when(F.col("_key").isNotNull(), F.expr(AC.case_sql(AC.oversized_rule(CFG["OVERSIZED_KEY_ROWS"]))))))
g1 = g1.withColumn("match_key", F.when(F.col("link_block_reason").isNull(), F.col("_key"))).drop("_key")
# Materialise expensive intermediate results ONCE. Without this, every count / check / display below re-runs the
# whole pipeline from the source table, including the Python state machine (observed: >23 h on 12M rows).
# SCRATCH_SCHEMA (optional, recommended on shared/serverless clusters): a schema you can write to; results are
# written as Delta tables auth_tmp_<name> (overwritten each run) and read back. Otherwise Spark caching is used.
_SCRATCH = CFG.get("SCRATCH_SCHEMA")

def _materialize(df, name):
    if _SCRATCH:
        _t = f"{_SCRATCH}.auth_tmp_{name}"
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(_t)
        out = spark.table(_t)
        print(f"materialised {name}: {out.count():,} rows -> {_t}")
        return out
    from pyspark import StorageLevel
    df.unpersist()            # drop a stale (e.g. cancelled) cache entry for the same plan from an earlier run
    try:
        out = df.persist(StorageLevel.MEMORY_AND_DISK)
    except Exception as _e:   # the cluster refuses caching itself (e.g. some serverless / shared modes)
        raise RuntimeError(f"STOP: cannot cache {name} on this cluster ({type(_e).__name__}: {str(_e)[:300]}). "
                           "Set SCRATCH_SCHEMA in the config to a schema you can write to.") from _e
    n = out.count()           # a failure here is a computation error, not a caching problem: let it surface as is
    print(f"materialised {name}: {n:,} rows (cached)")
    return out

g1 = _materialize(g1, "g1")

_voc = g1.groupBy("decision_outcome", "channel_class", "lifecycle_state").count().toPandas()
_bad = _voc[~_voc.decision_outcome.isin(OUTCOMES) | ~_voc.channel_class.isin(CHANNELS) | ~_voc.lifecycle_state.isin(LIFECYCLES)]
_require(_bad.empty, f"mapping produced values outside the vocabulary:\n{_bad}")

# COMMAND ----------

# =========================== 4. STATE MACHINE PER MATCH KEY ===========================
_sm_schema = T.StructType([
    T.StructField("attempt_id", T.StringType()), T.StructField("prev_attempt_id", T.StringType()),
    T.StructField("gap_s", T.DoubleType()), T.StructField("link_tier", T.StringType()),
    T.StructField("link_reason", T.StringType()), T.StructField("decline_episode_id", T.StringType()),
    T.StructField("journey_id", T.StringType()), T.StructField("duplicate_decline_flag", T.BooleanType()),
    T.StructField("adjusted_decline_count", T.IntegerType()), T.StructField("approval_count", T.IntegerType()),
    T.StructField("seq_in_journey", T.IntegerType()), T.StructField("n_max_trip", T.BooleanType()),
    T.StructField("l3_tag", T.StringType()),
])
_INCL_FIELDS = ["decline_episode_id", "journey_id", "duplicate_decline_flag", "adjusted_decline_count", "link_tier"]
_sm_schema = T.StructType(_sm_schema.fields + [
    T.StructField("incl_" + f.name, f.dataType) for f in _sm_schema.fields if f.name in _INCL_FIELDS])
_SOL, _CV, _MIT = CFG["SOLUTION"], CFG["CLOCK_VALIDATED"], CFG["MIT_RESUBMISSION_INDICATOR"]
_MCG = CFG["MIT_CYCLE_MIN_GAP_S"]
_LIM = LIMITS

# Performance: one Spark group per match key made the per-group overhead dominate (millions of tiny keys,
# observed >3 h). Keys are therefore hashed into a fixed number of buckets; each bucket is ONE pandas call that
# loops over its keys in plain Python. Results are identical: every key is still processed independently.
_N_BUCKETS = int(CFG.get("STATE_MACHINE_BUCKETS") or 2000)
_IN_COLS = ["attempt_id", "sort_id", "event_ts", "event_date", "decision_outcome", "channel_class"]

def _run_bucket(pdf):
    kw = dict(solution=_SOL, clock_validated=_CV, mit_resubmission_indicator=_MIT, mit_cycle_min_gap_s=_MCG)
    strict_rows, incl_rows = [], []
    pdf = pdf.sort_values("match_key", kind="stable")
    keys = pdf["match_key"].to_numpy()
    recs = pdf[_IN_COLS].to_dict("records")
    starts = [0] + [i for i in range(1, len(keys)) if keys[i] != keys[i - 1]] + [len(keys)]
    for a, b in zip(starts[:-1], starts[1:]):
        rows = [dict(attempt_id=r["attempt_id"], sort_id=r["sort_id"], event_ts=r["event_ts"],
                     event_date=r["event_date"], outcome=r["decision_outcome"], channel=r["channel_class"])
                for r in recs[a:b]]
        strict_rows.extend(SM.link_key(rows, _LIM, **kw))
        # sensitivity variant: also merges the pairs the strict run only tags as L3 (never the headline)
        incl_rows.extend(SM.link_key(rows, _LIM, inclusive=True, **kw))
    strict = pd.DataFrame(strict_rows, columns=SM.OUTPUT_FIELDS)
    incl = pd.DataFrame(incl_rows, columns=SM.OUTPUT_FIELDS)
    incl = incl[["attempt_id"] + _INCL_FIELDS].rename(columns={f: "incl_" + f for f in _INCL_FIELDS})
    out = strict.merge(incl, on="attempt_id", how="left", validate="one_to_one")
    return out[[f.name for f in _sm_schema.fields]]

linkable = (g1.where(F.col("match_key").isNotNull())
            .select("match_key", *_IN_COLS)
            .withColumn("_bucket", F.pmod(F.xxhash64("match_key"), F.lit(_N_BUCKETS))))
episodes = linkable.groupBy("_bucket").applyInPandas(_run_bucket, schema=_sm_schema)
episodes = _materialize(episodes, "episodes")

# COMMAND ----------

# =========================== 5. L3 TAGS (possible retries; never consolidated) ===========================
# NSF decline followed by a LOWER amount, same card + merchant + currency, within that channel's W_SPAN.
_span = F.create_map(*[x for ch, lim in LIMITS.items() for x in (F.lit(ch), F.lit(float(lim.w_span_s)))])
cm = W.partitionBy("CARD_NUMBER", "merchant_key").orderBy("event_ts", "ID")
l3_nsf = (g1.where(F.col("exclusion_reason").isNull() & F.col("merchant_key").isNotNull() & F.col("clock_realtime"))
          .withColumn("next_attempt_id", F.lead("attempt_id").over(cm))
          .withColumn("next_amt", F.lead("SOURCE_CURRENCY_AMOUNT_dec").over(cm))
          .withColumn("next_ccy", F.lead("SOURCE_CURRENCY").over(cm))
          .withColumn("next_ts", F.lead("event_ts").over(cm))
          .where((F.col("decision_outcome") == "DECLINED") & F.col("is_nsf")
                 & (F.col("next_ccy") == F.col("SOURCE_CURRENCY")) & (F.col("next_amt") < amt)
                 & (secs("next_ts", "event_ts") <= _span[F.col("channel_class")]))
          .select(F.col("next_attempt_id").alias("attempt_id"), F.col("attempt_id").alias("prev_attempt_id"),
                  secs("next_ts", "event_ts").alias("gap_s"), F.lit("L3").alias("link_tier"),
                  F.lit("NSF_LOWER_AMOUNT_FOLLOW_ON").alias("link_reason")))
l3_sm = (episodes.where(F.col("l3_tag").isNotNull())
         .select("attempt_id", "prev_attempt_id", "gap_s", F.lit("L3").alias("link_tier"),
                 F.col("l3_tag").alias("link_reason")))
possible_follow_on = l3_nsf.unionByName(l3_sm)

# COMMAND ----------

# =========================== 6. ATTEMPT, EPISODE AND JOURNEY TABLES ===========================
_elig = F.col("exclusion_reason").isNull()
_is_dec = F.col("decision_outcome") == "DECLINED"
_is_app = F.col("decision_outcome").isin("APPROVED", "PARTIAL_APPROVED")
attempts = (g1.join(episodes.drop("l3_tag"), "attempt_id", "left")
            .withColumn("oversized_key", F.coalesce(F.col("link_block_reason") == "oversized_key", F.lit(False)))
            .withColumn("journey_id", F.when(_elig, F.coalesce("journey_id", F.sha2(F.concat("attempt_id", F.lit("|J")), 256))))
            .withColumn("decline_episode_id", F.when(_elig & _is_dec,
                        F.coalesce("decline_episode_id", F.sha2(F.concat("attempt_id", F.lit("|E")), 256))))
            .withColumn("adjusted_decline_count", F.when(_elig & _is_dec, F.coalesce("adjusted_decline_count", F.lit(1))).otherwise(0))
            .withColumn("approval_count", F.when(_elig & _is_app, 1).otherwise(0))
            .withColumn("duplicate_decline_flag", F.coalesce("duplicate_decline_flag", F.lit(False)))
            .withColumn("n_max_trip", F.coalesce("n_max_trip", F.lit(False)))
            .withColumn("link_tier", F.when(_elig, F.coalesce("link_tier", F.lit("L4"))))
            # inclusive (sensitivity) variant: unlinked eligible rows are their own episode / journey, as in strict
            .withColumn("incl_adjusted_decline_count",
                        F.when(_elig & _is_dec, F.coalesce("incl_adjusted_decline_count", F.lit(1))).otherwise(0))
            .withColumn("incl_duplicate_decline_flag", F.coalesce("incl_duplicate_decline_flag", F.lit(False)))
            .withColumn("incl_link_tier", F.when(_elig, F.coalesce("incl_link_tier", F.lit("L4"))))
            .withColumn("incl_journey_id", F.when(_elig, F.coalesce("incl_journey_id", "journey_id")))
            .withColumn("in_scope", F.col("report_date").between(F.lit(CFG["SCOPE_START"]).cast("date"),
                                                                  F.lit(CFG["SCOPE_END"]).cast("date")))
            .withColumn("run_id", F.lit(RUN_ID)))
attempts = _materialize(attempts, "attempts")

episode_tbl = (attempts.where(F.col("decline_episode_id").isNotNull())
    .groupBy("decline_episode_id", "journey_id")
    .agg(F.min("event_ts").alias("episode_start_ts"), F.max("event_ts").alias("episode_end_ts"),
         F.count("*").alias("n_declines"), F.min_by("RESPONSE_CODE", "event_ts").alias("first_response_code"),
         F.max_by("RESPONSE_CODE", "event_ts").alias("last_response_code"),
         F.collect_set("RESPONSE_CODE").alias("all_response_codes"),
         F.min_by("is_nsf", "event_ts").alias("first_is_nsf"), F.max(F.col("is_nsf").cast("int")).alias("any_nsf"),
         F.max_by("is_nsf", "event_ts").alias("last_is_nsf"), F.first("channel_class").alias("channel_class"),
         F.max(F.col("n_max_trip").cast("int")).alias("n_max_trip"))
    .withColumn("run_id", F.lit(RUN_ID)))

_data_end = attempts.agg(F.max("event_ts")).first()[0]
journey_tbl = (attempts.where(F.col("journey_id").isNotNull())
    .groupBy("journey_id")
    .agg(F.min("event_ts").alias("journey_start_ts"), F.max("event_ts").alias("journey_end_ts"),
         F.min_by("report_date", "event_ts").alias("journey_report_date"),
         F.count("*").alias("n_attempts"), F.sum("adjusted_decline_count").alias("n_episodes"),
         F.sum(_is_dec.cast("int")).alias("n_declines"), F.max("approval_count").alias("eventually_approved"),
         F.min_by("decision_outcome", "event_ts").alias("first_outcome"),
         F.min_by("is_nsf", "event_ts").alias("first_is_nsf"),
         F.min_by("SOURCE_CURRENCY_AMOUNT_dec", "event_ts").alias("first_source_amount"),
         F.first("SOURCE_CURRENCY").alias("source_currency"),
         F.min_by("CARDHOLDER_BILLING_AMOUNT_dec", "event_ts").alias("first_billing_amount"),
         F.max(F.when(F.col("approval_count") == 1, F.col("lifecycle_state"))).alias("approval_lifecycle"),
         F.first("channel_class").alias("channel_class"), F.first("TRANSACTION_TYPE").alias("transaction_type"),
         F.max(F.col("oversized_key").cast("int")).alias("oversized_key"))
    .withColumn("first_attempt_approved", (F.col("first_outcome") != "DECLINED").cast("int"))
    .withColumn("report_month", F.date_trunc("month", "journey_report_date"))
    .withColumn("horizon_observed", (F.lit(_data_end).cast("timestamp").cast("long")
                                     - F.col("journey_start_ts").cast("long")) >= CFG["H_RECOVERY_S"])
    .withColumn("run_id", F.lit(RUN_ID)))

# COMMAND ----------

# =========================== 7. KPIs AND RECONCILIATION ===========================
a = attempts.where("in_scope AND exclusion_reason IS NULL").withColumn("month", F.date_trunc("month", "report_date"))
_att = a.groupBy("month", "channel_class").agg(
    F.sum("approval_count").alias("A"), F.sum(_is_dec.cast("int")).alias("D_gross"),
    F.sum("adjusted_decline_count").alias("E"), F.sum(F.col("duplicate_decline_flag").cast("int")).alias("D_merged"),
    F.sum((_is_dec & F.col("is_nsf")).cast("int")).alias("D_nsf"),
    F.sum("incl_adjusted_decline_count").alias("E_incl"),
    F.sum(F.col("incl_duplicate_decline_flag").cast("int")).alias("D_merged_incl"),
    F.count("*").alias("rows_eligible"), F.sum(F.col("oversized_key").cast("int")).alias("rows_oversized"),
    F.sum((_is_dec & F.col("oversized_key")).cast("int")).alias("D_oversized"))
j = journey_tbl.where(F.col("journey_report_date").between(F.lit(CFG["SCOPE_START"]).cast("date"),
                                                          F.lit(CFG["SCOPE_END"]).cast("date")))
_jr = j.groupBy(F.col("report_month").alias("month"), "channel_class").agg(
    F.count("*").alias("J"), F.sum("first_attempt_approved").alias("J_first_approved"),
    F.sum(F.col("horizon_observed").cast("int")).alias("J_obs"),
    F.sum(F.when(F.col("horizon_observed"), F.col("eventually_approved")).otherwise(0)).alias("J_obs_approved"),
    F.sum((F.col("first_is_nsf") & F.col("horizon_observed")).cast("int")).alias("J_nsf_obs"),
    F.sum(F.when(F.col("first_is_nsf") & F.col("horizon_observed"), F.col("eventually_approved")).otherwise(0)).alias("J_nsf_recovered"),
    F.sum(F.when(F.col("first_outcome") == "DECLINED", F.col("first_billing_amount"))).alias("declined_opportunity_billing_amt"))
# Inclusive journeys (sensitivity only): journeys formed when L3-tagged pairs are also merged. Needed because MIT
# never links in the strict run, so strict NSF recovery for MIT is 0 by construction, not by behaviour.
_ji = (attempts.where(F.col("incl_journey_id").isNotNull()).groupBy("incl_journey_id")
       .agg(F.min("event_ts").alias("_start"), F.min_by("report_date", "event_ts").alias("_rd"),
            F.min_by("is_nsf", "event_ts").alias("_nsf"), F.max("approval_count").alias("_appr"),
            F.first("channel_class").alias("channel_class"))
       .withColumn("_obs", (F.lit(_data_end).cast("timestamp").cast("long") - F.col("_start").cast("long"))
                   >= CFG["H_RECOVERY_S"])
       .where(F.col("_rd").between(F.lit(CFG["SCOPE_START"]).cast("date"), F.lit(CFG["SCOPE_END"]).cast("date")))
       .groupBy(F.date_trunc("month", "_rd").alias("month"), "channel_class")
       .agg(F.count("*").alias("J_incl"), F.sum(F.col("_obs").cast("int")).alias("J_obs_incl"),
            F.sum(F.when(F.col("_obs"), F.col("_appr")).otherwise(0)).alias("J_obs_approved_incl"),
            F.sum((F.col("_nsf") & F.col("_obs")).cast("int")).alias("J_nsf_obs_incl"),
            F.sum(F.when(F.col("_nsf") & F.col("_obs"), F.col("_appr")).otherwise(0)).alias("J_nsf_recovered_incl")))
_div = lambda n, d: F.when(F.col(d) > 0, F.col(n) / F.col(d))
kpi = (_att.join(_jr, ["month", "channel_class"], "full").join(_ji, ["month", "channel_class"], "full")
       .withColumn("gross_approval_rate", F.col("A") / (F.col("A") + F.col("D_gross")))
       .withColumn("eaar", F.col("A") / (F.col("A") + F.col("E")))
       # sensitivity only: also merges L3-tagged pairs; publication_status applies to the strict eaar
       .withColumn("eaar_inclusive", F.col("A") / (F.col("A") + F.col("E_incl")))
       .withColumn("eaar_band_pp", (F.col("eaar_inclusive") - F.col("eaar")) * 100)
       .withColumn("oversized_row_share", _div("rows_oversized", "rows_eligible"))
       .withColumn("oversized_decline_share", _div("D_oversized", "D_gross"))
       .withColumn("first_attempt_journey_rate", _div("J_first_approved", "J"))
       .withColumn("eventual_journey_success", _div("J_obs_approved", "J_obs"))
       .withColumn("nsf_recovery_rate", _div("J_nsf_recovered", "J_nsf_obs"))
       .withColumn("eventual_journey_success_inclusive", _div("J_obs_approved_incl", "J_obs_incl"))
       .withColumn("nsf_recovery_rate_inclusive", _div("J_nsf_recovered_incl", "J_nsf_obs_incl"))
       .withColumn("run_id", F.lit(RUN_ID)).withColumn("solution", F.lit(_SOL)))

# Outcome-mapping coverage (brief 15.3): every row, by mapped outcome
outcome_coverage = spark.createDataFrame(pd.DataFrame(AC.coverage_rows(
    {r["decision_outcome"]: r["count"] for r in g1.groupBy("decision_outcome").count().collect()}))) \
    .withColumn("run_id", F.lit(RUN_ID))

reconciliation = (attempts.groupBy(F.coalesce("exclusion_reason", F.lit("eligible")).alias("exclusion_reason"),
                                   F.coalesce("link_block_reason", F.lit("-")).alias("link_block_reason"),
                                   "channel_class", "decision_outcome")
                  .agg(F.count("*").alias("rows"), F.sum("SOURCE_CURRENCY_AMOUNT_dec").alias("source_amount_sum"))
                  .withColumn("run_id", F.lit(RUN_ID)))

# COMMAND ----------

# =========================== 8. CHECKS, PUBLICATION STATUS, OUTPUT ===========================
checks = []
def check(name, ok, level, detail=""):
    checks.append((name, "PASS" if ok else "FAIL", level, str(detail)))
    print(f"[{'PASS' if ok else 'FAIL'}][{level}] {name} {detail}")

n_att = attempts.count()
check("every source row is in the attempt table", n_att == n_g0, "CRITICAL", f"g0={n_g0} attempts={n_att}")
check("ID unique", attempts.select("ID").distinct().count() == n_att, "CRITICAL")
_t = a.agg(F.sum(_is_dec.cast("int")).alias("d"), F.sum("adjusted_decline_count").alias("e"),
           F.sum(F.col("duplicate_decline_flag").cast("int")).alias("m")).first()
check("declines = episodes + merged retries", _t["d"] == _t["e"] + _t["m"], "CRITICAL", dict(_t.asDict()))
_ti = a.agg(F.sum(_is_dec.cast("int")).alias("d"), F.sum("incl_adjusted_decline_count").alias("e"),
            F.sum(F.col("incl_duplicate_decline_flag").cast("int")).alias("m")).first()
check("inclusive: declines = episodes + merged retries", _ti["d"] == _ti["e"] + _ti["m"], "CRITICAL", dict(_ti.asDict()))
check("no episode contains an approval",
      attempts.where(F.col("decline_episode_id").isNotNull() & (F.col("approval_count") == 1)).limit(1).count() == 0, "CRITICAL")
check("at most one approval per journey",
      attempts.groupBy("journey_id").agg(F.sum("approval_count").alias("x")).where("x > 1").limit(1).count() == 0, "CRITICAL")
check("inclusive: at most one approval per journey",
      attempts.groupBy("incl_journey_id").agg(F.sum("approval_count").alias("x")).where("x > 1").limit(1).count() == 0, "CRITICAL")
_unk = attempts.where("exclusion_reason = 'unknown_outcome'").count() / max(n_att, 1)
check(f"UNKNOWN outcome share <= {CFG['UNKNOWN_MAX_SHARE']:.2%}", _unk <= CFG["UNKNOWN_MAX_SHARE"], "CRITICAL", f"{_unk:.4%}")
_info = attempts.agg(
    F.sum((F.col("channel_class") == "UNKNOWN").cast("int")).alias("channel_unknown"),
    F.sum(F.col("exclusion_reason").startswith("holdout_").cast("int")).alias("held_out"),
    F.sum((F.col("link_block_reason") == "clock_not_realtime").cast("int")).alias("clock_not_realtime"),
    F.sum(F.col("oversized_key").cast("int")).alias("rows_in_oversized_keys"),
    F.sum(F.col("n_max_trip").cast("int")).alias("n_max_trips"),
    F.sum(F.col("report_date").isNull().cast("int")).alias("no_report_date_not_in_kpis")).first().asDict()
for k, v in _info.items():
    check(f"info: {k}", True, "INFO", v)
check("info: L3 possible follow-ons", True, "INFO", possible_follow_on.count())
_ov = a.agg(F.count("*").alias("rows"), F.sum(F.col("oversized_key").cast("int")).alias("rows_ov"),
            F.sum(_is_dec.cast("int")).alias("dec"), F.sum((_is_dec & F.col("oversized_key")).cast("int")).alias("dec_ov")).first()
check(f"info: oversized keys (> {CFG['OVERSIZED_KEY_ROWS']} rows) link-blocked: share of eligible rows / declines", True,
      "INFO", f"{(_ov['rows_ov'] or 0) / max(_ov['rows'] or 0, 1):.4%} / {(_ov['dec_ov'] or 0) / max(_ov['dec'] or 0, 1):.4%}")
check("info: match_key hash", KEY_HASH_MODE == "HMAC_SHA256", "INFO",
      KEY_HASH_MODE + ("" if KEY_HASH_MODE == "HMAC_SHA256" else " (WARNING: set KEY_HASH_SECRET_SCOPE)"))

_critical_fail = [c for c in checks if c[2] == "CRITICAL" and c[1] == "FAIL"]
_reasons = []
if _critical_fail: _reasons.append("critical check failed")
if not CFG["CLOCK_VALIDATED"]: _reasons.append("event clock not validated")
if not CFG["HOLDOUTS_RESOLVED"]: _reasons.append("held-out populations not resolved")
PUBLICATION_STATUS = "BLOCKED" if _critical_fail else ("DIAGNOSTIC" if _reasons else "CERTIFIED")
print(f"\nPUBLICATION STATUS: {PUBLICATION_STATUS} {('- ' + '; '.join(_reasons)) if _reasons else ''}")
kpi = (kpi.withColumn("publication_status", F.lit(PUBLICATION_STATUS))
          .withColumn("publication_status_applies_to", F.lit("eaar (strict); eaar_inclusive is sensitivity only")))
dq = spark.createDataFrame(checks, "check STRING, status STRING, level STRING, detail STRING").withColumn("run_id", F.lit(RUN_ID))
def _run_log(completed):
    # completed=False is written before the tables, True only after every table is written: a run whose log row
    # still says False was interrupted (e.g. the cluster died) and its rows must not be used. Rerun to complete it.
    return spark.createDataFrame([(RUN_ID, ENGINE_VERSION, _cfg_json, PUBLICATION_STATUS, completed)],
                                 "run_id STRING, engine_version STRING, config_json STRING, "
                                 "publication_status STRING, completed BOOLEAN")
run_log = _run_log(False)

display(kpi.orderBy("month", "channel_class"))
display(reconciliation.orderBy(F.desc("rows")))
display(outcome_coverage)
display(dq)

# COMMAND ----------

# =========================== 9. HEADLINE, MERCHANT DIAGNOSTIC, SPOT-CHECK SAMPLE ===========================
# Headline in plain names (see auth_retry/reporting.py): decision-level rates (retries collapsed) and purchase-level
# rates (journeys), strict and scenario, recomputed from summed counts.
headline_rows = AR.headline(kpi.toPandas().to_dict("records"))
headline_pdf = pd.DataFrame(headline_rows)
display(spark.createDataFrame(headline_pdf.astype(object).where(headline_pdf.notna(), None)))

# Merchant-category over-merging diagnostic: where identical APPROVED purchases often repeat within the channel's
# gap limit, merged declines at that merchant category may be separate purchases rather than retries.
_gapmap = F.create_map(*[x for ch, lim in LIMITS.items() for x in (F.lit(ch), F.lit(float(lim.w_gap_s)))])
_mk = W.partitionBy("match_key").orderBy("event_ts", "sort_id")
_mm = (a.where(F.col("match_key").isNotNull())
       .withColumn("_prev_out", F.lag("decision_outcome").over(_mk))
       .withColumn("_prev_ts", F.lag("event_ts").over(_mk))
       .withColumn("_rep_appr", F.coalesce(_is_app & F.col("_prev_out").isin("APPROVED", "PARTIAL_APPROVED")
                                           & (secs("event_ts", "_prev_ts") <= _gapmap[F.col("channel_class")]),
                                           F.lit(False))))
_mcc_col = F.col("MERCHANT_CATEGORY_CODE") if "MERCHANT_CATEGORY_CODE" in a.columns else F.lit(None)
_aggs = [F.sum(_is_dec.cast("int")).alias("declines"),
         F.sum(F.col("duplicate_decline_flag").cast("int")).alias("merged_declines"),
         F.sum(_is_app.cast("int")).alias("approvals"), F.sum(F.col("_rep_appr").cast("int")).alias("repeat_approvals")]
_chan_base = (_mm.groupBy("channel_class").agg(*_aggs)
              .select("channel_class", (F.col("repeat_approvals") / F.col("approvals")).alias("channel_repeat_share")))
merchant_diag = (_mm.groupBy("channel_class", _mcc_col.alias("mcc")).agg(*_aggs)
                 .join(_chan_base, "channel_class", "left")
                 .withColumn("merge_share", _div("merged_declines", "declines"))
                 .withColumn("repeat_approval_share", _div("repeat_approvals", "approvals"))
                 .withColumn("flag", F.when((F.col("merged_declines") >= 100)
                                            & (F.col("repeat_approval_share") > 3 * F.col("channel_repeat_share")),
                                            F.lit("REVIEW: identical approved purchases common"))))
merchant_diag_top = merchant_diag.where(F.col("merged_declines") > 0).orderBy(F.desc("merged_declines")).limit(60)
display(merchant_diag_top)

# Spot-check sample (optional, INTERNAL ONLY: contains merchant names, card last 4 digits and timestamps).
# Stratified pairs (attempt + the attempt before it on the same match key) for human review of linking decisions.
if CFG.get("SPOTCHECK_PATH"):
    _sp = os.path.abspath(CFG["SPOTCHECK_PATH"])
    _require(not _sp.startswith(_REPO_ROOT + os.sep), "SPOTCHECK_PATH must be outside the Git folder")
    _sizes = CFG.get("SPOTCHECK_SIZES") or {"CP_linked": 50, "CNP_ECOM_linked": 60, "CNP_MOTO_linked": 30,
                                            "mit_scenario_linked": 90, "cross_date_scenario_linked": 20,
                                            "near_boundary_linked": 25, "near_miss_not_linked": 25}
    _lim = _gapmap[F.col("channel_class")]
    _cand = (attempts.where("in_scope AND exclusion_reason IS NULL AND prev_attempt_id IS NOT NULL")
             .withColumn("stratum",
                 F.when((F.col("link_reason") == "GAP_EXCEEDED") & (F.col("gap_s") <= 2 * _lim), "near_miss_not_linked")
                  .when((F.col("link_tier") == "L2") & (F.col("gap_s") > 0.5 * _lim), "near_boundary_linked")
                  .when(F.col("link_tier") == "L2", F.concat(F.col("channel_class"), F.lit("_linked")))
                  .when((F.col("incl_link_tier") == "L3") & (F.col("channel_class") == "MIT"), "mit_scenario_linked")
                  .when(F.col("incl_link_tier") == "L3", "cross_date_scenario_linked")))
    _n = F.create_map(*[x for k, v in _sizes.items() for x in (F.lit(k), F.lit(int(v)))])
    _pick = (_cand.where(F.col("stratum").isNotNull())
             .withColumn("_r", F.row_number().over(W.partitionBy("stratum").orderBy(F.sha2(F.concat("attempt_id", F.lit("|spot")), 256))))
             .where(F.col("_r") <= F.coalesce(_n[F.col("stratum")], F.lit(0))))
    _c = lambda n: F.col(n) if n in attempts.columns else F.lit(None).cast("string")
    _prev = attempts.select(F.col("attempt_id").alias("prev_attempt_id"), F.col("event_ts").alias("prev_time"),
                            F.col("decision_outcome").alias("prev_outcome"), _c("RESPONSE_CODE").alias("prev_response"),
                            F.col("SOURCE_CURRENCY_AMOUNT_dec").alias("prev_amount"))
    spot = (_pick.join(_prev, "prev_attempt_id", "left")
            .select("stratum", F.col("_r").alias("pair_no"), "channel_class",
                    F.substring(_c("CARD_NUMBER"), -4, 4).alias("card_last4"),
                    _c("CARD_ACCEPTOR_NAMELOCATION").alias("merchant_name"), _c("MERCHANT_ID").alias("merchant_id"),
                    _c("MERCHANT_CATEGORY_CODE").alias("mcc"), F.col("SOURCE_CURRENCY_AMOUNT_dec").alias("amount"),
                    "prev_amount", _c("SOURCE_CURRENCY").alias("currency"),
                    "prev_time", "prev_outcome", "prev_response",
                    F.col("event_ts").alias("time"), F.col("decision_outcome").alias("outcome"),
                    _c("RESPONSE_CODE").alias("response"), F.round(F.col("gap_s") / 60, 1).alias("gap_minutes"),
                    "link_tier", "incl_link_tier", "link_reason", "prev_attempt_id", "attempt_id",
                    F.lit("").alias("reviewer_label (retry / likely_retry / separate_purchase / unclear)"),
                    F.lit("").alias("reviewer_note"))
            .orderBy("stratum", "pair_no"))
    spot.toPandas().to_csv(_sp, index=False)
    print(f"spot-check sample written to {_sp} - INTERNAL ONLY (merchant names, card last 4 digits); do not share outside your organisation")

# Aggregates-only text summary to download and share (no card or account data in these tables)
if CFG.get("OUTPUT_TXT_PATH"):
    _parts = [f"=== Phase 2 output | run_id={RUN_ID} | engine={ENGINE_VERSION} | status={PUBLICATION_STATUS} | "
              f"solution={CFG['SOLUTION']} | scope={CFG['SCOPE_START']}..{CFG['SCOPE_END']} ==="]
    for _n, _d in [("HEADLINE", headline_pdf), ("KPI", kpi.orderBy("month", "channel_class").toPandas()),
                   ("MERCHANT_DIAGNOSTIC_TOP60", merchant_diag_top.toPandas()),
                   ("RECONCILIATION", reconciliation.toPandas()), ("OUTCOME_COVERAGE", outcome_coverage.toPandas()),
                   ("CHECKS", dq.toPandas())]:
        _parts.append(f"\n### {_n}\n" + _d.to_csv(index=False))
    with open(CFG["OUTPUT_TXT_PATH"], "w") as _fh:
        _fh.write("\n".join(_parts))
    _jp = os.path.splitext(CFG["OUTPUT_TXT_PATH"])[0] + ".json"
    with open(_jp, "w") as _fh:
        json.dump({"run_id": RUN_ID, "engine": ENGINE_VERSION, "status": PUBLICATION_STATUS,
                   "solution": CFG["SOLUTION"], "scope": [CFG["SCOPE_START"], CFG["SCOPE_END"]],
                   "windows": CFG["WINDOWS"], "headline": headline_rows}, _fh, indent=2, default=str)
    print("summary written to", CFG["OUTPUT_TXT_PATH"], "and", _jp)

def _write(df, name):
    full = f"{CFG['OUTPUT_SCHEMA']}.{name}"
    if spark.catalog.tableExists(full):
        df.write.format("delta").mode("overwrite").option("replaceWhere", f"run_id = '{RUN_ID}'").saveAsTable(full)
    else:
        df.write.format("delta").saveAsTable(full)

# Raw card and account numbers never leave this notebook (written tables keep match_key / attempt_id only)
attempts_out = attempts.select(*AC.output_columns(attempts.columns, EXTRA_SENSITIVE_COLUMNS))
for _name, _df in [("attempts", attempts_out), ("episodes", episode_tbl), ("journeys", journey_tbl), ("kpi", kpi),
                   ("reconciliation", reconciliation), ("possible_follow_on", possible_follow_on),
                   ("outcome_coverage", outcome_coverage)]:
    _leak = set(_df.columns) - set(AC.output_columns(_df.columns, EXTRA_SENSITIVE_COLUMNS))
    _require(not _leak, f"output {_name} would carry sensitive columns {sorted(_leak)}")

if CFG["WRITE_ENABLED"]:
    _write(dq, "auth_dq_log"); _write(run_log, "auth_run_log")
    _require(not _critical_fail, "critical checks failed: only the DQ log and run log were written")
    for name, df in [("auth_g1_attempt", attempts_out),("auth_link_edge", possible_follow_on.withColumn("run_id", F.lit(RUN_ID))),
                     ("auth_decline_episode", episode_tbl), ("auth_g2_journey", journey_tbl),
                     ("auth_kpi_monthly", kpi), ("auth_reconciliation", reconciliation),
                     ("auth_outcome_coverage", outcome_coverage)]:
        _write(df, name)
    _write(_run_log(True), "auth_run_log")     # completion marker: written last
    print("written to", CFG["OUTPUT_SCHEMA"], "| run", RUN_ID, "marked completed")
else:
    print("WRITE_ENABLED is false: nothing written.")

# Free cluster memory when this notebook is run by a driver (e.g. phase3_sensitivity) many times in a row
if CFG.get("RELEASE_CACHE_AT_END"):
    for _d in (attempts, episodes, g1):
        _d.unpersist()
    print("cache released")
