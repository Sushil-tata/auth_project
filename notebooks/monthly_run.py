# Databricks notebook source
# MAGIC %md
# MAGIC # Auth retry consolidation: monthly production run
# MAGIC
# MAGIC **What it does.** Runs the frozen (certified) method for one or more reporting months, with no manual edits:
# MAGIC
# MAGIC 1. picks the month: by default the **previous complete month**;
# MAGIC 2. picks the data snapshot: by default the **latest** one in the source table;
# MAGIC 3. checks the snapshot is late enough to hold the whole month plus 8 days of follow-up, and that every table
# MAGIC    the scope filter uses (source and test-card table) has that snapshot;
# MAGIC 4. writes the month's config from the template (reports only the month; loads 15 days before and 8 after for
# MAGIC    linking and NSF follow-up), recounts `EXPECTED_ROWS`;
# MAGIC 5. runs `phase2_engine` and checks the result: status, `completed` flag in the run log when writes are on;
# MAGIC 6. appends one line per month to `monthly_history.csv` (headline figures over time).
# MAGIC
# MAGIC **Schedule.** As a Databricks **job** on the **10th of every month** (month end + 8 days of follow-up must be
# MAGIC in the snapshot; the 10th leaves a margin for late loads). The job fails, and sends its failure email, when a
# MAGIC check fails or the status is not CERTIFIED, so nobody has to watch it.
# MAGIC
# MAGIC **Backfill.** Set `MONTHS` to `2025-09..2025-12` (a range) or `2025-09,2025-11` (a list). Months run one after
# MAGIC another. Rerunning a month is safe: the same config and snapshot give the same `run_id`, whose rows are
# MAGIC replaced, never duplicated.
# MAGIC
# MAGIC | Widget | Blank means | Example |
# MAGIC |---|---|---|
# MAGIC | `TEMPLATE_CONFIG_PATH` | required | the frozen certification config, outside the Git folder |
# MAGIC | `MONTHS` | previous complete month | `2025-09..2025-12` |
# MAGIC | `SNAPSHOT` | latest `DL_DATA_DT` in the source table | `2026-01-10` |
# MAGIC | `REQUIRE_CERTIFIED` | `yes`: fail unless CERTIFIED | `no` for trial runs |
# MAGIC | `TIMEOUT_MIN` | 240 | minutes per month |

# COMMAND ----------

# =========================== 1. SETTINGS ===========================
import csv, datetime as dt, json, os, sys

dbutils.widgets.text("TEMPLATE_CONFIG_PATH", "", "Frozen config template (full workspace path)")
dbutils.widgets.text("MONTHS", "", "Blank = previous month | YYYY-MM | YYYY-MM..YYYY-MM | list")
dbutils.widgets.text("SNAPSHOT", "", "Blank = latest DL_DATA_DT in the source table")
dbutils.widgets.text("REQUIRE_CERTIFIED", "yes", "yes = fail the job unless status is CERTIFIED")
dbutils.widgets.text("TIMEOUT_MIN", "240", "Timeout per month (minutes)")

TEMPLATE_PATH = dbutils.widgets.get("TEMPLATE_CONFIG_PATH").strip()
if not TEMPLATE_PATH or not os.path.isfile(TEMPLATE_PATH):
    raise FileNotFoundError(f"STOP: template config not found at {TEMPLATE_PATH!r}. Set TEMPLATE_CONFIG_PATH "
                            "(job parameter or widget) to the frozen certification config.")
REQUIRE_CERTIFIED = dbutils.widgets.get("REQUIRE_CERTIFIED").strip().lower() in ("yes", "y", "true", "1")
TIMEOUT_S = int(float(dbutils.widgets.get("TIMEOUT_MIN") or 240) * 60)

# The repository's helper module (pure Python, unit-tested): month logic and config building live there
_REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), ".."))
sys.path.insert(0, _REPO_ROOT)
import auth_retry.reporting as AR

TEMPLATE = json.load(open(TEMPLATE_PATH))
OUT_ROOT = os.path.join(os.path.dirname(os.path.abspath(TEMPLATE_PATH)), "monthly")
if OUT_ROOT.startswith(_REPO_ROOT + os.sep):
    raise ValueError("STOP: the template (and so the outputs) must be outside the Git folder")
os.makedirs(OUT_ROOT, exist_ok=True)

# "Today" in the reporting time zone, so a run just after midnight picks the right previous month
TODAY = dt.datetime.now(dt.timezone(dt.timedelta(hours=7))).date() \
    if TEMPLATE.get("EVENT_TIMEZONE") == "Asia/Bangkok" else dt.date.today()
MONTHS = AR.parse_months(dbutils.widgets.get("MONTHS"), TODAY)

SNAPSHOT = dbutils.widgets.get("SNAPSHOT").strip()
if not SNAPSHOT:
    # DL_DATA_DT is the snapshot (load date) column of the source table
    SNAPSHOT = str(spark.sql(f"SELECT max(DL_DATA_DT) AS d FROM {TEMPLATE['SOURCE_TABLE']}").first()["d"])
print(f"months: {MONTHS} | snapshot: {SNAPSHOT} | require CERTIFIED: {REQUIRE_CERTIFIED} | outputs: {OUT_ROOT}")

# Warn early if the template is not the certified one (trial runs are fine with REQUIRE_CERTIFIED = no)
if REQUIRE_CERTIFIED and not (TEMPLATE.get("CLOCK_VALIDATED") and TEMPLATE.get("HOLDOUTS_RESOLVED")):
    raise ValueError("STOP: REQUIRE_CERTIFIED is yes but the template has CLOCK_VALIDATED or HOLDOUTS_RESOLVED "
                     "false, so the status cannot be CERTIFIED. Use the certification config, or set REQUIRE_CERTIFIED = no.")

# COMMAND ----------

# =========================== 2. CHECK THE SNAPSHOT ONCE ===========================
# Every table the scope filter reads (the source and, through the sub-query, the test-card table) must have rows
# for this snapshot. Without this, a missing test-card snapshot would silently stop excluding test cards.
_tables = [TEMPLATE["SOURCE_TABLE"]] + [t for t in AR.tables_in_filter(TEMPLATE["SCOPE_FILTER_SQL"])
                                        if t != TEMPLATE["SOURCE_TABLE"]]
for _t in _tables:
    _n = spark.sql(f"SELECT count(*) AS n FROM {_t} WHERE DL_DATA_DT = '{SNAPSHOT}'").first()["n"]
    print(f"snapshot {SNAPSHOT} in {_t}: {_n:,} rows")
    if _n == 0:
        raise ValueError(f"STOP: table {_t} has no rows for snapshot {SNAPSHOT}. Pick another SNAPSHOT.")

# COMMAND ----------

# =========================== 3. RUN EACH MONTH ===========================
results = []
for month in MONTHS:
    out_dir = os.path.join(OUT_ROOT, month)
    os.makedirs(out_dir, exist_ok=True)

    # 3a. The month's config: frozen rules from the template, only scope, snapshot and outputs change
    cfg = AR.monthly_config(TEMPLATE, month, SNAPSHOT)       # refuses a snapshot too early for this month
    cfg["EXPECTED_ROWS"] = spark.table(cfg["SOURCE_TABLE"]).where(cfg["SCOPE_FILTER_SQL"]).count()
    cfg["OUTPUT_TXT_PATH"] = os.path.join(out_dir, "summary.txt")
    cfg["SPOTCHECK_PATH"] = None                             # the spot-check is a one-off validation, not monthly
    cfg["RELEASE_CACHE_AT_END"] = True                       # free memory between months of a backfill
    cfg_path = os.path.join(out_dir, "config.json")
    json.dump(cfg, open(cfg_path, "w"), indent=2)
    print(f"\n{month}: loading {cfg['EXPECTED_ROWS']:,} rows (month plus linking and follow-up days)")

    # 3b. Run the engine (same notebook folder); its CONFIG_PATH widget is filled by this argument
    dbutils.notebook.run("./phase2_engine", TIMEOUT_S, {"CONFIG_PATH": cfg_path})

    # 3c. Read the engine's own summary and check it
    res = json.load(open(os.path.join(out_dir, "summary.json")))
    head = {r["group"]: r for r in res["headline"]}
    completed = None
    if cfg.get("WRITE_ENABLED"):
        _row = spark.sql(f"SELECT completed FROM {cfg['OUTPUT_SCHEMA']}.auth_run_log "
                         f"WHERE run_id = '{res['run_id']}'").collect()
        completed = bool(_row and _row[0]["completed"])
    results.append({"month": month, "run_id": res["run_id"], "status": res["status"], "completed": completed,
                    "snapshot": SNAPSHOT, "engine": res["engine"],
                    "gross_approval_rate": head["ALL"]["gross_approval_rate"],
                    "decision_rate_strict": head["ALL"]["decision_rate_strict"],
                    "decision_rate_scenario": head["ALL"]["decision_rate_scenario"],
                    "decision_rate_strict_excl_mit": head["ALL_EXCL_MIT"]["decision_rate_strict"],
                    "nsf_same_card_recovery_7d_strict": head["ALL"]["nsf_same_card_recovery_7d_strict"],
                    "nsf_same_card_recovery_7d_scenario": head["ALL"]["nsf_same_card_recovery_7d_scenario"],
                    "retry_share_of_declines_strict": head["ALL"]["retry_share_of_declines_strict"]})
    r = results[-1]
    print(f"{month}: status {r['status']} | completed {r['completed']} | gross {r['gross_approval_rate']:.2%} | "
          f"strict {r['decision_rate_strict']:.2%} | scenario {r['decision_rate_scenario']:.2%}")

# COMMAND ----------

# =========================== 4. HISTORY AND PASS / FAIL ===========================
# One line per month, newest run kept: the headline trend for reporting
hist_path = os.path.join(OUT_ROOT, "monthly_history.csv")
rows = {}
if os.path.isfile(hist_path):
    rows = {r["month"]: r for r in csv.DictReader(open(hist_path))}
for r in results:
    rows[r["month"]] = {k: ("" if v is None else v) for k, v in r.items()}
fields = list(results[0].keys())
with open(hist_path, "w", newline="") as fh:
    w = csv.DictWriter(fh, fieldnames=fields)
    w.writeheader()
    for m in sorted(rows):
        w.writerow({k: rows[m].get(k, "") for k in fields})
print("history:", hist_path)
display(spark.createDataFrame([{k: str(v) for k, v in rows[m].items()} for m in sorted(rows)]))

# The job fails (and emails) on any problem, so a green run means usable results
problems = [f"{r['month']}: status {r['status']}" for r in results if REQUIRE_CERTIFIED and r["status"] != "CERTIFIED"]
problems += [f"{r['month']}: run log not completed" for r in results if r["completed"] is False]
if problems:
    raise RuntimeError("Monthly run finished with problems (see each month's summary.txt):\n  " + "\n  ".join(problems))
print("All months OK.")
