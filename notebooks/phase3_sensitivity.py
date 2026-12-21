# Databricks notebook source
# MAGIC %md
# MAGIC # Auth retry consolidation: Phase 3 sensitivity and out-of-time runs
# MAGIC
# MAGIC Runs `phase2_engine` several times from one base config and collects the headline results into one table:
# MAGIC
# MAGIC * **windows**: one-at-a-time changes around the base windows (card present 5/15/60 min; online and MOTO
# MAGIC   1/6/12 h; recurring 1/3/7 days; max declines merged 5/15). Variants are defined in `auth_retry/reporting.py`.
# MAGIC * **oot**: the same rules on another period (out-of-time check). The row count is recounted for that period.
# MAGIC
# MAGIC Writes are always off for these runs. Each run writes `<name>.txt` / `<name>.json` summaries (aggregates only)
# MAGIC into a `sensitivity` folder next to the base config; `sensitivity_summary.txt` collects them. Finished runs
# MAGIC are skipped on a rerun, so the notebook can be restarted after a failure.
# MAGIC
# MAGIC Run it as a **job** (Workflows) so it is not cancelled by notebook activity.

# COMMAND ----------

import json, os, sys, copy
from concurrent.futures import ThreadPoolExecutor
import pandas as pd

dbutils.widgets.text("BASE_CONFIG_PATH", "", "Base config JSON (full workspace path)")
dbutils.widgets.text("RUN_SET", "all", "windows | oot | all | comma-separated variant names")
dbutils.widgets.text("OOT_START", "2025-09-01", "Out-of-time start (YYYY-MM-DD)")
dbutils.widgets.text("OOT_END", "2025-11-30", "Out-of-time end (YYYY-MM-DD)")
dbutils.widgets.text("MAX_PARALLEL", "1", "Engine runs at the same time")
dbutils.widgets.text("TIMEOUT_MIN", "240", "Timeout per engine run (minutes)")

BASE_CONFIG_PATH = dbutils.widgets.get("BASE_CONFIG_PATH").strip()
if not BASE_CONFIG_PATH or not os.path.isfile(BASE_CONFIG_PATH):
    raise FileNotFoundError(f"STOP: base config not found at {BASE_CONFIG_PATH!r}")
RUN_SET = [x.strip() for x in dbutils.widgets.get("RUN_SET").split(",") if x.strip()]
MAX_PARALLEL = max(1, int(dbutils.widgets.get("MAX_PARALLEL")))
TIMEOUT_S = int(float(dbutils.widgets.get("TIMEOUT_MIN")) * 60)

_REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), ".."))
sys.path.insert(0, _REPO_ROOT)
import auth_retry.reporting as AR

BASE = json.load(open(BASE_CONFIG_PATH))
OUT_DIR = os.path.join(os.path.dirname(os.path.abspath(BASE_CONFIG_PATH)), "sensitivity")
if OUT_DIR.startswith(_REPO_ROOT + os.sep):
    raise ValueError("STOP: the base config (and so the output folder) must be outside the Git folder")
os.makedirs(OUT_DIR, exist_ok=True)
print("outputs:", OUT_DIR)

# COMMAND ----------

# Build the variant configs
variants = []
want_windows = "all" in RUN_SET or "windows" in RUN_SET
want_oot = "all" in RUN_SET or "oot" in RUN_SET
for name, cfg in AR.window_variants(BASE):
    if want_windows or name in RUN_SET:
        variants.append((name, cfg))
if want_oot or "oot" in RUN_SET:
    _s, _e = dbutils.widgets.get("OOT_START").strip(), dbutils.widgets.get("OOT_END").strip()
    oot = AR.out_of_time(BASE, _s, _e)
    oot["EXPECTED_ROWS"] = spark.table(oot["SOURCE_TABLE"]).where(oot["SCOPE_FILTER_SQL"]).count()
    print(f"out-of-time {_s}..{_e}: {oot['EXPECTED_ROWS']:,} rows")
    variants.append((f"oot_{_s}_{_e}", oot))
    if not any(n == "base" for n, _ in variants):          # the comparison needs the base run
        variants.insert(0, ("base", copy.deepcopy(BASE)))
if not variants:
    raise ValueError(f"STOP: RUN_SET {RUN_SET} selected no variants")

jobs = []
for name, cfg in variants:
    cfg = copy.deepcopy(cfg)
    cfg.update(OUTPUT_TXT_PATH=os.path.join(OUT_DIR, f"{name}.txt"), RELEASE_CACHE_AT_END=True,
               WRITE_ENABLED=False, SPOTCHECK_PATH=None)
    cfg_path = os.path.join(OUT_DIR, f"{name}.config.json")
    json.dump(cfg, open(cfg_path, "w"), indent=2)
    jobs.append((name, cfg, cfg_path, os.path.join(OUT_DIR, f"{name}.json")))
print("variants:", [j[0] for j in jobs])

# COMMAND ----------

def _done(cfg, res_path):
    """A finished run with the same windows and scope is reused (restart after a failure)."""
    if not os.path.isfile(res_path):
        return False
    r = json.load(open(res_path))
    return r.get("windows") == cfg["WINDOWS"] and r.get("scope") == [cfg["SCOPE_START"], cfg["SCOPE_END"]]

def _run(job):
    name, cfg, cfg_path, res_path = job
    if _done(cfg, res_path):
        return name, "reused"
    try:
        dbutils.notebook.run("./phase2_engine", TIMEOUT_S, {"CONFIG_PATH": cfg_path})
        return name, "ok" if os.path.isfile(res_path) else "no result file"
    except Exception as e:
        return name, f"FAILED: {type(e).__name__}: {str(e)[:300]}"

with ThreadPoolExecutor(max_workers=MAX_PARALLEL) as pool:
    status = dict(pool.map(_run, jobs))
for k, v in status.items():
    print(f"{k:32s} {v}")

# COMMAND ----------

# Collect and compare (deltas in percentage points against the base run)
results = []
for name, cfg, cfg_path, res_path in jobs:
    if os.path.isfile(res_path):
        results.append((name, json.load(open(res_path))["headline"]))
groups = ("ALL", "ALL_EXCL_MIT", "CP", "CNP_ECOM", "CNP_MOTO", "MIT")
table = pd.DataFrame(AR.sensitivity_table(results, groups=groups))
display(table)

with open(os.path.join(OUT_DIR, "sensitivity_summary.txt"), "w") as fh:
    fh.write(f"=== Phase 3 sensitivity | base={os.path.basename(BASE_CONFIG_PATH)} | runs={len(results)} ===\n")
    fh.write("\n### RUN_STATUS\n" + pd.DataFrame(sorted(status.items()), columns=["variant", "status"]).to_csv(index=False))
    fh.write("\n### WINDOWS\n" + pd.DataFrame([{"variant": n, **{f"{ch}_{k}": v for ch, w in c["WINDOWS"].items()
                                                         if not ch.startswith("_") for k, v in w.items()}}
                                                for n, c, _, _ in jobs]).to_csv(index=False))
    fh.write("\n### SENSITIVITY\n" + table.to_csv(index=False))
print("written:", os.path.join(OUT_DIR, "sensitivity_summary.txt"))
