"""Runs nb01_dq_rule_lookup's definitions + self-test on local Spark 3.5 and
exports the business review sheet. Usage (from EBS-ADHOC-CODE-V1): python3 tests/run_lookup_selftest.py notebooks/nb01_dq_rule_lookup.py review"""
import csv
import os
import sys

from pyspark.sql import SparkSession

nb_path, out_dir = sys.argv[1], sys.argv[2]
source = open(nb_path, encoding="utf-8").read().split("# ==== RUN ====")[0]

spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
         .config("spark.sql.legacy.timeParserPolicy", "CORRECTED").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
ns = {"spark": spark}
exec(compile(source, nb_path, "exec"), ns)

rows = ns["build_rule_rows"]()
ns["validate_rule_rows"](rows)
result, missing = ns["self_test"](spark, rows)
print(f"rules={len(rows)} distinct_keys={len({r['rule_key'] for r in rows})} "
      f"distinct_norm={len({r['rule_text_norm'] for r in rows})}")
print(f"self-test cases passed: {result.count()}  keys parse/run-only: {missing}")

# Also prove every expression runs with ANSI mode on (Spark 4 / future runtime default).
spark.conf.set("spark.sql.ansi.enabled", "true")
r2, _ = ns["self_test"](spark, rows)
print(f"ANSI mode on: {r2.count()} cases passed")

# Business review sheet
os.makedirs(out_dir, exist_ok=True)
path = os.path.join(out_dir, "dq_rule_lookup_review.csv")
cols = ["rule_id", "rule_text", "rule_key", "business_meaning", "assumption_note",
        "fails_when_empty", "dimension", "check_expression"]
with open(path, "w", newline="", encoding="utf-8-sig") as fh:
    w = csv.writer(fh)
    w.writerow(cols + ["business_confirmed (Y/N)", "business_comment"])
    for r in rows:
        w.writerow([r[c] for c in cols] + ["", ""])
print("wrote", path)
