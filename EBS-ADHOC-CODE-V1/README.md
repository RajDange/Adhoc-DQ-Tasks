# EBS Ad Hoc Bulk DQ — Code V1

Metadata-driven data quality checks for EBS tables in Microsoft Fabric: 48 business rule
texts applied to ~9k columns using the business mapping sheet (Source, Table Name,
Column Name, DQ Rules). One generic engine reads the mapping, looks up each rule's logic,
checks every row in one Spark pass, and adds a column listing all failures per row.

Full design, decisions with scored alternatives, risks and open business questions:
[`docs/Bulk_DQ_Design_Decision_Record.md`](docs/Bulk_DQ_Design_Decision_Record.md)

## Status

| Step | Deliverable | Status |
|---|---|---|
| 1 | `dq_rule_lookup` — 48 rule texts → Spark SQL logic, self-tested | **Built**, locally tested; business review pending |
| 2 | Mapping loader → `dq_column_rule_map` + `dq_config_issue_log` | Not started (needs mapping file) |
| 3 | `dq_table_config` + output table definitions | Not started |
| 4 | Engine notebook `apply_dq(table_name)` | Not started |
| 5 | Synthetic-data test of the engine | Not started |
| 6 | Pilot on 1–2 real tables | Not started |
| 7 | Power BI report (optional) | Not started |

## Folder layout

```
EBS-ADHOC-CODE-V1/
├── README.md
├── docs/
│   └── Bulk_DQ_Design_Decision_Record.md   design record (v0.2)
├── notebooks/
│   └── nb01_dq_rule_lookup.py              Fabric notebook: build + self-test + publish rule lookup
├── tests/
│   └── run_lookup_selftest.py              runs nb01's self-test on local Spark 3.5
└── review/
    └── dq_rule_lookup_review.csv           48 rules with plain-English meaning, for business sign-off
```

## Fabric environment

| Item | Value |
|---|---|
| Lakehouse | `LH_EBS_ADHOC` (schemas enabled) |
| Input tables | `schema_ebs_tables` |
| DQ output tables | `schema_ebs_dq_export` |
| DQ metadata tables | `dbo` (parameter `META_SCHEMA` in nb01) |
| Spark | Runtime 1.3 (Spark 3.5) assumed; also verified with ANSI mode on |

## How to run step 1 in Fabric

1. Create a notebook, paste `notebooks/nb01_dq_rule_lookup.py` (cells are marked `# %%`).
2. Attach `LH_EBS_ADHOC` as the default lakehouse.
3. Run all. The notebook validates the definitions, runs the self-test (329 cases across
   43 rule keys) and only then overwrites `dbo.dq_rule_lookup`.
   Set `WRITE_TABLE = False` to validate without writing.

## How to change a rule

Rule logic lives in the notebook, not in the table (decision D11).

1. Edit the rule in `SPECIAL_RULES` (or the numeric pattern helper).
2. Add or adjust its cases in `SELF_TEST_CASES`.
3. Bump `RULE_VERSION`, re-run. If any case fails, nothing is written.

## Run the self-test locally (optional)

```bash
pip install pyspark==3.5.5        # needs Java 11/17
cd EBS-ADHOC-CODE-V1
python3 tests/run_lookup_selftest.py notebooks/nb01_dq_rule_lookup.py review
```

## Rule conventions (summary)

* `check_expression` describes a **valid** value; the engine adds negation and NULL handling.
* `{col}` is replaced with `CAST(\`column\` AS STRING)` using `str.replace`, never `str.format`.
* Regexes end with `\z`, not `$` (`$` lets a trailing line break pass).
* Values are checked as stored: leading/trailing spaces fail. `''` and NULL are empty and
  skipped by format rules, except where `fails_when_empty = true`.
* Date checks test the shape first, then calendar validity with `try_to_timestamp`.
