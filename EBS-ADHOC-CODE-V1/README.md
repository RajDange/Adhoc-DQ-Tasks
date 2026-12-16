# EBS Ad Hoc Bulk DQ — Code V1

Applies the business DQ rules to EBS tables in Microsoft Fabric. Rules come from two
lookup tables, nothing is hard-coded:

```
table → mapping (column → rule) → rule lookup (rule → logic) → check all rows → dq_failures + counts
```

## Folder layout

```
EBS-ADHOC-CODE-V1/
├── notebooks/
│   ├── nb_00_config.ipynb        all names and settings
│   ├── nb_01_load_lookups.ipynb  loads the CSV files into config tables (optional)
│   ├── nb_02_dq_engine.ipynb     apply_dq(table_name)
│   └── nb_03_run.ipynb           runs every active table
├── config_files/
│   ├── dq_rule_lookup.csv        48 rules: rule_text, rule_logic, rule_description
│   ├── dq_column_rule_map.csv    mapping format (sample rows; the business sheet replaces it)
│   └── dq_table_config.csv       which tables run (is_active = Y/N)
└── docs/
    └── Bulk_DQ_Design_Decision_Record.md
```

## Lakehouse `LH_EBS_ADHOC`

| Schema | Holds |
|---|---|
| `schema_ebs_tables` | EBS tables to check |
| `schema_ebs_dq_export` | `<table>_dq` output tables |
| `schema_dq_config` | `dq_rule_lookup`, `dq_column_rule_map`, `dq_table_config`, `dq_run_summary` |

## Setup

1. Import the four notebooks into the workspace and attach `LH_EBS_ADHOC` as default lakehouse.
2. Load the three config tables into `schema_dq_config`, either:
   * yourself, with the column names below, or
   * by uploading the CSVs to `Files/dq_config/` and running `nb_01_load_lookups`.
3. Run `nb_03_run`.

| Table | Columns |
|---|---|
| `dq_rule_lookup` | `rule_text`, `rule_logic`, `rule_description` |
| `dq_column_rule_map` | `source`, `table_name`, `column_name`, `dq_rules` |
| `dq_table_config` | `table_name`, `is_active` (Y/N) |

Save CSVs from Excel with "CSV UTF-8": rule texts contain commas and must stay quoted.

## Output

* `schema_ebs_dq_export.<table>_dq`: all original rows plus `dq_failures`, e.g.
  `INVOICE_ID: Should be numeric (NNNNN) | INVOICE_NUM: Should be Text`. Empty = row passed.
  Overwritten on each run.
* `schema_dq_config.dq_run_summary`: one row per table per run — `table_name`, `status`
  (SUCCESS / FAILED), `total_rows`, `failed_rows` (at least one failure), `run_start`, `run_end`,
  `error_message`.

## When a table fails

`nb_03_run` keeps going: the failed table gets a `FAILED` row with the first line of its error,
and the next table runs. After all tables, the notebook raises one error listing the failed
tables, so a pipeline shows the run as failed. A failed table keeps its previous `<table>_dq`
(Delta overwrite is all-or-nothing).

## How a rule works

`rule_logic` is a Spark SQL condition that is **true for a valid value**. `{col}` is replaced
with the column (as text). Example:

| rule_text | rule_logic |
|---|---|
| Should be numeric (NNNNN) | `{col} IS NULL OR {col} = '' OR {col} RLIKE '^-?[0-9]{1,5}\z'` |
| Flag (Y,N) | `{col} IS NULL OR {col} = '' OR {col} IN ('Y','N')` |
| Should be Numeric, not null | `{col} RLIKE '^-?[0-9]+(\.[0-9]+)?\z'` |

* Whether an empty value is allowed is part of each rule's logic (`{col} IS NULL OR {col} = ''`).
* If the logic returns NULL, the value counts as a failure.
* Values are checked as stored; spaces are not trimmed.
* Regexes end with `\z`, not `$` (`$` lets a trailing line break pass).

To add, change or remove a rule, edit `dq_rule_lookup`. No code change is needed.

## Planned for V3

Failure counts per column and rule, and a log of mapping issues (missing columns,
unknown rule texts, duplicates).
