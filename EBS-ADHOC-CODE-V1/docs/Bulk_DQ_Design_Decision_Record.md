# Bulk DQ on ~9k Fields — Design Decision Record

| Item | Value |
|---|---|
| Request | Ad hoc: apply 48 distinct DQ rules to ~9k fields across many tables, driven by the business mapping sheet |
| Platform | Microsoft Fabric (Spark notebooks, Delta, F8 capacity) |
| Version | 0.2 (17 Dec 2026) |
| Status | Design agreed; step 1 (rule lookup) built and self-tested; pending business review |
| Lakehouse | `LH_EBS_ADHOC` — inputs `schema_ebs_tables`, outputs `schema_ebs_dq_export`, metadata `dbo` |
| Code | GitHub `RajDange/Adhoc-DQ-Tasks`, folder `EBS-ADHOC-CODE-V1` |

## 1. Flow

`table name → mapping (column → rule) → 48-rule lookup → one Spark pass over all rows → dq_failures column + counts`

## 2. Decisions

| # | Decision | Alternatives (score /100) | Rationale |
|---|---|---|---|
| D1 | Keep **two separate metadata tables**: 48-row rule lookup + 9k-row mapping, joined at run time | Pre-joined single table 60 | Rule logic changes are one-row edits; mapping stays in the business's own format (normalised metadata). |
| D2 | Engine = **one parameterised notebook** with `apply_dq(table_name)`; move to an Environment library only if it becomes a shared service | Environment `.whl` 80; `%run` function notebook 75; User Data Functions 25; row-by-row Python UDF 15 | Fastest to build/change for an ad hoc task; no environment publish; no slower session start on F8. |
| D3 | Checks are **native Spark expressions**, never Python UDFs; one `select` per table, no per-column `withColumn` loop | — | Catalyst-optimised single pass; avoids plan explosion on wide tables. |
| D4 | **Config table** controls which tables run: `table_name, source_name, target_schema, is_active, run_group` | Config notebook 55; environment variables 30 | Business can toggle without code; auditable. |
| D5 | **Source resolved from config table**, fallback from mapping; `AMBIGUOUS_SOURCE` logged if not unique. Source and table stored as separate columns | Composite `source.table` name 65 | Avoids applying two sources' rules to one physical table; clean Power BI filtering. |
| D6 | Lookup stores the **positive (valid) condition**; engine adds negation, `coalesce(check, false)` and empty handling | Lookup stores failure expression (`~...`) 65 | One consistent wrapper for all rules; a NULL check result (e.g. failed cast) counts as a failure, never a silent pass. |
| D7 | **No `null_policy` column.** Format rules (dimension `CONFORMITY`) skip empty values; "must be filled" is a separate `COMPLETENESS` rule mapped per column. Lookup gets a `dimension` column. **Amended v0.2:** lookup has a `fails_when_empty` flag, true only where the business rule text itself demands completeness (`Should be Numeric, not null`) | null_policy in lookup 65; in mapping 75; default + override 78 | Mandatory-ness belongs to the column, not the format rule; industry pattern (GE `not_null`, Soda `missing_count`, Deequ `isComplete`). |
| D8 | **Strict whitespace**: values checked as stored; leading/trailing spaces = failure. `''` = empty (skipped by format rules); spaces-only = not empty (checked). Engine parameter `trim_before_check = False` | Trim + separate whitespace rule 90; trim without rule 65 | Business decision (17 Dec 2026): stick to the main data. Reversible by parameter. |
| D9 | Output `<target_schema>.<table>_dq` = original rows + `dq_failures` (string, `concat_ws`) + `dq_failure_list` (array) + `run_id`; **overwrite** each run | Append per run | Latest result only; history kept in summary tables; avoids storage growth on F8. |
| D10 | Separate result tables; summary kept clean | Single summary with all detail | See section 3. |
| D11 | Rule logic source of truth = **notebook `nb01_dq_rule_lookup`** (versioned); table is overwritten only after a built-in self-test passes | Hand-editing the Delta table 60 | Every logic change is reviewed and tested before it can affect results. |
| D12 | Mapping joins to lookup on **normalised rule text** (lower case, all whitespace removed); 48 texts → 47 normalised → **43 logic keys** (aliases share a `rule_key`) | Exact text match 70; separate alias table 85 | Absorbs spacing/case typos (`Flag(0,1)` = `Flag (0,1)`); build fails if one normalised text maps to two logics. |

## 3. Tables

| Table | Grain | Purpose |
|---|---|---|
| `dq_rule_lookup` | 1 row per rule (48+) | rule_text, rule_key, check_expression (`{col}` placeholder), dimension, fails_when_empty, message, assumption_note |
| `dq_column_rule_map` | 1 row per source × table × column × rule (~9k) | Business mapping, normalised |
| `dq_table_config` | 1 row per table | table_name, source_name, target_schema, is_active, run_group |
| `<schema>.<table>_dq` | 1 row per source row | Row-level result |
| `dq_run_summary` | 1 row per table per run | source, table, status, total_rows, failed_rows (≥1 failure), pass_pct, duration |
| `dq_rule_result` | 1 row per table × column × rule per run | rows_checked, rows_failed, fail_pct |
| `dq_config_issue_log` | 1 row per configuration problem | issue_type + severity |

### Config issue types

| issue_type | Severity | Meaning / handling |
|---|---|---|
| DUPLICATE_MAPPING | INFO | Same source+table+column+rule more than once (after normalising case/spaces); de-duplicated, run once |
| CONFLICTING_RULES | WARN | Rules on one column that cannot all pass (e.g. NNN and NNNNN); all still run |
| COLUMN_NOT_IN_TABLE | ERROR | Mapped column missing from the table; that mapping row skipped |
| RULE_NOT_IN_LOOKUP | ERROR | Rule text not in lookup; skipped |
| AMBIGUOUS_SOURCE | ERROR | Table maps to more than one source and config does not resolve it |
| TABLE_NOT_IN_MAPPING | ERROR | Table run but has no mapping rows |

ERROR = that mapping row could not be checked; the rest of the table still runs.

## 4. Placeholder rule logic (to be replaced when business confirms)

Full list with business meaning and assumption per rule: `review/dq_rule_lookup_review.csv` (48 rows).

| Rule text | Placeholder meaning |
|---|---|
| Should be Text | Non-empty, no leading/trailing spaces (spaces-only fails); no content restriction — **business to define** |
| Should be numeric | Optional minus, digits, optional decimals; no `+`, commas or exponent |
| Should be numeric (NNNNN) etc. (32 patterns) | **Up to** N digits / decimals; optional minus. Supported by `... must be 9 digits` being written explicitly |
| Should be numeric (NNNNNNNNN) must be 9 digits | Exactly 9 digits |
| Should be Date (yyyy-MM-dd[ HH:mm:ss]) | Regex shape check **then** `try_to_timestamp` calendar check (CASE-guarded); fractional seconds fail |
| YYYY-MM | Treated as `yyyy-MM`, month 01–12 |
| Flag (Y,N) / Should be Flag (Y/N) | `IN ('Y','N')`, case-sensitive |
| Flag (0,1) / Flag(0,1) / Should be Flag(0,1) / Flag (1,0) / Should be Numeric(0,1) | `IN ('0','1')` |
| should be flag(yes/no) | Yes/No, any case |
| Should be Text (AAA) / Text(A) | 1–3 letters / exactly 1 letter, A–Z |
| Should be integer (should not have 0 as prefix) | Whole number, no leading zeros (`0` allowed) |
| Should be string (NNN) keep 0 as prefix | Exactly 3 digits (`007`) |
| Should be Text, Special Characters excluded | Unicode letters, digits, inner spaces |
| Should be Alphanumeric | ASCII letters and digits only |
| Should be Numeric, not null | Numeric **and** must be filled (`fails_when_empty`) |

## 5. Risks (advance warnings)

| # | Risk | Severity | Control |
|---|---|---|---|
| R1 | Rules look profiling-derived (e.g. VENDOR_ID NNN, 16-decimal patterns) → valid data flagged | High | Business confirmation; review high-failure rules before reporting |
| R2 | Oracle `CHAR(n)` columns are blank-padded → ~100% failure under strict whitespace | High | Review near-100% fail columns in `dq_rule_result` first |
| R3 | Non-breaking spaces (` `) are invisible but fail | Medium | Failure message includes value length |
| R4 | No completeness rules in the 48 → NULL keys (INVOICE_ID, VENDOR_ID) pass | Medium | Ask business which columns are mandatory |
| R5 | Mapping column names drift from real schemas | Medium | Normalised matching + `dq_config_issue_log` |
| R6 | Wide tables (hundreds of mapped columns) | Low | Single projection; chunk if plan size becomes an issue |
| R7 | Date/numeric format checks are meaningless on already-typed columns; **typed DOUBLE casts to scientific notation (`1.2345678E7`, verified) and fails numeric rules** | High | Confirm input types; engine to cast DOUBLE/FLOAT via DECIMAL before checking |
| R8 | Regex `$` lets a trailing line break pass (`'123\n'` matched `^[0-9]{1,5}$`, verified) | High | All patterns end with `\z` — fixed in lookup |
| R9 | `try_to_timestamp` throws `SparkUpgradeException` (not NULL) on e.g. `2024-1-5` under the default parser policy (verified, Spark 3.5) | High | CASE guard (shape first) + `spark.sql.legacy.timeParserPolicy=CORRECTED` — fixed |
| R10 | Alias rules (5 texts → FLAG_01) diverge if someone edits one | Low | Build fails if one `rule_key` has different logic |

## 6. Open questions for business

1. `NNNNN`: exactly N digits or up to N? `NN.NN`: exact or up to 2 decimals?
2. What should "Should be Text" catch?
3. Which columns are mandatory (completeness rule)?
4. Are input tables all-string extracts or typed?
5. Flags: case-sensitive? Null allowed?
6. Every row of `review/dq_rule_lookup_review.csv` marked "to confirm" (negatives allowed, `Should be Numeric(0,1)` = 0/1 flag, which characters are "special", accented letters).
