# Bulk DQ on ~9k Fields — Design Decision Record

| Item | Value |
|---|---|
| Request | Ad hoc: apply the business DQ rules (48 today, can change) to ~9k fields across many tables, driven by the business mapping sheet |
| Platform | Microsoft Fabric (Spark notebooks, Delta, F8 capacity) |
| Version | 0.4 (17 Dec 2026) |
| Status | V1 code built (4 notebooks + rule lookup); verified end to end on a dummy table in local Spark 3.5; not yet run in Fabric |
| Lakehouse | `LH_EBS_ADHOC` — inputs `schema_ebs_tables`, outputs `schema_ebs_dq_export`, all DQ tables `schema_dq_config` |
| Code | GitHub `RajDange/Adhoc-DQ-Tasks`, folder `EBS-ADHOC-CODE-V1` |

## 1. Flow

`table name → mapping (column → rule) → rule lookup (rule → logic) → one Spark pass over all rows → dq_failures column + counts`

## 2. Decisions

| # | Decision | Alternatives (score /100) | Rationale |
|---|---|---|---|
| D1 | Two separate config tables: rule lookup + mapping, joined at run time | Pre-joined single table 60 | Rule logic changes are one-row edits; mapping stays in the business's format. |
| D2 | Code split into **4 simple notebooks**: `nb_00_config`, `nb_01_load_lookups`, `nb_02_dq_engine`, `nb_03_run` (`%run`) | One notebook 70; Environment `.whl` 75; User Data Functions 25 | Each notebook has one job and is easy to explain. |
| D3 | Checks are native Spark expressions built with `F.expr`; one pass per table; no Python UDFs | Python UDF 15 | Catalyst-optimised, runs in the JVM. |
| D4 | **Config table** `dq_table_config (table_name, is_active Y/N)` decides which tables run | List in config notebook 55 | Business can change it without code. |
| D5 | **No rule logic in code.** Every rule's logic, including whether empty is allowed, lives in `dq_rule_lookup.rule_logic`; rows can be added or removed freely | Rules in Python (v0.2) 50 | Code stays generic; one place to change a rule. |
| D6 | `rule_logic` = **Spark SQL** condition true for a valid value, `{col}` placeholder | PySpark text + `eval()` 70 | Same runtime performance (both build the same Spark expression); SQL is readable by non-Python users and needs no `eval`. |
| D7 | Engine wraps each rule as `coalesce(logic, false)`: a NULL result = failure | No wrapper 40 | Prevents silent passes (e.g. `NULL RLIKE ...` is NULL). |
| D8 | **Strict whitespace**: values checked as stored; spaces are not trimmed | Trim before check 70 | Business decision (17 Dec 2026). |
| D9 | Session settings in `nb_00_config`: `spark.sql.parser.escapedStringLiterals=true`, `spark.sql.legacy.timeParserPolicy=CORRECTED` | Doubled backslashes in every regex; CASE guards in date rules | Lookup regexes read as written (`\z`, `\p{L}`); invalid dates like `2024-1-5` return NULL instead of an exception (verified). |
| D10 | V1 outputs: `<table>_dq` (original rows + `dq_failures`, overwrite) and `dq_run_summary` (append) | — | Minimal scope agreed. |
| D11 | Mapped column missing from the table → **skip and print** | Stop the run 50 | Business decision. |
| D12 | Rule text join on `lower(trim())`; duplicate mapping rows removed with `DISTINCT`; failures ordered by column, rule | Exact match 70 | Tolerates case/edge-space differences. |
| D13 | All DQ tables (lookup, mapping, config, summary, later logs) in **`schema_dq_config`** | `dbo` 70 | Keeps DQ tables apart from EBS tables and exports. |
| D14 | Config tables loaded from CSV via `nb_01_load_lookups` (manual load also possible) | Manual table load 70; reading `.xlsx` directly 88 (not adopted yet) | Business decision: always load through the notebook. |
| D15 | **Continue on error, fail at the end**: each table runs in `try/except`; a failure writes a `FAILED` summary row with the error and the loop continues; the notebook raises once at the end if any table failed | Stop at first error 40; swallow errors silently 30 | One bad table never blocks the rest, and a pipeline still sees the failure. |

## 3. Tables

| Table | Schema | Columns |
|---|---|---|
| `dq_rule_lookup` | `schema_dq_config` | rule_text, rule_logic, rule_description |
| `dq_column_rule_map` | `schema_dq_config` | source, table_name, column_name, dq_rules |
| `dq_table_config` | `schema_dq_config` | table_name, is_active (Y/N) |
| `dq_run_summary` | `schema_dq_config` | table_name, status (SUCCESS/FAILED), total_rows, failed_rows, run_start, run_end, error_message |
| `<table>_dq` | `schema_ebs_dq_export` | original columns + dq_failures |

**Planned V3:** `dq_rule_result` (failures per table × column × rule per run) and `dq_config_issue_log` (missing columns, unknown rule texts, duplicate or conflicting mappings, with severity).

## 4. Rule lookup (placeholder logic until business confirms)

Full list: `config_files/dq_rule_lookup.csv` (48 rows with plain-English `rule_description`).

| Rule text | Placeholder meaning |
|---|---|
| Should be Text | No leading/trailing spaces; empty allowed — **business to define** what Text excludes |
| Should be numeric | Any number, minus and decimals allowed |
| Should be numeric (NNNNN) etc. (32 patterns) | **Up to** N digits / decimals, minus allowed |
| Should be numeric (NNNNNNNNN) must be 9 digits | Exactly 9 digits |
| Should be Date (yyyy-MM-dd[ HH:mm:ss]) | Shape regex + real calendar date (`try_to_timestamp`) |
| YYYY-MM | `yyyy-MM`, month 01–12 |
| Flag (Y,N) / Should be Flag (Y/N) | Y or N, upper case |
| Flag (0,1) / Flag(0,1) / Should be Flag(0,1) / Flag (1,0) / Should be Numeric(0,1) | 0 or 1 |
| should be flag(yes/no) | Yes/No, any case |
| Should be Text (AAA) / Text(A) | 1–3 letters / exactly 1 letter |
| Should be integer (should not have 0 as prefix) | Whole number, no leading zeros |
| Should be string (NNN) keep 0 as prefix | Exactly 3 digits (`007`) |
| Should be Text, Special Characters excluded | Letters (incl. accented), digits, inner spaces |
| Should be Alphanumeric | Letters A–Z and digits |
| Should be Numeric, not null | Number and must be filled (only rule where empty fails) |

All other rules allow empty values (`{col} IS NULL OR {col} = '' OR ...`).

## 5. Risks (advance warnings)

| # | Risk | Severity | Control |
|---|---|---|---|
| R1 | Rules look profiling-derived (e.g. VENDOR_ID NNN, 16-decimal patterns) → valid data flagged | High | Business confirmation; review high-failure columns first |
| R2 | Oracle `CHAR(n)` columns are blank-padded → ~100% failure under strict whitespace | High | Check near-100% failure columns before reporting |
| R3 | Typed DOUBLE columns cast to text as `1.2345678E7` (verified) → fail numeric rules | High | Confirm whether input tables are text or typed |
| R4 | Mapping CSV saved without quotes splits rule texts containing commas (e.g. `Flag (Y,N)`) → rule not found, silently skipped | High | Save as "CSV UTF-8" from Excel (or read `.xlsx` directly); V3 issue log will report unknown rule texts |
| R5 | Mapped column missing from table is only printed in V1 | Medium | Read the run output; V3 issue log |
| R7 | `escapedStringLiterals=true` applies to all SQL in the same session | Low | Use DQ notebooks for DQ only |
| R8 | Wide tables (hundreds of mapped columns) | Low | Single pass; monitor run time in `dq_run_summary` |

## 6. Open questions for business

1. `NNNNN`: exactly N digits or up to N? `NN.NN`: exact or up to 2 decimals? Negative values allowed?
2. What should "Should be Text" catch?
3. Which columns are mandatory (must be filled)?
4. Are input tables all-text extracts or typed?
5. Flags: case-sensitive?
6. `Should be Numeric(0,1)`: a 0/1 flag, or numeric precision?
