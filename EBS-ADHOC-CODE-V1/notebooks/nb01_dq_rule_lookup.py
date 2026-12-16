# ============================================================================
# Notebook : nb01_dq_rule_lookup
# Purpose  : Build, self-test and publish the DQ rule lookup (48 business rule
#            texts -> Spark SQL check logic) for the bulk DQ engine.
# Lakehouse: LH_EBS_ADHOC  (attach as default lakehouse)
# Design   : claude/Bulk_DQ_Design_Decision_Record.md (D1, D6, D7, D8)
#
# Conventions
#   * check_expression is the POSITIVE condition (what a VALID value looks like).
#     The engine adds negation, NULL-safety and empty-value handling (D6).
#   * {col} is replaced by the engine with CAST(`<column>` AS STRING).
#     Use str.replace("{col}", ...) - never str.format() (regex braces).
#   * All regexes end with \z, not $ ($ lets a trailing line break pass).
#   * Values are checked as stored: leading/trailing spaces fail (D8).
#   * This notebook is the source of truth for rule logic. Change a rule here,
#     re-run, and the self-test must pass before the table is overwritten.
# ============================================================================

# %% [parameters]
META_SCHEMA = "dbo"                  # schema for DQ metadata tables
LOOKUP_TABLE = "dq_rule_lookup"
RULE_VERSION = 1                     # bump when any rule logic changes
WRITE_TABLE = True                   # False = validate and self-test only

# %% Imports
import re
from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql import types as T

# %% Reusable SQL fragments (Spark SQL literals: \\ -> \ in the regex)
WS = r"\\s\\u00A0"                                  # whitespace incl. non-breaking space
NO_EDGE_SPACE = rf"[^{WS}](.*[^{WS}])?"              # non-empty, no leading/trailing space
NUM_ANY = r"-?[0-9]+(\\.[0-9]+)?"                    # optional minus, digits, optional decimals


def rx(col_token, body):
    """Anchored regex check. (?s) lets . match line breaks inside text."""
    return f"{col_token} RLIKE '(?s)^{body}\\\\z'"


def numeric_pattern(int_digits, scale):
    """Up to int_digits before the point, up to scale after it (placeholder: 'up to')."""
    body = f"-?[0-9]{{1,{int_digits}}}"
    if scale:
        body += f"(\\\\.[0-9]{{1,{scale}}})?"
    return rx("{col}", body)


def calendar_check(shape_body, fmt, suffix=""):
    """Shape first, then calendar validity. CASE guarantees try_to_timestamp only
    sees values of the right shape (avoids SparkUpgradeException on e.g. 2024-1-5)."""
    value = "{col}" if not suffix else f"concat({{col}}, '{suffix}')"
    return (f"CASE WHEN {rx('{col}', shape_body)} "
            f"THEN try_to_timestamp({value}, '{fmt}') IS NOT NULL ELSE false END")


# %% Rule definitions -------------------------------------------------------
# Each entry: rule_text (exact sheet text), rule_key, check_expression,
#             dimension, fails_when_empty, business_meaning, assumption_note
NUM_RE = re.compile(r"^Should be numeric \((N+)(?:\.(N+))?\)$")


def _num_rule(text):
    m = NUM_RE.match(text)
    p, s = len(m.group(1)), len(m.group(2) or "")
    key = f"NUM_P{p}_S{s}"
    meaning = (f"Number with up to {p} digit(s) before the decimal point"
               + (f" and up to {s} after it" if s else ", no decimals")
               + "; optional leading minus")
    return dict(rule_text=text, rule_key=key, check_expression=numeric_pattern(p, s),
                dimension="CONFORMITY", fails_when_empty=False, business_meaning=meaning,
                assumption_note="Read as 'up to' (not exactly) and negative allowed - to confirm")


def _rule(text, key, expr, meaning, note, dimension="CONFORMITY", fails_when_empty=False):
    return dict(rule_text=text, rule_key=key, check_expression=expr, dimension=dimension,
                fails_when_empty=fails_when_empty, business_meaning=meaning,
                assumption_note=note)


FLAG_01 = ("{col} IN ('0','1')", "Value is 0 or 1")
FLAG_YN = ("{col} IN ('Y','N')", "Value is Y or N (upper case)")

RULE_TEXTS_IN_SHEET_ORDER = [
    "Should be numeric (NNNNN)", "Should be numeric (NN)", "Should be Text",
    "Should be numeric", "Should be numeric (NNNNNN)", "Should be numeric (NNNN)",
    "Flag (Y,N)", "Should be Date (yyyy-MM-dd)", "Should be numeric (NN.NN)",
    "Should be numeric (N)", "Should be numeric (NN.NNN)",
    "Should be Date (yyyy-MM-dd HH:mm:ss, 24-hour)", "Should be numeric (NNNNNNNNN)",
    "Should be numeric (NNN)", "Should be numeric (NNNNN.NN)", "Should be numeric (NNNN.NN)",
    "Should be numeric (NNNNNNN)", "Should be numeric (N.NNNNN)", "Should be numeric (NNNNNNNN)",
    "YYYY-MM", "Should be numeric (NNN.NN)", "Should be numeric (N.NN)",
    "Should be numeric (N.NNNNNNNNNNNNNNNN)", "Should be numeric (NNNNNNNNNN)",
    "Should be numeric (NN.NNNNNNNNNNNNNNN)", "Should be numeric (N.N)",
    "Should be numeric (NNNNN.NNN)", "Should be numeric (NN.N)", "Should be numeric (NNNNNNNNNNN)",
    "Should be numeric (N.NNNNNNNN)", "Should be numeric (NNN.N)", "Should be numeric (NNN.NNNNN)",
    "Should be numeric (NN.NNNNN)", "Flag (0,1)", "Should be Text (AAA)",
    "Should be numeric (NNNNNNNNN) must be 9 digits",
    "Should be integer (should not have 0 as prefix)",
    "Should be string (NNN) keep 0 as prefix", "Should be Text, Special Characters excluded",
    "Flag(0,1)", "Should be Text(A)", "Should be Flag (Y/N)", "Should be Alphanumeric",
    "Should be Flag(0,1)", "Flag (1,0)", "Should be Numeric, not null",
    "should be flag(yes/no)", "Should be Numeric(0,1)",
]

SPECIAL_RULES = {
    "Should be Text": _rule(
        "Should be Text", "TEXT_ANY", rx("{col}", NO_EDGE_SPACE),
        "Any text, but no leading/trailing spaces (spaces-only fails)",
        "Rule text gives no content restriction - business to define what Text excludes"),
    "Should be numeric": _rule(
        "Should be numeric", "NUM_ANY", rx("{col}", NUM_ANY),
        "Any number: optional minus, digits, optional decimals; no +, commas or exponent",
        "Leading zeros allowed; scientific notation (1E5) fails - to confirm"),
    "Flag (Y,N)": _rule("Flag (Y,N)", "FLAG_YN", *FLAG_YN,
                        "Case-sensitive (y/n fail) - to confirm"),
    "Should be Flag (Y/N)": _rule("Should be Flag (Y/N)", "FLAG_YN", *FLAG_YN,
                                  "Same logic as Flag (Y,N)"),
    "should be flag(yes/no)": _rule(
        "should be flag(yes/no)", "FLAG_YESNO", "lower({col}) IN ('yes','no')",
        "Value is Yes or No (any case)",
        "Case-insensitive because the rule text is lower case; Y/N not accepted - to confirm"),
    "Flag (0,1)": _rule("Flag (0,1)", "FLAG_01", *FLAG_01,
                        "Boolean-typed columns cast to 'true'/'false' and fail - to confirm"),
    "Flag(0,1)": _rule("Flag(0,1)", "FLAG_01", *FLAG_01, "Same logic as Flag (0,1)"),
    "Should be Flag(0,1)": _rule("Should be Flag(0,1)", "FLAG_01", *FLAG_01,
                                 "Same logic as Flag (0,1)"),
    "Flag (1,0)": _rule("Flag (1,0)", "FLAG_01", *FLAG_01, "Same logic as Flag (0,1)"),
    "Should be Numeric(0,1)": _rule(
        "Should be Numeric(0,1)", "FLAG_01", *FLAG_01,
        "Read as a 0/1 flag, not as numeric precision 0 scale 1 - to confirm"),
    "Should be Date (yyyy-MM-dd)": _rule(
        "Should be Date (yyyy-MM-dd)", "DATE_YMD",
        calendar_check("[0-9]{4}-[0-9]{2}-[0-9]{2}", "yyyy-MM-dd"),
        "Date as yyyy-MM-dd and a real calendar date (2024-02-30 fails)",
        "Typed DATE columns pass (cast gives yyyy-MM-dd)"),
    "Should be Date (yyyy-MM-dd HH:mm:ss, 24-hour)": _rule(
        "Should be Date (yyyy-MM-dd HH:mm:ss, 24-hour)", "TS_YMD_HMS",
        calendar_check("[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}",
                       "yyyy-MM-dd HH:mm:ss"),
        "Timestamp as yyyy-MM-dd HH:mm:ss, 24-hour, real date and time",
        "Fractional seconds (.123) fail; typed TIMESTAMP with non-zero millis fails - to confirm"),
    "YYYY-MM": _rule(
        "YYYY-MM", "PERIOD_YM",
        calendar_check("[0-9]{4}-[0-9]{2}", "yyyy-MM-dd", suffix="-01"),
        "Year-month as yyyy-MM, month 01-12",
        "Rule text uses YYYY (week-based year in Spark); implemented as calendar yyyy"),
    "Should be Text (AAA)": _rule(
        "Should be Text (AAA)", "ALPHA_MAX3", rx("{col}", "[A-Za-z]{1,3}"),
        "1 to 3 letters A-Z (no digits, spaces or accents)",
        "Read as 'up to 3' like the N patterns; exactly 3? - to confirm"),
    "Should be Text(A)": _rule(
        "Should be Text(A)", "ALPHA_1", rx("{col}", "[A-Za-z]"),
        "Exactly 1 letter A-Z", "Upper and lower case both accepted - to confirm"),
    "Should be numeric (NNNNNNNNN) must be 9 digits": _rule(
        "Should be numeric (NNNNNNNNN) must be 9 digits", "DIGITS_EXACT9",
        rx("{col}", "[0-9]{9}"), "Exactly 9 digits, no sign or decimals",
        "Explicit 'must be' - supports reading other N patterns as 'up to'"),
    "Should be integer (should not have 0 as prefix)": _rule(
        "Should be integer (should not have 0 as prefix)", "INT_NO_LEAD_ZERO",
        rx("{col}", "(0|-?[1-9][0-9]*)"),
        "Whole number without leading zeros (0 itself allowed); optional minus",
        "Negative allowed - to confirm"),
    "Should be string (NNN) keep 0 as prefix": _rule(
        "Should be string (NNN) keep 0 as prefix", "DIGITS_EXACT3",
        rx("{col}", "[0-9]{3}"), "Exactly 3 digits, leading zeros kept (e.g. 007)",
        "Read as fixed width 3 because zero-padding implies a fixed length"),
    "Should be Text, Special Characters excluded": _rule(
        "Should be Text, Special Characters excluded", "TEXT_NO_SPECIAL",
        rx("{col}", "[\\\\p{L}\\\\p{N}]([\\\\p{L}\\\\p{N} ]*[\\\\p{L}\\\\p{N}])?"),
        "Letters (incl. accented, e.g. Muller with umlaut), digits and inner spaces only",
        "Accented letters allowed for European names; - . & ' / count as special - to confirm"),
    "Should be Alphanumeric": _rule(
        "Should be Alphanumeric", "ALNUM", rx("{col}", "[A-Za-z0-9]+"),
        "Letters A-Z and digits only; no spaces or accents",
        "ASCII only (codes); letters-only or digits-only values pass - to confirm"),
    "Should be Numeric, not null": _rule(
        "Should be Numeric, not null", "NUM_ANY_NOT_NULL", rx("{col}", NUM_ANY),
        "Any number, and the value must be filled", "Empty value fails (completeness built in)",
        dimension="CONFORMITY+COMPLETENESS", fails_when_empty=True),
}


def build_rule_rows():
    rows = []
    for i, text in enumerate(RULE_TEXTS_IN_SHEET_ORDER, start=1):
        r = SPECIAL_RULES.get(text) or _num_rule(text)
        r = dict(r, rule_id=i, rule_text_norm=normalise_rule_text(text),
                 failure_message=text, is_confirmed=False, rule_version=RULE_VERSION)
        rows.append(r)
    return rows


def normalise_rule_text(text):
    """Join key for the mapping sheet: lower case, all whitespace removed.
    'Flag (0,1)' and 'flag(0,1) ' match; differences in wording do not."""
    return re.sub(r"\s+", "", str(text)).lower()


# %% Engine wrapper (D6/D7/D8) - the engine notebook uses the same function --
def failure_column(check_expression, fails_when_empty, column_name, message):
    """Returns a Column: NULL when valid, `message` when the value fails.
    * Empty = NULL or '' (spaces-only is NOT empty under D8 strict whitespace).
    * A NULL check result (e.g. failed cast) counts as a failure, never a pass."""
    col_sql = f"CAST(`{column_name.replace('`', '``')}` AS STRING)"
    check = F.expr(check_expression.replace("{col}", col_sql))
    value = F.expr(col_sql)
    is_empty = value.isNull() | (value == F.lit(""))
    return (F.when(is_empty, F.lit(message) if fails_when_empty else F.lit(None))
             .when(F.coalesce(check, F.lit(False)), F.lit(None))
             .otherwise(F.lit(message)))


# %% Self-test cases: rule_key -> (values that must PASS, values that must FAIL)
#    None and '' test empty handling. Add a case whenever a rule changes.
NBSP = " "
SELF_TEST_CASES = {
    "NUM_P5_S0": (["12345", "1", "-42", "007", None, ""],
                  ["123456", "12.5", " 123", "123 ", "1E5", "+5", "12A", "123\n", "   "]),
    "NUM_P2_S2": (["12.34", "1.5", "99", "-0.01"], ["123.4", "1.234", "1.", ".5", "1,5"]),
    "NUM_P1_S16": (["0.1234567890123456", "5"], ["0.12345678901234567", "10.1"]),
    "NUM_ANY": (["0", "-1.25", "000123", "12345678901234567890"],
                ["1E5", "1.2345678E7", "1,000", "abc", "1.", f"12{NBSP}"]),
    "TEXT_ANY": (["ABC", "a b", "Line1\nLine2", "x"], [" abc", "abc ", "   ", f"abc{NBSP}"]),
    "FLAG_YN": (["Y", "N"], ["y", "Yes", "YN", " Y"]),
    "FLAG_YESNO": (["Yes", "no", "YES"], ["Y", "N", "yess"]),
    "FLAG_01": (["0", "1"], ["2", "01", "true", " 1"]),
    "DATE_YMD": (["2024-02-29", "1999-12-31"],
                 ["2023-02-29", "2024-02-30", "2024-1-5", "2024/01/05", "2024-01-05 00:00:00",
                  "05-01-2024"]),
    "TS_YMD_HMS": (["2024-12-31 23:59:59", "2024-01-01 00:00:00"],
                   ["2024-12-31 24:00:00", "2024-12-31 11:59:59 PM", "2024-12-31",
                    "2024-12-31 23:59:59.123", "2024-12-31T23:59:59"]),
    "PERIOD_YM": (["2024-01", "2024-12"], ["2024-13", "2024-1", "202401", "2024-01-01"]),
    "ALPHA_MAX3": (["ABC", "a", "Ab"], ["ABCD", "A1", "A B", "Ä"]),
    "ALPHA_1": (["A", "z"], ["AB", "1", " "]),
    "DIGITS_EXACT9": (["123456789", "000000001"], ["12345678", "1234567890", "-12345678"]),
    "INT_NO_LEAD_ZERO": (["0", "10", "-25"], ["007", "00", "1.0", "-0"]),
    "DIGITS_EXACT3": (["007", "123"], ["7", "1234", "12A"]),
    "TEXT_NO_SPECIAL": (["Muller GmbH", "Müller 2", "ABC123"],
                        ["A-B", "O'Neil", "A&B", "A.B", " AB", "AB  "]),
    "ALNUM": (["ABC123", "abc", "123"], ["AB C", "AB-1", "ÄB"]),
    "NUM_ANY_NOT_NULL": (["1", "-2.5"], [None, "", "x", "   "]),
}


def numeric_boundary_cases(rule_key):
    """Auto cases for NUM_P{p}_S{s}: exact limits pass, one digit over fails."""
    p, s = map(int, re.match(r"NUM_P(\d+)_S(\d+)$", rule_key).groups())
    good = ["9" * p, "-" + "9" * p, "1"] + (["9" * p + "." + "9" * s, "1." + "1"] if s else [])
    bad = ["9" * (p + 1), " " + "9" * p]
    bad += ["1." + "1" * (s + 1)] if s else ["1.5"]
    return good, bad


def all_test_cases(rows):
    cases = dict(SELF_TEST_CASES)
    for key in {r["rule_key"] for r in rows if r["rule_key"].startswith("NUM_P")}:
        g, b = numeric_boundary_cases(key)
        hand_g, hand_b = cases.get(key, ([], []))
        cases[key] = (hand_g + g, hand_b + b)
    return cases


def validate_rule_rows(rows):
    """Structural checks: fail loudly before anything is written."""
    errors = []
    texts = [r["rule_text"] for r in rows]
    if len(rows) != 48:
        errors.append(f"Expected 48 rules, found {len(rows)}")
    if len(set(texts)) != len(texts):
        errors.append("Duplicate rule_text in definitions")
    by_norm, by_key = {}, {}
    for r in rows:
        by_norm.setdefault(r["rule_text_norm"], set()).add(r["rule_key"])
        by_key.setdefault(r["rule_key"], set()).add(
            (r["check_expression"], r["fails_when_empty"], r["dimension"]))
    errors += [f"Normalised text '{n}' maps to several keys {k}" for n, k in by_norm.items() if len(k) > 1]
    errors += [f"rule_key {k} has different logic across its texts" for k, v in by_key.items() if len(v) > 1]
    if errors:
        raise ValueError("Rule definition errors:\n  " + "\n  ".join(errors))


def self_test(spark, rows):
    """Runs every rule's expression in Spark: each must parse, and each test value
    must PASS or FAIL as expected. Returns a DataFrame of results; raises on mismatch."""
    logic = {r["rule_key"]: r for r in rows}
    test_cases = all_test_cases(rows)
    missing = sorted(set(logic) - set(test_cases))
    cases = []
    for key, (good, bad) in test_cases.items():
        if key not in logic:
            raise ValueError(f"Self-test case for unknown rule_key {key}")
        cases += [(key, v, True) for v in good] + [(key, v, False) for v in bad]
    schema = T.StructType([T.StructField("rule_key", T.StringType()),
                           T.StructField("value", T.StringType()),
                           T.StructField("expect_valid", T.BooleanType())])
    df = spark.createDataFrame(cases, schema)
    # Every rule (incl. those without cases) must at least parse and run.
    for key, r in logic.items():
        df = df.withColumn(f"f_{key}", failure_column(r["check_expression"], r["fails_when_empty"],
                                                      "value", key))
    result = df.withColumn(
        "actual_valid",
        F.expr("CASE " + " ".join(f"WHEN rule_key = '{k}' THEN f_{k} IS NULL" for k in test_cases)
               + " END")
    ).select("rule_key", "value", "expect_valid", "actual_valid")
    wrong = result.filter(F.col("expect_valid") != F.col("actual_valid")).collect()
    if wrong:
        raise AssertionError("Self-test failed:\n  " + "\n  ".join(
            f"{w.rule_key}: {w.value!r} expected {'PASS' if w.expect_valid else 'FAIL'}" for w in wrong))
    return result, missing


LOOKUP_SCHEMA = T.StructType([
    T.StructField("rule_id", T.IntegerType(), False),
    T.StructField("rule_text", T.StringType(), False),
    T.StructField("rule_text_norm", T.StringType(), False),
    T.StructField("rule_key", T.StringType(), False),
    T.StructField("check_expression", T.StringType(), False),
    T.StructField("dimension", T.StringType(), False),
    T.StructField("fails_when_empty", T.BooleanType(), False),
    T.StructField("failure_message", T.StringType(), False),
    T.StructField("business_meaning", T.StringType(), False),
    T.StructField("assumption_note", T.StringType(), True),
    T.StructField("is_confirmed", T.BooleanType(), False),
    T.StructField("rule_version", T.IntegerType(), False),
    T.StructField("published_ts", T.TimestampType(), False),
])


def to_dataframe(spark, rows):
    ts = datetime.now(timezone.utc).replace(tzinfo=None)
    data = [tuple(r[f.name] if f.name != "published_ts" else ts for f in LOOKUP_SCHEMA.fields)
            for r in rows]
    return spark.createDataFrame(data, LOOKUP_SCHEMA)


# ==== RUN ====
# %% Build -> validate -> self-test -> publish
spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")   # second guard for date parsing
rule_rows = build_rule_rows()
validate_rule_rows(rule_rows)
test_result, keys_without_cases = self_test(spark, rule_rows)
print(f"Self-test passed: {test_result.count()} cases across {len(all_test_cases(rule_rows))} rule keys")
print(f"Rule keys checked for parse/run only (no value cases): {len(keys_without_cases)}")

lookup_df = to_dataframe(spark, rule_rows)
if WRITE_TABLE:
    (lookup_df.write.mode("overwrite").option("overwriteSchema", "true")
        .format("delta").saveAsTable(f"{META_SCHEMA}.{LOOKUP_TABLE}"))
    print(f"Published {lookup_df.count()} rules to {META_SCHEMA}.{LOOKUP_TABLE} (version {RULE_VERSION})")

display(lookup_df.orderBy("rule_id"))
