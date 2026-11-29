"""Build Silver reference tables from the SSB code lists in Bronze.

`landing_municipality` maps every municipality code that the catch data can contain to the
municipality and county *in the region structure valid on `target_date`* (2024-01-01).
That makes regions comparable across catch years, even though the 2024 county reform
renumbered many municipalities and the source uses both old and new codes.

Rules (see docs/ssb-references.md):
- a code valid on the target date maps to itself;
- an older code follows SSB's change table (old -> new), step by step, to valid codes;
- a code that was split maps to its county if every part lies in the same county
  (municipality left blank), and is left out if the parts lie in different counties;
- codes SSB doesn't know (for example 9990, or landings abroad) are left out, so the
  join marks those rows as unmatched instead of guessing.
"""

from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path
from typing import Any

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from bronze.reference import newest_snapshot
from common.contracts import RunContext

LANDING_MUNICIPALITY = "landing_municipality"
KEY = "landing_municipality_code"

LANDING_MUNICIPALITY_SCHEMA = StructType(
    [
        StructField(KEY, StringType(), False),
        StructField("municipality_code", StringType(), True),
        StructField("municipality_name", StringType(), True),
        StructField("county_code", StringType(), False),
        StructField("county_name", StringType(), True),
        StructField("mapping", StringType(), False),  # same | renumbered | split
    ]
)


def pad_code(column: Column, width: int) -> Column:
    """'301' -> '0301': SSB codes keep their leading zeros, the source sometimes doesn't."""
    trimmed = F.trim(column)
    pattern = f"^[0-9]{{1,{width - 1}}}$"
    return F.when(trimmed.rlike(pattern), F.lpad(trimmed, width, "0")).otherwise(trimmed)


def normalize_municipality_code(df: DataFrame) -> DataFrame:
    return df.withColumn(KEY, pad_code(F.col(KEY), 4))


def build_landing_municipality_rows(
    municipality_codes: dict[str, Any],
    municipality_changes: dict[str, Any],
    county_codes: dict[str, Any],
) -> list[dict[str, Any]]:
    """Pure Python, so the mapping rules can be tested without Spark."""
    valid = {entry["code"]: entry["name"] for entry in municipality_codes["codes"]}
    counties = {entry["code"]: entry["name"] for entry in county_codes["codes"]}

    successors: dict[str, set[str]] = defaultdict(set)
    for change in municipality_changes["codeChanges"]:
        old, new = change.get("oldCode"), change.get("newCode")
        if old and new and old != new:
            successors[old].add(new)

    def resolve(code: str, seen: frozenset[str] = frozenset()) -> set[str]:
        if code in valid:
            return {code}
        if code in seen:  # guard against a loop in the change table
            return set()
        found: set[str] = set()
        for new in successors.get(code, ()):
            found |= resolve(new, seen | {code})
        return found

    known = set(valid) | set(successors) | {new for news in successors.values() for new in news}
    rows = []
    for code in sorted(known):
        targets = resolve(code)
        county_set = {target[:2] for target in targets}
        if len(county_set) != 1:
            continue  # unknown, or split across counties: leave unmatched
        county = county_set.pop()
        if len(targets) == 1:
            target = next(iter(targets))
            municipality_code, municipality_name = target, valid[target]
            mapping = "same" if target == code else "renumbered"
        else:
            municipality_code, municipality_name, mapping = None, None, "split"
        rows.append(
            {
                KEY: code,
                "municipality_code": municipality_code,
                "municipality_name": municipality_name,
                "county_code": county,
                "county_name": counties.get(county),
                "mapping": mapping,
            }
        )
    return rows


def _read(snapshot: Path, key: str) -> dict[str, Any]:
    return json.loads((snapshot / f"{key}.json").read_text(encoding="utf-8"))


def load_references(spark: SparkSession, ctx: RunContext) -> tuple[dict[str, DataFrame], dict]:
    """Reference DataFrames for the configured references, plus their Bronze versions."""
    tables: dict[str, DataFrame] = {}
    versions: dict[str, str] = {}
    for name in ctx.config.get("references") or {}:
        if name != LANDING_MUNICIPALITY:
            raise ValueError(f"Unknown reference {name!r}; expected {LANDING_MUNICIPALITY!r}")
        snapshot = newest_snapshot(name, ctx)
        rows = build_landing_municipality_rows(
            _read(snapshot, "municipality_codes"),
            _read(snapshot, "municipality_changes"),
            _read(snapshot, "county_codes"),
        )
        tables[name] = spark.createDataFrame(rows, LANDING_MUNICIPALITY_SCHEMA)
        versions[name] = snapshot.name.removeprefix("source_version=")
    return tables, versions


def match_summary(enriched: DataFrame) -> dict[str, int]:
    """How many rows with a municipality code found a match (one pass)."""
    flag = f"ref_{LANDING_MUNICIPALITY}_matched"
    if flag not in enriched.columns:
        return {}
    row = enriched.agg(
        F.sum(F.col(KEY).isNotNull().cast("long")).alias("with_code"),
        F.sum(F.coalesce(F.col(flag), F.lit(False)).cast("long")).alias("matched"),
    ).first()
    with_code, matched = int(row["with_code"] or 0), int(row["matched"] or 0)
    return {"rows_with_code": with_code, "matched": matched, "unmatched": with_code - matched}
