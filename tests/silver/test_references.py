"""SSB region codes: Bronze ingest, the mapping rules, the Silver join and Gold's county."""

from __future__ import annotations

import json
import shutil
from datetime import datetime, timezone
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from bronze import reference
from common.config import load_config
from common.contracts import RunContext
from gold.build import _with_dimension_keys
from silver.enrich import join_reference
from silver.model import REFERENCE_JOINS
from silver.references import (
    build_landing_municipality_rows,
    load_references,
    match_summary,
    normalize_municipality_code,
)

SAMPLE = Path(__file__).resolve().parents[1] / "data" / "ssb"


def sample(name: str) -> dict:
    return json.loads((SAMPLE / f"{name}.json").read_text(encoding="utf-8"))


@pytest.fixture
def ssb(tmp_path):
    """A config whose SSB URLs point at a copy of the sample files."""
    origin = tmp_path / "origin"
    shutil.copytree(SAMPLE, origin)
    cfg = load_config("test")
    cfg["storage"]["root"] = str(tmp_path / "storage")
    cfg["references"] = {
        "landing_municipality": {
            "target_date": "2024-01-01",
            "from": "2020-01-01",
            "to": "2025-12-31",
            "municipality_codes_url": (origin / "municipality_codes.json").as_uri(),
            "municipality_changes_url": (origin / "municipality_changes.json").as_uri(),
            "county_codes_url": (origin / "county_codes.json").as_uri(),
            "min_match_ratio": 0.5,
        }
    }

    def context(run_id="ssb-run", force=False):
        started = datetime(2026, 11, 28, tzinfo=timezone.utc)
        return RunContext(run_id, "test", started, cfg, force=force)

    return cfg, origin, context


def rows_by_code() -> dict[str, dict]:
    rows = build_landing_municipality_rows(
        sample("municipality_codes"), sample("municipality_changes"), sample("county_codes")
    )
    return {row["landing_municipality_code"]: row for row in rows}


# --- the mapping rules -------------------------------------------------------------


def test_valid_code_maps_to_itself():
    row = rows_by_code()["0301"]
    assert (row["municipality_code"], row["county_code"], row["mapping"]) == ("0301", "03", "same")


def test_renumbered_code_maps_to_its_2024_code():
    row = rows_by_code()["5401"]  # Tromsø, Troms og Finnmark (2020) -> Troms (2024)
    assert (row["municipality_code"], row["county_code"], row["county_name"]) == (
        "5501",
        "55",
        "Troms",
    )
    assert row["mapping"] == "renumbered"


def test_changes_are_followed_step_by_step():
    assert rows_by_code()["1902"]["municipality_code"] == "5501"  # 1902 -> 5401 -> 5501


def test_split_inside_one_county_keeps_the_county():
    row = rows_by_code()["1507"]  # Ålesund -> Ålesund + Haram, both in Møre og Romsdal
    assert (row["municipality_code"], row["county_code"], row["mapping"]) == (None, "15", "split")


def test_split_across_counties_and_unknown_codes_are_left_out():
    rows = rows_by_code()
    assert "9998" not in rows  # parts in two counties: no guess
    assert "9990" not in rows  # not in SSB's lists at all


def test_one_row_per_code():
    rows = build_landing_municipality_rows(
        sample("municipality_codes"), sample("municipality_changes"), sample("county_codes")
    )
    codes = [row["landing_municipality_code"] for row in rows]
    assert len(codes) == len(set(codes))


# --- Bronze -------------------------------------------------------------------------


def test_bronze_stores_files_unchanged_and_skips_an_unchanged_list(ssb):
    cfg, origin, context = ssb
    first = reference.ingest("landing_municipality", cfg["references"]["landing_municipality"],
                             context())
    assert first["status"] == "ingested"
    stored = Path(first["output"]) / "municipality_codes.json"
    assert stored.read_bytes() == (origin / "municipality_codes.json").read_bytes()

    again = reference.ingest("landing_municipality", cfg["references"]["landing_municipality"],
                             context("ssb-run-2"))
    assert again["status"] == "skipped"
    assert again["sha256"] == first["sha256"]


def test_a_changed_list_becomes_a_new_version(ssb):
    cfg, origin, context = ssb
    spec = cfg["references"]["landing_municipality"]
    first = reference.ingest("landing_municipality", spec, context())
    counties = json.loads((origin / "county_codes.json").read_text(encoding="utf-8"))
    counties["codes"].append({"code": "99", "name": "Test"})
    (origin / "county_codes.json").write_text(json.dumps(counties), encoding="utf-8")

    second = reference.ingest("landing_municipality", spec, context("ssb-run-2"))
    assert second["status"] == "ingested"
    assert second["sha256"] != first["sha256"]
    assert Path(first["output"]).is_dir()  # the old version is kept


def test_empty_or_broken_responses_are_rejected(ssb):
    cfg, origin, context = ssb
    (origin / "municipality_codes.json").write_text('{"codes": []}', encoding="utf-8")
    with pytest.raises(ValueError, match="no 'codes' entries"):
        reference.ingest("landing_municipality", cfg["references"]["landing_municipality"],
                         context())


# --- Silver join and Gold county ----------------------------------------------------


def catch_rows(spark):
    return spark.createDataFrame(
        [
            ("doc-1", "301", "3", "Oslo"),  # leading zero missing in the source
            ("doc-2", "5401", "54", "Troms og Finnmark"),  # 2020 code
            ("doc-3", "5501", "55", "Troms"),  # 2024 code for the same place
            ("doc-4", "1507", "15", "Møre og Romsdal"),  # split inside one county
            ("doc-5", "9990", None, None),  # not in SSB
            ("doc-6", None, None, None),  # landed abroad
        ],
        "document_number string, landing_municipality_code string, "
        "landing_county_code string, landing_county_name string",
    )


def joined(spark, context):
    tables, _ = load_references(spark, context())
    reference_table = tables["landing_municipality"]
    spec = next(s for s in REFERENCE_JOINS if s.name == "landing_municipality")
    df = normalize_municipality_code(catch_rows(spark))
    return join_reference(df, reference_table, spec)


def test_silver_join_maps_old_and_new_codes_to_one_county(spark, ssb):
    cfg, _, context = ssb
    reference.ingest_all(context())
    rows = {r.document_number: r for r in joined(spark, context).collect()}

    assert rows["doc-1"].landing_municipality_code == "0301"
    assert rows["doc-2"].ref_landing_municipality_county_code == "55"
    assert rows["doc-3"].ref_landing_municipality_county_code == "55"
    assert rows["doc-4"].ref_landing_municipality_county_code == "15"
    assert rows["doc-5"].ref_landing_municipality_matched is False
    assert rows["doc-6"].ref_landing_municipality_matched is False


def test_match_summary_counts_rows_with_a_code(spark, ssb):
    _, _, context = ssb
    reference.ingest_all(context())
    assert match_summary(joined(spark, context)) == {
        "rows_with_code": 5,
        "matched": 4,
        "unmatched": 1,
    }


def test_gold_uses_the_ssb_county_and_falls_back_to_the_source(spark, ssb):
    _, _, context = ssb
    reference.ingest_all(context())
    df = joined(spark, context)
    # the other columns Gold's keys are built from; their values don't matter here
    for column in ("landing_country_code", "landing_country_name", "species_code",
                   "species_name", "species_group_code", "species_group_name",
                   "species_main_group_code", "species_main_group_name", "species_fao_code",
                   "species_fao_name", "landing_year_month"):
        df = df.withColumn(column, F.lit("x"))
    rows = {r.document_number: r for r in _with_dimension_keys(df).collect()}

    assert rows["doc-2"].gold_landing_county_code == rows["doc-3"].gold_landing_county_code == "55"
    assert rows["doc-2"].region_id == rows["doc-3"].region_id  # one region, not two
    assert rows["doc-1"].gold_landing_county_code == "03"
    assert rows["doc-5"].gold_landing_county_code == "UNKNOWN"
