"""Gold aggregation tests: distinct-report grain, role breakdowns, and
country filtering on the current silver schemas.
"""
import datetime

import pytest


@pytest.fixture
def reports(spark_session):
    from pyspark.sql.types import (
        BooleanType,
        DateType,
        DoubleType,
        StringType,
        StructField,
        StructType,
    )

    return spark_session.createDataFrame(
        [
            # R1: US, January, serious + death, age 30
            ("R1", datetime.date(2024, 1, 15), "US", "Male", "18-29",
             True, True, 30.0),
            # R2: US, February, serious, no age
            ("R2", datetime.date(2024, 2, 1), "US", "Female", "Not reported",
             True, False, None),
            # R3: no reporter country, January, not serious
            ("R3", datetime.date(2024, 1, 20), None, "Unknown", "75+",
             False, None, None),
            # R4: blank country, January, not serious
            ("R4", datetime.date(2024, 1, 25), "  ", "Not reported", "45-59",
             False, False, 50.0),
        ],
        StructType([
            StructField("report_id", StringType()),
            StructField("received_date", DateType()),
            StructField("reporter_country", StringType()),
            StructField("patient_sex", StringType()),
            StructField("age_group", StringType()),
            StructField("is_serious", BooleanType()),
            StructField("seriousness_death", BooleanType()),
            StructField("patient_age_years", DoubleType()),
        ]),
    )


@pytest.fixture
def drugs(spark_session):
    from pyspark.sql.types import StringType, StructField, StructType

    return spark_session.createDataFrame(
        [
            ("R1", "DRUG A", "Suspect"),
            ("R1", "DRUG A", "Concomitant"),   # second mention in same report
            ("R2", "DRUG A", "Suspect"),
            ("R3", "DRUG B", "Concomitant"),
            ("R4", "DRUG C", "Interacting"),
        ],
        StructType([
            StructField("report_id", StringType()),
            StructField("drug_name", StringType()),
            StructField("drug_role", StringType()),
        ]),
    )


@pytest.fixture
def reactions(spark_session):
    from pyspark.sql.types import StringType, StructField, StructType

    return spark_session.createDataFrame(
        [
            ("R1", "NAUSEA"),
            ("R1", "NAUSEA"),   # duplicate reaction term within one report
            ("R1", "RASH"),
            ("R2", "NAUSEA"),
            ("R3", "RASH"),
        ],
        StructType([
            StructField("report_id", StringType()),
            StructField("reaction_name", StringType()),
        ]),
    )


def test_reports_summary_groups_by_year_country_sex_age(gold, reports):
    rows = gold["build_reports_summary"](reports).collect()
    by_key = {
        (r["report_year"], r["reporter_country"], r["patient_sex"], r["age_group"]): r
        for r in rows
    }
    # NULL and blank countries both collapse to "Unknown"
    assert len(rows) == 4
    us_male = by_key[(2024, "US", "Male", "18-29")]
    assert us_male["report_count"] == 1
    assert us_male["serious_report_count"] == 1
    assert us_male["death_report_count"] == 1
    unknown_75 = by_key[(2024, "Unknown", "Unknown", "75+")]
    assert unknown_75["serious_report_count"] == 0
    assert unknown_75["death_report_count"] is None


def test_reports_by_country_excludes_missing_country(gold, reports):
    rows = gold["build_reports_by_country"](reports).collect()
    countries = {r["reporter_country"]: r for r in rows}
    # only the two US reports survive; NULL and "  " are dropped
    assert set(countries) == {"US"}
    us = countries["US"]
    assert us["report_count"] == 2
    assert us["serious_report_count"] == 2
    assert us["serious_report_percentage"] == pytest.approx(100.0)


def test_top_drugs_counts_reports_not_mentions(gold, drugs):
    rows = gold["build_top_drugs"](drugs).collect()
    by_drug = {r["drug_name"]: r for r in rows}
    # DRUG A appears twice in R1 and once in R2: 3 mentions, 2 reports
    assert by_drug["DRUG A"]["drug_mentions"] == 3
    assert by_drug["DRUG A"]["report_count"] == 2
    # role breakdowns
    assert by_drug["DRUG A"]["suspect_count"] == 2
    assert by_drug["DRUG A"]["concomitant_count"] == 1
    assert by_drug["DRUG A"]["interacting_count"] == 0
    assert by_drug["DRUG C"]["interacting_count"] == 1
    # ties share the same dense rank
    assert by_drug["DRUG B"]["drug_rank"] == by_drug["DRUG C"]["drug_rank"]


def test_top_reactions_counts_reports_not_mentions(gold, reactions):
    rows = gold["build_top_reactions"](reactions).collect()
    by_reaction = {r["reaction_name"]: r for r in rows}
    # NAUSEA: 3 mentions (2 in R1, 1 in R2) but 2 distinct reports
    assert by_reaction["NAUSEA"]["reaction_mentions"] == 3
    assert by_reaction["NAUSEA"]["report_count"] == 2
    assert by_reaction["RASH"]["report_count"] == 2
    assert by_reaction["NAUSEA"]["reaction_rank"] == 1


def test_drug_reaction_pairs_use_distinct_report_grain(gold, drugs, reactions):
    rows = gold["build_drug_reaction_pairs"](drugs, reactions).collect()
    pairs = {(r["drug_name"], r["reaction_name"]): r["report_count"] for r in rows}
    # R1 lists DRUG A (twice) and NAUSEA (twice): the pair counts once
    assert pairs[("DRUG A", "NAUSEA")] == 2   # R1 + R2
    assert pairs[("DRUG A", "RASH")] == 1     # R1
    assert pairs[("DRUG B", "RASH")] == 1     # R3
    # R4 lists DRUG C but no reactions: no pair for it
    assert ("DRUG C", "NAUSEA") not in pairs


def test_validate_gold_grain_accepts_clean_aggregate(gold, reports):
    by_country = gold["build_reports_by_country"](reports)
    metrics = gold["validate_gold_grain"](by_country, "gold_reports_by_country")
    assert metrics["null_key_rows"] == 0
    assert metrics["duplicate_grains"] == 0
    assert metrics["invalid_report_counts"] == 0


def test_validate_gold_grain_allows_unknown_average_age(gold, reports):
    # groups with no usable ages keep a NULL average — a valid unknown
    summary = gold["build_reports_summary"](reports)
    metrics = gold["validate_gold_grain"](summary, "gold_reports_summary")
    assert metrics["null_key_rows"] == 0
    assert metrics["duplicate_grains"] == 0


def test_validate_gold_grain_rejects_duplicate_grain(gold, spark_session):
    from pyspark.sql.types import IntegerType, StringType, StructField, StructType

    duplicate = spark_session.createDataFrame(
        [("US", 1), ("US", 2)],
        StructType([
            StructField("reporter_country", StringType()),
            StructField("report_count", IntegerType()),
        ]),
    )
    with pytest.raises(RuntimeError, match="GOLD DATA QUALITY GATE FAILED"):
        gold["validate_gold_grain"](duplicate, "gold_reports_by_country")


def test_validate_gold_grain_rejects_null_keys(gold, spark_session):
    from pyspark.sql.types import IntegerType, StringType, StructField, StructType

    null_key = spark_session.createDataFrame(
        [(None, 5)],
        StructType([
            StructField("reporter_country", StringType()),
            StructField("report_count", IntegerType()),
        ]),
    )
    with pytest.raises(RuntimeError, match="GOLD DATA QUALITY GATE FAILED"):
        gold["validate_gold_grain"](null_key, "gold_reports_by_country")
