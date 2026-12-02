"""Silver transform tests: the normalization helpers shared by the
report-level and child-table transformations.
"""
import datetime

from pyspark.sql import functions as F


def _rows(spark, schema, data):
    return spark.createDataFrame(data, schema)


def test_fda_date_parses_compact_format(silver, spark_session):
    from pyspark.sql.types import StringType, StructField, StructType

    df = _rows(
        spark_session,
        StructType([StructField("d", StringType())]),
        [("20240115",), ("19860401",), ("not-a-date",), (None,)],
    )
    parsed = (
        df.withColumn("parsed", silver["fda_date"](F.col("d")))
        .select("parsed")
        .collect()
    )
    values = [row["parsed"] for row in parsed]
    assert values[0] == datetime.date(2024, 1, 15)
    assert values[1] == datetime.date(1986, 4, 1)
    assert values[2] is None
    assert values[3] is None


def test_yes_no_flag_maps_openfda_codes(silver, spark_session):
    from pyspark.sql.types import StringType, StructField, StructType

    df = _rows(
        spark_session,
        StructType([StructField("flag", StringType())]),
        [("1",), ("2",), ("0",), ("",), (None,)],
    )
    values = [
        row["mapped"] for row in
        df.withColumn("mapped", silver["yes_no_flag"](F.col("flag"))).collect()
    ]
    # "1" = yes, "2" = no, anything else is unknown
    assert values[0] is True
    assert values[1] is False
    assert values[2] is None
    assert values[3] is None
    assert values[4] is None


def test_duplicate_key_groups_counts_only_repeated_keys(silver, spark_session):
    from pyspark.sql.types import StringType, StructField, StructType

    schema = StructType([
        StructField("report_id", StringType()),
        StructField("report_version", StringType()),
    ])
    df = _rows(
        spark_session,
        schema,
        [
            ("R1", None),
            ("R1", None),   # duplicate: same NULL version
            ("R2", "1"),
            ("R2", "2"),   # different versions: not a duplicate group
            ("R3", None),
        ],
    )
    assert silver["duplicate_key_groups"](df, ["report_id", "report_version"]) == 1
    assert silver["duplicate_key_groups"](df, ["report_id"]) == 2
    assert silver["duplicate_key_groups"](df.where("report_id = 'R3'"), ["report_id"]) == 0
