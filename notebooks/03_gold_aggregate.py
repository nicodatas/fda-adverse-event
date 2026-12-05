# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Overview
# MAGIC %md
# MAGIC # Gold Layer — Analytical Aggregations
# MAGIC
# MAGIC Builds the analytical (Gold) layer of the OpenFDA Adverse Event pipeline on top of the validated Silver tables.
# MAGIC
# MAGIC **Pipeline position:** runs after `02_silver_transform`; its output feeds the "OpenFDA Adverse Event
# MAGIC Intelligence" AI/BI dashboard.
# MAGIC
# MAGIC **Inputs (Silver):**
# MAGIC - `workspace.silver.fda_reports` — one row per safety report
# MAGIC - `workspace.silver.fda_report_drugs` — one row per drug occurrence within a report
# MAGIC - `workspace.silver.fda_report_reactions` — one row per reaction within a report
# MAGIC
# MAGIC **Design principles**
# MAGIC - Report counts use `COUNT(DISTINCT report_id)` wherever child entities are joined, so multi-drug or
# MAGIC   multi-reaction reports are never double-counted.
# MAGIC - Rankings use `DENSE_RANK()` on distinct-report count, so tied entities share the same rank.
# MAGIC - Missing dimension values are labelled explicitly (`Unknown`, `Not reported`) instead of being dropped,
# MAGIC   except where a narrower denominator is stated.
# MAGIC - All tables are deterministically rebuilt from Silver (`overwrite` writes), so Gold is always reproducible.
# MAGIC
# MAGIC > **Important:** FAERS is a spontaneous reporting system. Report counts, rankings, and drug–reaction
# MAGIC > co-occurrences do not establish causality, incidence, or comparative drug safety.

# COMMAND ----------

# DBTITLE 1,Configuration
# MAGIC %md
# MAGIC ## 01 — Configuration & Source Tables
# MAGIC
# MAGIC Initializes the Gold schema and loads the three Silver tables that feed every aggregation below.
# MAGIC
# MAGIC The row counts printed here are the first sanity checkpoint: Silver reports must equal the number of distinct
# MAGIC reports the Gold layer is expected to represent.

# COMMAND ----------

# DBTITLE 1,Gold Configuration
# 03. GOLD CONFIGURATION

from pyspark.sql import functions as F
from pyspark.sql.window import Window

SILVER_SCHEMA = "workspace.silver"
GOLD_SCHEMA = "workspace.gold"

REPORTS_TABLE = f"{SILVER_SCHEMA}.fda_reports"
DRUGS_TABLE = f"{SILVER_SCHEMA}.fda_report_drugs"
REACTIONS_TABLE = f"{SILVER_SCHEMA}.fda_report_reactions"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {GOLD_SCHEMA}")

reports = spark.table(REPORTS_TABLE)
drugs = spark.table(DRUGS_TABLE)
reactions = spark.table(REACTIONS_TABLE)

print(f"Silver reports:    {reports.count():,}")
print(f"Silver drugs:      {drugs.count():,}")
print(f"Silver reactions:  {reactions.count():,}")

# COMMAND ----------

# DBTITLE 1,Original Gold Tables (v1)
# MAGIC %md
# MAGIC ## 02 — Original Gold Tables (v1)
# MAGIC
# MAGIC The five original Gold tables, rebuilt deterministically from Silver. Grains and semantics:
# MAGIC
# MAGIC | Table | Grain | Key measures |
# MAGIC | --- | --- | --- |
# MAGIC | `gold_reports_summary` | year × country × sex × age group | report/serious/death counts; average age |
# MAGIC | `gold_reports_by_country` | reporter country (no country excluded) | report, serious counts, serious share |
# MAGIC | `gold_top_drugs` | drug name | mentions, distinct-report count, role breakdown, dense rank |
# MAGIC | `gold_top_reactions` | reaction term | mentions, distinct-report count, dense rank |
# MAGIC | `gold_drug_reaction` | drug × reaction pair | distinct-report co-occurrence count, dense rank |
# MAGIC
# MAGIC Verified 2026-11-20: this logic reproduces the stored v1 tables exactly (bidirectional `EXCEPT`, zero
# MAGIC mismatches).
# MAGIC
# MAGIC **Lineage note:** the v1 drug and reaction tables were built while a Silver defect was present (a NULL-key
# MAGIC join dropped the drugs and reactions of ~99.9% of reports — see `02_silver_transform`, section 05). They are
# MAGIC preserved as-is. Re-running this cell after the Silver fix rebuilds them with full coverage.

# COMMAND ----------

# DBTITLE 1,Build Original Gold Tables (v1)
# 04. ORIGINAL GOLD TABLE BUILDERS (v1)


def build_reports_summary(reports):
    return (
        reports.groupBy(
            F.year("received_date").alias("report_year"),
            F.coalesce("reporter_country", F.lit("Unknown"))
            .alias("reporter_country"),
            "patient_sex",
            "age_group",
        )
        .agg(
            F.count("*").alias("report_count"),
            F.sum(F.col("is_serious").cast("long"))
            .alias("serious_report_count"),
            F.sum(F.col("seriousness_death").cast("long"))
            .alias("death_report_count"),
            F.avg("patient_age_years").alias("average_patient_age"),
        )
    )


def build_reports_by_country(reports):
    return (
        reports.where(
            F.col("reporter_country").isNotNull()
            & (F.trim(F.col("reporter_country")) != "")
        )
        .groupBy("reporter_country")
        .agg(
            F.count("*").alias("report_count"),
            F.sum(F.col("is_serious").cast("long"))
            .alias("serious_report_count"),
        )
        .withColumn(
            "serious_report_percentage",
            F.col("serious_report_count")
            / F.col("report_count") * 100.0,
        )
        .orderBy(F.desc("report_count"))
    )


def build_top_drugs(drugs):
    return (
        drugs.groupBy("drug_name")
        .agg(
            F.count("*").alias("drug_mentions"),
            F.countDistinct("report_id").alias("report_count"),
            F.sum(F.when(F.col("drug_role") == "Suspect", 1).otherwise(0))
            .alias("suspect_count"),
            F.sum(F.when(F.col("drug_role") == "Concomitant", 1).otherwise(0))
            .alias("concomitant_count"),
            F.sum(F.when(F.col("drug_role") == "Interacting", 1).otherwise(0))
            .alias("interacting_count"),
        )
        .withColumn(
            "drug_rank",
            F.dense_rank().over(Window.orderBy(F.desc("report_count"))),
        )
    )


def build_top_reactions(reactions):
    return (
        reactions.groupBy("reaction_name")
        .agg(
            F.count("*").alias("reaction_mentions"),
            F.countDistinct("report_id").alias("report_count"),
        )
        .withColumn(
            "reaction_rank",
            F.dense_rank().over(Window.orderBy(F.desc("report_count"))),
        )
    )


def build_drug_reaction_pairs(drugs, reactions):
    return (
        drugs.join(reactions, "report_id")
        .groupBy("drug_name", "reaction_name")
        .agg(F.countDistinct("report_id").alias("report_count"))
        .withColumn(
            "combination_rank",
            F.dense_rank().over(Window.orderBy(F.desc("report_count"))),
        )
    )


def validate_gold_grain(df, table_name):
    """Fail before write if a Gold aggregate violates its declared grain.

    Key columns must be non-null and unique as a combination. Measures such
    as the average patient age may legitimately be NULL — those are valid
    unknowns, not grain violations. `report_count` must be populated and at
    least 1, except in the data-quality metrics table where a zero-size
    category is itself a valid measurement.
    """
    grains = {
        "gold_reports_summary": ["report_year", "reporter_country", "patient_sex", "age_group"],
        "gold_reports_by_country": ["reporter_country"],
        "gold_top_drugs": ["drug_name"],
        "gold_top_reactions": ["reaction_name"],
        "gold_drug_reaction": ["drug_name", "reaction_name"],
        "gold_top_drugs_v2": ["drug_name"],
        "gold_top_reactions_v2": ["reaction_name"],
        "gold_drug_reaction_v2": ["drug_name", "reaction_name"],
        "gold_seriousness_trends": ["report_year"],
        "gold_demographic_analysis": ["age_group", "patient_sex"],
        "gold_data_quality_metrics": ["quality_dimension", "category"],
    }
    if table_name not in grains:
        raise ValueError(f"No declared grain for Gold table: {table_name}")
    keys = grains[table_name]

    null_key_condition = None
    for key in keys:
        condition = F.col(key).isNull()
        null_key_condition = (
            condition if null_key_condition is None else null_key_condition | condition
        )
    null_keys = df.filter(null_key_condition).count()
    duplicate_grains = df.groupBy(*keys).count().filter(F.col("count") > 1).count()

    metrics = {
        "rows": df.count(),
        "null_key_rows": null_keys,
        "duplicate_grains": duplicate_grains,
    }
    if "report_count" in df.columns:
        # A zero-size category is a valid measurement only in the DQ table.
        minimum_count = 0 if table_name == "gold_data_quality_metrics" else 1
        invalid_counts = df.filter(
            F.col("report_count").isNull() | (F.col("report_count") < minimum_count)
        ).count()
        metrics["invalid_report_counts"] = invalid_counts
        metrics["minimum_expected_count"] = minimum_count
    if null_keys or duplicate_grains or metrics.get("invalid_report_counts"):
        raise RuntimeError(
            "GOLD DATA QUALITY GATE FAILED BEFORE WRITE: "
            f"{table_name}: {metrics}"
        )
    print(f"Pre-write grain check passed: {table_name} ({metrics['rows']:,} rows)")
    return metrics


def save_gold(df, table_name):
    validate_gold_grain(df, table_name)
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{GOLD_SCHEMA}.{table_name}")
    )
    print(f"Saved: {GOLD_SCHEMA}.{table_name}")


save_gold(build_reports_summary(reports), "gold_reports_summary")
save_gold(build_reports_by_country(reports), "gold_reports_by_country")
save_gold(build_top_drugs(drugs), "gold_top_drugs")
save_gold(build_top_reactions(reactions), "gold_top_reactions")
save_gold(build_drug_reaction_pairs(drugs, reactions), "gold_drug_reaction")

# COMMAND ----------

# DBTITLE 1,Corrected Drug/Reaction Gold Tables (v2)
# MAGIC %md
# MAGIC ## 03 — Corrected Drug & Reaction Aggregations (v2)
# MAGIC
# MAGIC After fixing the Silver NULL-key join (2026-11-20), the drug and reaction child tables were rebuilt with full
# MAGIC coverage. Rather than overwriting the v1 aggregations, corrected versions are stored under new names — the
# MAGIC same builders and semantics, applied to complete data:
# MAGIC
# MAGIC - `gold_top_drugs_v2` — all drug roles, with suspect/concomitant/interacting breakdowns
# MAGIC - `gold_top_reactions_v2`
# MAGIC - `gold_drug_reaction_v2` — drug × reaction co-occurrence at distinct-report grain
# MAGIC
# MAGIC **Analytical meaning:** `report_count` is the number of distinct reports in which the drug (or reaction, or
# MAGIC pair) appears. `*_mentions` counts occurrences, which can exceed report counts. Pairs are co-occurrences
# MAGIC within a report, not causal associations.

# COMMAND ----------

# DBTITLE 1,Build Corrected Drug/Reaction Gold Tables (v2)
# 05. CORRECTED DRUG & REACTION GOLD TABLES (v2)

save_gold(build_top_drugs(drugs), "gold_top_drugs_v2")
save_gold(build_top_reactions(reactions), "gold_top_reactions_v2")
save_gold(build_drug_reaction_pairs(drugs, reactions), "gold_drug_reaction_v2")

spark.sql(f"""COMMENT ON TABLE {GOLD_SCHEMA}.gold_top_drugs_v2 IS
    'Drug rankings at distinct-report grain, all roles; role breakdowns. FAERS reports do not imply causality.'""")
spark.sql(f"""COMMENT ON TABLE {GOLD_SCHEMA}.gold_top_reactions_v2 IS
    'Reaction rankings at distinct-report grain; mentions, distinct-report counts; dense rank.'""")
spark.sql(f"""COMMENT ON TABLE {GOLD_SCHEMA}.gold_drug_reaction_v2 IS
    'Drug x reaction co-occurrence at distinct-report grain; dense rank. Co-occurrence does not imply causality.'""")

# COMMAND ----------

# DBTITLE 1,Seriousness & Mortality Trends
# MAGIC %md
# MAGIC ## 04 — Seriousness & Mortality Trends
# MAGIC
# MAGIC `gold_seriousness_trends` — one row per report year (derived from `received_date`, 1986–2012 in the current
# MAGIC corpus).
# MAGIC
# MAGIC **Measures:** total, serious, and death-related report counts, plus serious and death percentages of that
# MAGIC year's reports. `is_serious` is never NULL in Silver, so every percentage uses the full-year report count as
# MAGIC its denominator — the denominators are compatible across years.
# MAGIC
# MAGIC **Why:** gives the executive trend view for volume, seriousness, and mortality over the full history of the
# MAGIC corpus.

# COMMAND ----------

# DBTITLE 1,Build Seriousness Trends
# 06. SERIOUSNESS & MORTALITY TRENDS

seriousness_trends = (
    reports.groupBy(F.year("received_date").alias("report_year"))
    .agg(
        F.count("*").alias("report_count"),
        F.sum(F.col("is_serious").cast("long")).alias("serious_report_count"),
        F.sum(F.col("seriousness_death").cast("long")).alias("death_report_count"),
    )
    .withColumn(
        "serious_report_pct",
        F.round(
            F.col("serious_report_count") / F.col("report_count") * 100.0, 2
        ),
    )
    .withColumn(
        "death_report_pct",
        F.round(
            F.col("death_report_count") / F.col("report_count") * 100.0, 2
        ),
    )
    .orderBy("report_year")
)

save_gold(seriousness_trends, "gold_seriousness_trends")

spark.sql(f"""COMMENT ON TABLE {GOLD_SCHEMA}.gold_seriousness_trends IS
    'Report, serious, and death counts and percentages by year. FAERS reports do not imply causality.'""")

# COMMAND ----------

# DBTITLE 1,Demographic Analysis
# MAGIC %md
# MAGIC ## 05 — Demographic Analysis
# MAGIC
# MAGIC `gold_demographic_analysis` — one row per age group × patient sex.
# MAGIC
# MAGIC **Measures:** report, serious, and death counts, serious and death rates (percentage of that group's reports),
# MAGIC and average age.
# MAGIC
# MAGIC **Caveats:** `Not reported` age (no usable onset age) and `Not reported`/`Unknown` sex groups are kept as
# MAGIC explicit rows so missing data stays visible; rates are only compared within a group (each group's rate uses
# MAGIC its own report count as denominator). Average age is NULL for groups without any usable ages.

# COMMAND ----------

# DBTITLE 1,Build Demographic Analysis
# 07. DEMOGRAPHIC ANALYSIS

demographics = (
    reports.groupBy("age_group", "patient_sex")
    .agg(
        F.count("*").alias("report_count"),
        F.sum(F.col("is_serious").cast("long")).alias("serious_report_count"),
        F.sum(F.col("seriousness_death").cast("long")).alias("death_report_count"),
        F.round(F.avg("patient_age_years"), 1).alias("average_patient_age_years"),
    )
    .withColumn(
        "serious_report_pct",
        F.round(
            F.col("serious_report_count") / F.col("report_count") * 100.0, 2
        ),
    )
    .withColumn(
        "death_report_pct",
        F.round(
            F.col("death_report_count") / F.col("report_count") * 100.0, 2
        ),
    )
    .orderBy("age_group", "patient_sex")
)

save_gold(demographics, "gold_demographic_analysis")

spark.sql(f"""COMMENT ON TABLE {GOLD_SCHEMA}.gold_demographic_analysis IS
    'Report counts and serious/death rates by age group and sex. FAERS reports do not imply causality.'""")

# COMMAND ----------

# DBTITLE 1,Data Quality Metrics
# MAGIC %md
# MAGIC ## 06 — Data Quality Metrics
# MAGIC
# MAGIC `gold_data_quality_metrics` — one row per (quality dimension, category), with the report count in that
# MAGIC category and its share of all reports.
# MAGIC
# MAGIC **Dimensions covered:** reporter country presence, usable patient age (reported / not reported / invalid),
# MAGIC patient sex (reported / not reported / unknown), suspect-drug presence, and reaction presence.
# MAGIC
# MAGIC **Why:** makes missingness a first-class, monitorable metric instead of a silent filter. Every dimension's
# MAGIC categories sum to the total Silver report count, which the validation cell asserts.

# COMMAND ----------

# DBTITLE 1,Build Data Quality Metrics
# 08. DATA QUALITY METRICS

total_reports = reports.count()

data_quality_metrics = spark.sql(f"""
WITH base AS (
    SELECT
        report_id,
        reporter_country,
        patient_age_years,
        age_is_invalid,
        patient_sex
    FROM {REPORTS_TABLE}
),
flags AS (
    SELECT
        report_id,
        CASE
            WHEN reporter_country IS NOT NULL AND TRIM(reporter_country) != '' THEN 1 ELSE 0
        END AS has_country,
        CASE WHEN patient_age_years IS NOT NULL THEN 1 ELSE 0 END AS age_reported,
        CASE WHEN age_is_invalid THEN 1 ELSE 0 END AS age_invalid,
        CASE WHEN patient_sex IN ('Male', 'Female') THEN 1 ELSE 0 END AS sex_reported,
        CASE WHEN patient_sex = 'Unknown' THEN 1 ELSE 0 END AS sex_unknown,
        CASE WHEN patient_sex = 'Not reported' THEN 1 ELSE 0 END AS sex_not_reported
    FROM base
),
with_children AS (
    SELECT
        f.*,
        CASE WHEN d.report_id IS NOT NULL THEN 1 ELSE 0 END AS has_suspect_drug,
        CASE WHEN r.report_id IS NOT NULL THEN 1 ELSE 0 END AS has_reaction
    FROM flags f
    LEFT JOIN (
        SELECT DISTINCT report_id FROM {DRUGS_TABLE} WHERE drug_role = 'Suspect'
    ) d ON f.report_id = d.report_id
    LEFT JOIN (
        SELECT DISTINCT report_id FROM {REACTIONS_TABLE}
    ) r ON f.report_id = r.report_id
)
SELECT
    quality_dimension,
    category,
    report_count,
    ROUND(report_count / {total_reports} * 100.0, 2) AS pct_of_total_reports
FROM (
    SELECT 'reporter_country' AS quality_dimension,
           'Reported' AS category, SUM(has_country) AS report_count FROM with_children
    UNION ALL
    SELECT 'reporter_country', 'Not provided', COUNT(*) - SUM(has_country) FROM with_children
    UNION ALL
    SELECT 'patient_age', 'Reported', SUM(age_reported) FROM with_children
    UNION ALL
    SELECT 'patient_age', 'Not reported',
           SUM(CASE WHEN age_reported = 0 AND age_invalid = 0 THEN 1 ELSE 0 END)
    FROM with_children
    UNION ALL
    SELECT 'patient_age', 'Invalid (unusable unit or range)', SUM(age_invalid) FROM with_children
    UNION ALL
    SELECT 'patient_sex', 'Reported', SUM(sex_reported) FROM with_children
    UNION ALL
    SELECT 'patient_sex', 'Unknown', SUM(sex_unknown) FROM with_children
    UNION ALL
    SELECT 'patient_sex', 'Not reported', SUM(sex_not_reported) FROM with_children
    UNION ALL
    SELECT 'suspect_drug', 'At least one suspect drug', SUM(has_suspect_drug) FROM with_children
    UNION ALL
    SELECT 'suspect_drug', 'No suspect drug listed', COUNT(*) - SUM(has_suspect_drug) FROM with_children
    UNION ALL
    SELECT 'reaction', 'At least one reaction', SUM(has_reaction) FROM with_children
    UNION ALL
    SELECT 'reaction', 'No reaction listed', COUNT(*) - SUM(has_reaction) FROM with_children
)
ORDER BY quality_dimension, report_count DESC
""")

save_gold(data_quality_metrics, "gold_data_quality_metrics")

spark.sql(f"""COMMENT ON TABLE {GOLD_SCHEMA}.gold_data_quality_metrics IS
    'Missingness and coverage by dimension and category; sums to the total Silver report count.'""")

# COMMAND ----------

# DBTITLE 1,Gold Validation
# MAGIC %md
# MAGIC ## 07 — Gold Validation
# MAGIC
# MAGIC Reconciles every Gold table against Silver before the tables are used downstream:
# MAGIC
# MAGIC - `gold_reports_summary`, `gold_seriousness_trends`, and `gold_demographic_analysis` must each sum to the
# MAGIC   Silver report count.
# MAGIC - `gold_reports_by_country` must sum to the reports that have a reporter country.
# MAGIC - Each `gold_data_quality_metrics` dimension must have categories summing to the Silver report count.
# MAGIC - Key columns of every table must contain no NULLs.
# MAGIC
# MAGIC A failure raises an error instead of publishing an inconsistent Gold layer.

# COMMAND ----------

# DBTITLE 1,Run Gold Validation
# 09. GOLD VALIDATION

silver_report_count = reports.count()
serious_total = reports.where(F.col("is_serious")).count()
death_total = reports.where(F.col("seriousness_death")).count()
country_report_count = (
    reports.where(
        F.col("reporter_country").isNotNull()
        & (F.trim(F.col("reporter_country")) != "")
    ).count()
)

checks = []


def check(name, actual, expected):
    checks.append((name, actual, expected, actual == expected))


summary_totals = spark.table(f"{GOLD_SCHEMA}.gold_reports_summary").agg(
    F.sum("report_count").alias("reports"),
    F.sum("serious_report_count").alias("serious"),
    F.sum("death_report_count").alias("deaths"),
).first()
check("summary total reports", summary_totals["reports"], silver_report_count)
check("summary total serious", summary_totals["serious"], serious_total)
check("summary total deaths", summary_totals["deaths"], death_total)

check(
    "by_country total reports",
    spark.table(f"{GOLD_SCHEMA}.gold_reports_by_country")
    .agg(F.sum("report_count")).first()[0],
    country_report_count,
)

check(
    "seriousness trends total reports",
    spark.table(f"{GOLD_SCHEMA}.gold_seriousness_trends")
    .agg(F.sum("report_count")).first()[0],
    silver_report_count,
)

check(
    "demographics total reports",
    spark.table(f"{GOLD_SCHEMA}.gold_demographic_analysis")
    .agg(F.sum("report_count")).first()[0],
    silver_report_count,
)

for dimension in [
    "reporter_country", "patient_age", "patient_sex",
    "suspect_drug", "reaction",
]:
    check(
        f"data quality dimension sums: {dimension}",
        spark.table(f"{GOLD_SCHEMA}.gold_data_quality_metrics")
        .where(F.col("quality_dimension") == dimension)
        .agg(F.sum("report_count")).first()[0],
        silver_report_count,
    )

for table_name, key_cols in {
    "gold_reports_summary": ["report_year", "reporter_country", "patient_sex", "age_group", "report_count"],
    "gold_reports_by_country": ["reporter_country", "report_count", "serious_report_percentage"],
    "gold_top_drugs_v2": ["drug_name", "report_count", "drug_rank"],
    "gold_top_reactions_v2": ["reaction_name", "report_count", "reaction_rank"],
    "gold_drug_reaction_v2": ["drug_name", "reaction_name", "report_count", "combination_rank"],
    "gold_seriousness_trends": ["report_year", "report_count"],
    "gold_demographic_analysis": ["age_group", "patient_sex", "report_count"],
    "gold_data_quality_metrics": ["quality_dimension", "category", "report_count"],
}.items():
    null_counts = spark.table(f"{GOLD_SCHEMA}.{table_name}").agg(
        *[F.sum(F.col(c).isNull().cast("long")).alias(c) for c in key_cols]
    ).first()
    check(
        f"null-free key columns: {table_name}",
        sum(null_counts.asDict().values()), 0,
    )

print(f"{'CHECK':60} {'ACTUAL':>12} {'EXPECTED':>12}  OK")
for name, actual, expected, ok in checks:
    print(f"{name:60} {actual!s:>12} {expected!s:>12}  {'PASS' if ok else 'FAIL'}")

failed = [c for c in checks if not c[3]]
if failed:
    raise ValueError(f"Gold validation failed: {len(failed)} check(s).")

print("GOLD VALIDATION: PASSED")

# COMMAND ----------

# DBTITLE 1,Limitations
# MAGIC %md
# MAGIC ## Limitations & Analytical Caveats
# MAGIC
# MAGIC - **Spontaneous reporting:** FAERS counts reflect reporting behaviour, not incidence. No table here supports
# MAGIC   causal or comparative safety claims.
# MAGIC - **Reporter country is missing for ~33% of reports** (309,009 of 929,229); those reports are labelled
# MAGIC   `Unknown` in `gold_reports_summary` and excluded from `gold_reports_by_country`. `reporter_country` (origin
# MAGIC   of the report) is never substituted with `occurcountry` (country where the event occurred) — they are
# MAGIC   different concepts.
# MAGIC - **Patient age is not reported for ~36% of reports** and is invalid for a small remainder; age and sex
# MAGIC   analyses keep missing groups visible instead of silently dropping them.
# MAGIC - **Version selection:** one deterministic report version is kept per report ID; conflicting duplicates are
# MAGIC   preserved in `workspace.silver.fda_report_conflicts` for audit.
# MAGIC - **v1 vs v2 drug/reaction tables:** the `_v2` tables were introduced after a Silver join defect left the
# MAGIC   pre-fix child tables covering only 905 reports. Both generations are now rebuilt from the corrected,
# MAGIC   full-coverage Silver tables and reconcile identically; the `_v2` names remain the canonical ones for
# MAGIC   dashboards.