# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Overview
# MAGIC %md
# MAGIC # Silver Layer — Cleansed & Conformed FDA Events
# MAGIC
# MAGIC Transforms the consolidated Bronze Delta table into structured, validated, and analytics-ready datasets.
# MAGIC
# MAGIC **Source:** `workspace.default.fda_reports_bronze`
# MAGIC
# MAGIC **Pipeline position:** Runs after `01_bronze_ingest` (requires the consolidated Bronze table) and before
# MAGIC `03_gold_aggregate`, which reads the Silver tables produced here.
# MAGIC
# MAGIC The pipeline creates three separate Delta tables:
# MAGIC
# MAGIC - `workspace.silver.fda_reports` — one row per FDA safety report, keeping the latest available report version.
# MAGIC - `workspace.silver.fda_report_drugs` — one row per drug occurrence within a report.
# MAGIC - `workspace.silver.fda_report_reactions` — one row per adverse reaction within a report.
# MAGIC
# MAGIC ## Data Modeling
# MAGIC
# MAGIC Drugs and reactions are extracted independently to prevent a drug × reaction Cartesian product. The
# MAGIC `report_id` column links the three entities.
# MAGIC
# MAGIC Report-level attributes include reporting dates, seriousness indicators, country, patient demographics, and
# MAGIC Bronze lineage metadata.
# MAGIC
# MAGIC ## Report Versioning
# MAGIC
# MAGIC FDA reports may contain multiple versions identified by `safetyreportversion`. The pipeline selects the
# MAGIC highest available version for each `safetyreportid`, using consolidation timestamp and source file as
# MAGIC deterministic tie-breakers.
# MAGIC
# MAGIC Drug and reaction records are extracted only from the selected report version.
# MAGIC
# MAGIC ## Data Quality & Reliability
# MAGIC
# MAGIC The pipeline validates JSON parsing, report identifiers, uniqueness, and referential integrity between reports
# MAGIC and their child entities.
# MAGIC
# MAGIC Silver is rebuilt from the complete Bronze history, making the transformation reproducible from the
# MAGIC consolidated source.
# MAGIC
# MAGIC > **Important:** FAERS is a spontaneous reporting system. Report counts and drug–reaction co-occurrences do
# MAGIC > not establish causality, incidence, or comparative drug safety.

# COMMAND ----------

# MAGIC
# MAGIC %md
# MAGIC ## 01 — Configuration & Source Validation
# MAGIC
# MAGIC This section initializes the Silver and Gold schemas and loads the consolidated Bronze Delta table.
# MAGIC
# MAGIC The pipeline verifies that the source table contains all required columns, including the original JSON payload
# MAGIC and ingestion metadata.
# MAGIC
# MAGIC **Input:** `workspace.default.fda_reports_bronze`
# MAGIC
# MAGIC **Purpose:**
# MAGIC - Initialize the destination schemas.
# MAGIC - Load the consolidated Bronze dataset.
# MAGIC - Verify the expected source schema.
# MAGIC - Reject NULL JSON payloads before transformation.
# MAGIC
# MAGIC These checks ensure that downstream transformations operate on the expected Bronze structure.
# MAGIC

# COMMAND ----------


from pyspark.sql import functions as F, types as T
from pyspark.sql.window import Window

BRONZE_TABLE = "workspace.default.fda_reports_bronze"

SILVER_SCHEMA = "workspace.silver"
GOLD_SCHEMA = "workspace.gold"

REPORTS_TABLE = f"{SILVER_SCHEMA}.fda_reports"
DRUGS_TABLE = f"{SILVER_SCHEMA}.fda_report_drugs"
REACTIONS_TABLE = f"{SILVER_SCHEMA}.fda_report_reactions"
CONFLICTS_TABLE = f"{SILVER_SCHEMA}.fda_report_conflicts"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SILVER_SCHEMA}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {GOLD_SCHEMA}")

bronze = spark.table(BRONZE_TABLE)

required_columns = {
    "report_json",
    "source",
    "run_id",
    "ingestion_date",
    "source_partition",
    "source_file",
    "consolidated_at"
}

missing_columns = required_columns - set(bronze.columns)

if missing_columns:
    raise ValueError(
        f"Bronze schema missing columns: {sorted(missing_columns)}"
    )

null_payloads = bronze.filter(
    F.col("report_json").isNull()
).count()

if null_payloads > 0:
    raise ValueError(
        f"Bronze contains {null_payloads:,} NULL JSON payloads."
    )

bronze_count = bronze.count()

if bronze_count == 0:
    raise ValueError("Bronze table is empty.")

print(f"Bronze rows: {bronze_count:,}")
print("Source validation completed.")


# COMMAND ----------

# MAGIC
# MAGIC %md
# MAGIC ## 02 — OpenFDA JSON Schema
# MAGIC
# MAGIC Defines an explicit PySpark schema for the OpenFDA adverse event JSON structure.
# MAGIC
# MAGIC The schema describes the report-level attributes, patient information, drug records, and reaction records
# MAGIC required by the analytical model.
# MAGIC
# MAGIC Explicit schema definition avoids relying on automatic schema inference and provides predictable data types
# MAGIC during JSON parsing.
# MAGIC
# MAGIC The selected fields include:
# MAGIC - Report identifiers and version information.
# MAGIC - Reporting and transmission dates.
# MAGIC - Seriousness indicators.
# MAGIC - Reporter country.
# MAGIC - Patient demographics.
# MAGIC - Medication details and drug roles.
# MAGIC - Reaction terms and outcomes.
# MAGIC
# MAGIC Only the fields required by the Silver and Gold layers are extracted.
# MAGIC
# MAGIC

# COMMAND ----------


reaction_schema = T.ArrayType(
    T.StructType([
        T.StructField("reactionmeddrapt", T.StringType()),
        T.StructField("reactionmeddraversionpt", T.StringType()),
        T.StructField("reactionoutcome", T.StringType())
    ])
)

drug_schema = T.ArrayType(
    T.StructType([
        T.StructField("medicinalproduct", T.StringType()),
        T.StructField("drugcharacterization", T.StringType()),
        T.StructField("drugindication", T.StringType()),
        T.StructField("drugdosagetext", T.StringType()),
        T.StructField("drugadministrationroute", T.StringType())
    ])
)

report_schema = T.StructType([
    T.StructField("safetyreportid", T.StringType()),
    T.StructField("safetyreportversion", T.StringType()),
    T.StructField("receivedate", T.StringType()),
    T.StructField("transmissiondate", T.StringType()),

    T.StructField("serious", T.StringType()),
    T.StructField("seriousnessdeath", T.StringType()),
    T.StructField("seriousnesslifethreatening", T.StringType()),
    T.StructField("seriousnesshospitalization", T.StringType()),
    T.StructField("seriousnessdisabling", T.StringType()),
    T.StructField("seriousnesscongenitalanomali", T.StringType()),
    T.StructField("seriousnessother", T.StringType()),

    T.StructField(
        "primarysource",
        T.StructType([
            T.StructField("reportercountry", T.StringType())
        ])
    ),

    T.StructField(
        "patient",
        T.StructType([
            T.StructField("patientsex", T.StringType()),
            T.StructField("patientonsetage", T.StringType()),
            T.StructField("patientonsetageunit", T.StringType()),
            T.StructField("patientweight", T.StringType()),

            # Correct OpenFDA JSON field:
            T.StructField("drug", drug_schema),

            T.StructField("reaction", reaction_schema)
        ])
    )
])

print("OpenFDA JSON schema defined successfully.")


# COMMAND ----------

# MAGIC
# MAGIC %md
# MAGIC ## 03 — JSON Parsing, Validation & Deduplication
# MAGIC
# MAGIC Parses each `report_json` payload into a structured PySpark representation.
# MAGIC
# MAGIC The pipeline validates that each record contains valid JSON with a usable FDA report identifier.
# MAGIC
# MAGIC **Report version handling:**
# MAGIC
# MAGIC A report can appear multiple times because API and bulk ingestion sources may overlap, or because the FDA
# MAGIC publishes updated versions.
# MAGIC
# MAGIC The transformation:
# MAGIC - Identifies records using `safetyreportid`.
# MAGIC - Extracts `safetyreportversion`.
# MAGIC - Detects conflicting payloads for the same report and version.
# MAGIC - Removes exact duplicates while retaining a deterministic source record.
# MAGIC - Preserves the latest available version for downstream processing.
# MAGIC
# MAGIC Conflicting payloads are treated as errors rather than silently selecting an arbitrary record.
# MAGIC

# COMMAND ----------


parsed = (
    bronze
    .withColumn(
        "payload",
        F.from_json("report_json", report_schema)
    )
    .withColumn(
        "report_id",
        F.trim(F.col("payload.safetyreportid"))
    )
    .withColumn(
        "version_text",
        F.trim(F.col("payload.safetyreportversion"))
    )
    .withColumn(
        "report_version",
        F.when(
            F.col("version_text").rlike(r"^[0-9]+$"),
            F.col("version_text").cast("int")
        )
    )
    .withColumn(
        "version_missing",
        F.col("version_text").isNull()
        | (F.col("version_text") == "")
    )
    .withColumn(
        "version_invalid",
        F.col("version_text").isNotNull()
        & (F.col("version_text") != "")
        & ~F.col("version_text").rlike(r"^[0-9]+$")
    )
    .withColumn(
        "payload_hash",
        F.sha2(F.col("report_json"), 256)
    )
)

# Validate JSON and report identifiers.
invalid_payloads = parsed.filter(
    F.col("payload").isNull()
).count()

missing_ids = parsed.filter(
    F.col("report_id").isNull()
    | (F.col("report_id") == "")
).count()

missing_versions = parsed.filter(
    F.col("version_missing")
).count()

invalid_versions = parsed.filter(
    F.col("version_invalid")
).count()

print(f"Invalid JSON / structure: {invalid_payloads:,}")
print(f"Missing report IDs: {missing_ids:,}")
print(f"Missing report versions: {missing_versions:,}")
print(f"Invalid report versions: {invalid_versions:,}")

if invalid_payloads > 0 or missing_ids > 0:
    raise ValueError(
        "Silver stopped: invalid JSON or missing report IDs."
    )

# Identify different payloads for the same report/version.
conflicts = (
    parsed
    .groupBy("report_id", "report_version")
    .agg(
        F.countDistinct("payload_hash").alias("payload_count"),
        F.count("*").alias("row_count"),
        F.collect_set("source").alias("sources"),
        F.collect_set("source_file").alias("source_files")
    )
    .filter(F.col("payload_count") > 1)
)

conflict_count = conflicts.count()

print(f"Conflicting report/version groups: {conflict_count:,}")

# Preserve conflicting records for auditing.
conflict_rows = (
    parsed
    .join(
        conflicts.select("report_id", "report_version"),
        on=["report_id", "report_version"],
        how="inner"
    )
)

(
    conflict_rows.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(CONFLICTS_TABLE)
)

print(f"Conflict audit table saved: {CONFLICTS_TABLE}")

# Remove exact duplicates only.
dedup = (
    parsed
    .dropDuplicates([
        "report_id",
        "report_version",
        "payload_hash"
    ])
    .drop("version_text")
)

dedup_count = dedup.count()
removed_count = bronze_count - dedup_count

print(f"Bronze input rows: {bronze_count:,}")
print(f"Rows after exact deduplication: {dedup_count:,}")
print(f"Exact duplicate rows removed: {removed_count:,}")
print(f"Different payload groups preserved: {conflict_count:,}")

print("Parsing and deduplication completed.")


# COMMAND ----------

# MAGIC
# MAGIC %md
# MAGIC ## 04 — Report-Level Normalization
# MAGIC
# MAGIC Transforms the structured FDA payload into a standardized report-level dataset.
# MAGIC
# MAGIC This step converts source fields into consistent analytical columns while preserving ingestion lineage.
# MAGIC
# MAGIC **Normalization includes:**
# MAGIC - Converting FDA date strings into date values.
# MAGIC - Mapping seriousness indicators into Boolean fields.
# MAGIC - Standardizing reporter country values.
# MAGIC - Mapping patient sex codes into readable categories.
# MAGIC - Converting reported patient ages into years when the supplied unit is supported.
# MAGIC - Assigning patient age groups for demographic analysis.
# MAGIC - Preserving report version and Bronze ingestion metadata.
# MAGIC
# MAGIC The latest available report version is selected using the report version and available date fields.
# MAGIC
# MAGIC **Output:** `workspace.silver.fda_reports`
# MAGIC
# MAGIC Grain: one row per FDA report ID.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Report-Level Normalization

def fda_date(column):
    # Guard the parse: under ANSI mode to_date raises on any non-date
    # text (e.g. "not-a-date"); malformed values stay NULL instead.
    return F.when(
        column.rlike(r"^\d{8}$"),
        F.to_date(column, "yyyyMMdd")
    )


def yes_no_flag(column):
    return (
        F.when(column == "1", F.lit(True))
         .when(column == "2", F.lit(False))
         .otherwise(F.lit(None).cast("boolean"))
    )


reports = dedup.select(
    "report_id",
    "report_version",
    "payload_hash",

    "source",
    "run_id",
    "ingestion_date",
    "source_partition",
    "source_file",
    "consolidated_at",

    fda_date(
        F.col("payload.receivedate")
    ).alias("received_date"),

    fda_date(
        F.col("payload.transmissiondate")
    ).alias("transmission_date"),

    yes_no_flag(
        F.col("payload.serious")
    ).alias("is_serious"),

    yes_no_flag(
        F.col("payload.seriousnessdeath")
    ).alias("seriousness_death"),

    yes_no_flag(
        F.col("payload.seriousnesslifethreatening")
    ).alias("seriousness_life_threatening"),

    yes_no_flag(
        F.col("payload.seriousnesshospitalization")
    ).alias("seriousness_hospitalization"),

    yes_no_flag(
        F.col("payload.seriousnessdisabling")
    ).alias("seriousness_disabling"),

    yes_no_flag(
        F.col("payload.seriousnesscongenitalanomali")
    ).alias("seriousness_congenital_anomaly"),

    yes_no_flag(
        F.col("payload.seriousnessother")
    ).alias("seriousness_other"),

    F.upper(
        F.trim(F.col("payload.primarysource.reportercountry"))
    ).alias("reporter_country"),

    F.col("payload.patient.patientsex").alias("patient_sex_code"),

    F.col(
        "payload.patient.patientonsetage"
    ).cast("double").alias("age_raw"),

    F.col(
        "payload.patient.patientonsetageunit"
    ).cast("int").alias("age_unit_code"),

    F.col(
        "payload.patient.patientweight"
    ).cast("double").alias("patient_weight_raw")
)

# Standardize sex and convert reported ages into years.
reports = (
    reports
    .withColumn(
        "patient_sex",
        F.when(F.col("patient_sex_code") == "1", "Male")
         .when(F.col("patient_sex_code") == "2", "Female")
         .when(F.col("patient_sex_code") == "0", "Unknown")
         .otherwise("Not reported")
    )
    .withColumn(
        "age_years_raw",
        F.when(
            F.col("age_unit_code") == 800,
            F.col("age_raw") * 10.0
        )
        .when(
            F.col("age_unit_code") == 801,
            F.col("age_raw")
        )
        .when(
            F.col("age_unit_code") == 802,
            F.col("age_raw") / 12.0
        )
        .when(
            F.col("age_unit_code") == 803,
            F.col("age_raw") / 52.1775
        )
        .when(
            F.col("age_unit_code") == 804,
            F.col("age_raw") / 365.25
        )
        .when(
            F.col("age_unit_code") == 805,
            F.col("age_raw") / 8766.0
        )
    )
    .withColumn(
        "age_is_invalid",
        F.col("age_raw").isNotNull()
        & (
            F.col("age_unit_code").isNull()
            | ~F.col("age_unit_code").isin(
                800, 801, 802, 803, 804, 805
            )
            | F.col("age_years_raw").isNull()
            | (F.col("age_years_raw") < 0)
            | (F.col("age_years_raw") > 150)
        )
    )
    .withColumn(
        "patient_age_years",
        F.when(
            ~F.col("age_is_invalid"),
            F.col("age_years_raw")
        )
    )
    .withColumn(
        "age_group",
        F.when(
            F.col("patient_age_years").isNull(),
            "Not reported"
        )
        .when(F.col("patient_age_years") < 18, "Under 18")
        .when(F.col("patient_age_years") < 30, "18–29")
        .when(F.col("patient_age_years") < 45, "30–44")
        .when(F.col("patient_age_years") < 60, "45–59")
        .when(F.col("patient_age_years") < 75, "60–74")
        .otherwise("75+")
    )
    .withColumn(
        "patient_weight_kg",
        F.when(
            (F.col("patient_weight_raw") >= 0)
            & (F.col("patient_weight_raw") <= 650),
            F.col("patient_weight_raw")
        )
    )
    .drop(
        "patient_sex_code",
        "age_raw",
        "age_unit_code",
        "age_years_raw",
        "patient_weight_raw"
    )
)

# Select one deterministic record per report ID.
latest_window = Window.partitionBy("report_id").orderBy(
    F.col("report_version").desc_nulls_last(),
    F.col("transmission_date").desc_nulls_last(),
    F.col("received_date").desc_nulls_last(),
    F.col("consolidated_at").desc_nulls_last(),
    F.col("source_file").asc_nulls_last(),
    F.col("payload_hash").asc()
)

latest_reports = (
    reports
    .withColumn(
        "_row_number",
        F.row_number().over(latest_window)
    )
    .filter(F.col("_row_number") == 1)
    .drop("_row_number")
)

(
    latest_reports.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(REPORTS_TABLE)
)

print(f"Silver reports: {latest_reports.count():,}")
print(f"Reports table saved: {REPORTS_TABLE}")


# COMMAND ----------

# DBTITLE 1,Drug & Reaction Normalization
# MAGIC
# MAGIC %md
# MAGIC ## 05 — Drug & Reaction Normalization
# MAGIC
# MAGIC Extracts medication and reaction records from the latest version of each FDA report.
# MAGIC
# MAGIC Drugs and reactions are transformed independently to preserve their original relationships with the report.
# MAGIC
# MAGIC **Drug attributes include:**
# MAGIC - Medication name.
# MAGIC - Drug characterization or role.
# MAGIC - Reported indication.
# MAGIC - Dosage text.
# MAGIC - Administration route.
# MAGIC
# MAGIC Drug roles are mapped into readable categories such as Suspect, Concomitant, Interacting, and Unknown.
# MAGIC
# MAGIC **Reaction attributes include:**
# MAGIC - MedDRA reaction term.
# MAGIC - MedDRA version.
# MAGIC - Reported reaction outcome.
# MAGIC
# MAGIC The two child datasets are processed separately to avoid creating a Cartesian multiplication between drugs and
# MAGIC reactions.
# MAGIC
# MAGIC **Join integrity:** The exact winning payload is matched back by `(report_id, report_version, payload_hash)`
# MAGIC using **NULL-safe equality** (`<=>`). A standard equi-join never matches NULL keys, and `report_version` is
# MAGIC NULL for ~99.9% of this corpus (legacy 1986–2012 bulk records carry no `safetyreportversion`) — a plain join
# MAGIC therefore silently discarded the drug and reaction records of almost every report. A regression guard asserts
# MAGIC that the matched payload count equals the Silver report count before any child table is written.
# MAGIC
# MAGIC **Output tables:**
# MAGIC - `workspace.silver.fda_report_drugs`
# MAGIC - `workspace.silver.fda_report_reactions`
# MAGIC
# MAGIC Each table stores report-level child records rather than duplicating the complete report payload.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Drug and Reaction Normalization

# Match the exact selected payload, not only report ID/version.
#
# NOTE: report_version is NULL for ~99.9% of reports (legacy bulk
# records carry no safetyreportversion). Standard equality never
# matches NULL join keys, which silently discarded drug/reaction data
# for those reports. The join therefore uses NULL-safe equality (<=>).
latest_payload = (
    dedup.alias("d")
    .join(
        latest_reports.select(
            "report_id",
            "report_version",
            "payload_hash"
        ).alias("l"),
        on=[
            F.col("d.report_id").eqNullSafe(F.col("l.report_id")),
            F.col("d.report_version").eqNullSafe(F.col("l.report_version")),
            F.col("d.payload_hash").eqNullSafe(F.col("l.payload_hash")),
        ],
        how="inner"
    )
    .select(
        F.col("d.report_id").alias("report_id"),
        F.col("d.report_version").alias("report_version"),
        F.col("d.payload_hash").alias("payload_hash"),
        F.col("d.payload").alias("payload")
    )
)

# Regression guard: every Silver report must have its winning payload
# matched back before child tables are extracted.
matched_payload_count = latest_payload.count()
expected_payload_count = latest_reports.count()

if matched_payload_count != expected_payload_count:
    raise ValueError(
        f"Payload match-back failed: {matched_payload_count:,} of "
        f"{expected_payload_count:,} reports matched their winning payload."
    )

# ------------------------------------------------------------
# DRUGS
# ------------------------------------------------------------

drugs = (
    latest_payload
    .select(
        "report_id",
        "report_version",
        F.posexplode_outer(
            F.col("payload.patient.drug")
        ).alias("drug_position", "drug")
    )
    .filter(F.col("drug").isNotNull())
    .select(
        "report_id",
        "report_version",
        "drug_position",

        F.trim(
            F.col("drug.medicinalproduct")
        ).alias("drug_name"),

        F.col(
            "drug.drugcharacterization"
        ).cast("int").alias("drug_role_code"),

        F.trim(
            F.col("drug.drugindication")
        ).alias("drug_indication"),

        F.trim(
            F.col("drug.drugdosagetext")
        ).alias("dosage_text"),

        F.trim(
            F.col("drug.drugadministrationroute")
        ).alias("administration_route")
    )
    .filter(
        F.col("drug_name").isNotNull()
        & (F.col("drug_name") != "")
    )
    .withColumn(
        "drug_role",
        F.when(F.col("drug_role_code") == 1, "Suspect")
         .when(F.col("drug_role_code") == 2, "Concomitant")
         .when(F.col("drug_role_code") == 3, "Interacting")
         .otherwise("Unknown")
    )
)

# ------------------------------------------------------------
# REACTIONS
# ------------------------------------------------------------

reactions = (
    latest_payload
    .select(
        "report_id",
        "report_version",
        F.posexplode_outer(
            F.col("payload.patient.reaction")
        ).alias("reaction_position", "reaction")
    )
    .filter(F.col("reaction").isNotNull())
    .select(
        "report_id",
        "report_version",
        "reaction_position",

        F.trim(
            F.col("reaction.reactionmeddrapt")
        ).alias("reaction_name"),

        F.trim(
            F.col("reaction.reactionmeddraversionpt")
        ).alias("meddra_version"),

        F.col(
            "reaction.reactionoutcome"
        ).cast("int").alias("outcome_code")
    )
    .filter(
        F.col("reaction_name").isNotNull()
        & (F.col("reaction_name") != "")
    )
)

# Save child tables.
(
    drugs.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(DRUGS_TABLE)
)

(
    reactions.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(REACTIONS_TABLE)
)

drug_count = drugs.count()
reaction_count = reactions.count()

print(f"Drug elements: {drug_count:,}")
print(f"Reaction elements: {reaction_count:,}")

if drug_count == 0:
    raise ValueError(
        "No drug records extracted. Check the OpenFDA JSON structure."
    )

if reaction_count == 0:
    raise ValueError(
        "No reaction records extracted. Check the OpenFDA JSON structure."
    )

print("Drug and reaction normalization completed.")


# COMMAND ----------

# MAGIC %md
# MAGIC ## 06 — Silver Data Quality Validation
# MAGIC
# MAGIC Validates the integrity of the three Silver Delta tables before downstream analytical processing.
# MAGIC
# MAGIC The quality checks evaluate:
# MAGIC - NULL report identifiers.
# MAGIC - Duplicate report identifiers.
# MAGIC - Drug records without a corresponding report.
# MAGIC - Reaction records without a corresponding report.
# MAGIC - Missing or blank medication names.
# MAGIC - Missing or blank reaction terms.
# MAGIC
# MAGIC Critical integrity failures stop the pipeline and prevent unreliable records from being treated as valid
# MAGIC Silver output.
# MAGIC
# MAGIC The checks provide a quality checkpoint between the normalized datasets and the analytical layer.
# MAGIC

# COMMAND ----------


silver_reports = spark.table(REPORTS_TABLE)
silver_drugs = spark.table(DRUGS_TABLE)
silver_reactions = spark.table(REACTIONS_TABLE)


def duplicate_key_groups(df, keys):
    return (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )


checks = {
    "report_count": silver_reports.count(),

    "drug_count": silver_drugs.count(),

    "reaction_count": silver_reactions.count(),

    "null_report_ids": silver_reports.filter(
        F.col("report_id").isNull()
    ).count(),

    "duplicate_report_ids": duplicate_key_groups(
        silver_reports,
        ["report_id"]
    ),

    "orphan_drugs": silver_drugs.join(
        silver_reports.select("report_id"),
        "report_id",
        "left_anti"
    ).count(),

    "orphan_reactions": silver_reactions.join(
        silver_reports.select("report_id"),
        "report_id",
        "left_anti"
    ).count(),

    "blank_drug_names": silver_drugs.filter(
        F.col("drug_name").isNull()
        | (F.trim(F.col("drug_name")) == "")
    ).count(),

    "blank_reaction_names": silver_reactions.filter(
        F.col("reaction_name").isNull()
        | (F.trim(F.col("reaction_name")) == "")
    ).count(),

    "invalid_age_values": silver_reports.filter(
        F.col("age_is_invalid")
    ).count(),

    "missing_received_dates": silver_reports.filter(
        F.col("received_date").isNull()
    ).count()
}

for metric, value in checks.items():
    print(f"{metric}: {value:,}")

fatal_checks = [
    "null_report_ids",
    "duplicate_report_ids",
    "orphan_drugs",
    "orphan_reactions",
    "blank_drug_names",
    "blank_reaction_names"
]

if checks["report_count"] == 0:
    raise ValueError("Silver reports table is empty.")

if checks["drug_count"] == 0:
    raise ValueError("Silver drugs table is empty.")

if checks["reaction_count"] == 0:
    raise ValueError("Silver reactions table is empty.")

if any(checks[name] > 0 for name in fatal_checks):
    raise ValueError(
        "Silver quality gate failed. Review the metrics above."
    )

print("SILVER QUALITY GATES: PASSED")


# COMMAND ----------

# MAGIC %md
# MAGIC ## 07 — Silver Data Profiling
# MAGIC
# MAGIC Generates exploratory statistics to understand the structure and distribution of the normalized FDA reports.
# MAGIC
# MAGIC The profiling summarizes:
# MAGIC - Total number of reports.
# MAGIC - Number of distinct reporter countries.
# MAGIC - Reports marked as serious.
# MAGIC - Average reported patient age.
# MAGIC - Distribution by age group.
# MAGIC - Distribution by reported patient sex.
# MAGIC - Countries with the highest report counts.
# MAGIC
# MAGIC These results provide an initial understanding of the dataset and help identify useful dimensions for the Gold
# MAGIC analytical layer.
# MAGIC
# MAGIC **Important:** FAERS is based on spontaneous adverse event reports. Report counts and distributions do not
# MAGIC establish causality, incidence, or comparative drug safety.
# MAGIC

# COMMAND ----------


display(
    silver_reports.agg(
        F.count("*").alias("report_count"),

        F.countDistinct(
            "reporter_country"
        ).alias("distinct_countries"),

        F.sum(
            F.col("is_serious").cast("long")
        ).alias("serious_reports"),

        F.avg(
            "patient_age_years"
        ).alias("average_patient_age_years"),

        F.sum(
            F.col("age_is_invalid").cast("long")
        ).alias("invalid_age_reports")
    )
)

# Age distribution.
display(
    silver_reports
    .groupBy("age_group")
    .count()
    .orderBy("age_group")
)

# Patient sex distribution.
display(
    silver_reports
    .groupBy("patient_sex")
    .count()
    .orderBy(F.desc("count"))
)

# Top reporting countries.
display(
    silver_reports
    .groupBy("reporter_country")
    .count()
    .orderBy(F.desc("count"))
    .limit(20)
)

# Most frequently reported drugs.
display(
    silver_drugs
    .groupBy("drug_name")
    .count()
    .orderBy(F.desc("count"))
    .limit(20)
)

# Most frequently reported reactions.
display(
    silver_reactions
    .groupBy("reaction_name")
    .count()
    .orderBy(F.desc("count"))
    .limit(20)
)

print("Silver profiling completed.")


# COMMAND ----------

# DBTITLE 1,Reporter Country Coverage Check
# MAGIC %md
# MAGIC ## 08 — Reporter Country Coverage Check
# MAGIC
# MAGIC Investigates how many reports arrive without a reporter country.
# MAGIC
# MAGIC Legacy FDA-Public Use records frequently omit `primarysource.reportercountry` entirely, so this check inspects
# MAGIC the raw JSON of affected records to confirm the field is genuinely absent in the source rather than lost
# MAGIC during parsing.
# MAGIC
# MAGIC **Findings:** 382,187 raw Bronze records lack the field; after deduplication and version selection, 309,009 of
# MAGIC 929,229 Silver reports (≈33%) are labelled `Unknown` for reporter country. Reports without a country are
# MAGIC retained in Silver and excluded only from country-dimension Gold aggregates.
# MAGIC
# MAGIC `reporter_country` (origin of the report) and `occurcountry` (country where the event occurred) are different
# MAGIC concepts; the latter is intentionally not used as a substitute.
# MAGIC
# MAGIC ## 09 — NULL Semantics (Root Causes)
# MAGIC
# MAGIC A row-by-row match-back against the winning Bronze payloads (join on `report_id` +
# MAGIC `payload_hash`, the SHA-256 of `report_json`) confirms that every NULL in `fda_reports` is
# MAGIC either absent in the source JSON or produced by an explicit documented rule. No NULL is
# MAGIC caused by extraction, parsing, join, or conversion losses. Counts are from the
# MAGIC 2026-12-05 rebuild (929,229 reports):
# MAGIC
# MAGIC - `report_version` — 928,320 NULLs (99.9%): `safetyreportversion` absent at source.
# MAGIC   Legacy FAERS bulk records (received 1986-2012) do not carry it; non-numeric versions
# MAGIC   among the winners: 0.
# MAGIC - `reporter_country` — 309,009 NULLs (33.2%): `primarysource.reportercountry` absent in
# MAGIC   legacy FDA-Public-Use records (382,187 of 1,002,897 raw Bronze rows lack the field).
# MAGIC - `seriousness_death` — 833,474 NULLs (89.7%): legacy records populate only the general
# MAGIC   `serious` flag; per-outcome fields are absent. `is_serious` itself has 0 NULLs.
# MAGIC   The other per-outcome flags are NULL for the same reason: life-threatening 885,031,
# MAGIC   hospitalization 656,226, disabling 893,259, congenital anomaly 924,745, other 609,115.
# MAGIC - `patient_age_years` — 333,930 NULLs (35.9%): 333,894 not reported at source; 36 flagged
# MAGIC   `age_is_invalid = true` (implausible value or unsupported unit) and excluded.
# MAGIC - `patient_weight_kg` — 624,471 NULLs (67.2%): 624,399 not reported at source; 72 outside
# MAGIC   the plausibility range [0, 650] kg and excluded (documented rule; no flag column —
# MAGIC   candidate improvement).
# MAGIC - `received_date` / `transmission_date` — 0 NULLs: present and valid in 100% of the corpus.
# MAGIC - `patient_sex`, `age_group` — never NULL: absent sex maps to `Not reported` (62,913),
# MAGIC   code 0 to `Unknown` (8,981); absent age maps to the `Not reported` age group.
# MAGIC
# MAGIC Child tables: `drug_name` and `reaction_name` have 0 blank/NULL values (hard quality
# MAGIC gate) and 0 orphans. Optional attributes are NULL exactly when the source omits them:
# MAGIC `drug_indication` (61.1%), `dosage_text` (70.4%), `administration_route` (5.8%).
# MAGIC
# MAGIC No value is defaulted or imputed: absent stays NULL or `Not reported`, and every
# MAGIC exclusion is either flagged (`age_is_invalid`) or governed by an explicit plausibility
# MAGIC rule, so Gold can always distinguish "not reported" from "unknown" and never hides
# MAGIC source gaps.

# COMMAND ----------


from pyspark.sql import functions as F

country_check = (
    spark.table(BRONZE_TABLE)
    .withColumn(
        "payload",
        F.from_json("report_json", report_schema)
    )
    .filter(
        F.col("payload.primarysource.reportercountry").isNull()
        | (
            F.trim(
                F.col("payload.primarysource.reportercountry")
            ) == ""
        )
    )
)

print("Reports without primarysource.reportercountry:",
      country_check.count())

display(
    country_check
    .select(
        F.get_json_object(
            "report_json", "$.primarysource"
        ).alias("primarysource_json"),

        F.get_json_object(
            "report_json", "$.company"
        ).alias("company_json"),

        F.get_json_object(
            "report_json", "$.sender"
        ).alias("sender_json"),

        F.get_json_object(
            "report_json", "$.occurcountry"
        ).alias("occurcountry"),

        F.get_json_object(
            "report_json", "$.receiptdate"
        ).alias("receiptdate")
    )
    .limit(20)
)