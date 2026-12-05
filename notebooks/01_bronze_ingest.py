# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Bronze Layer — Raw Data Ingestion
# MAGIC
# MAGIC This notebook builds the Bronze layer of the OpenFDA Adverse Event Data Engineering pipeline.
# MAGIC
# MAGIC It collects raw adverse event reports from the OpenFDA API and historical Bulk files, validates the ingested
# MAGIC data, and consolidates both sources into a unified Bronze dataset.
# MAGIC
# MAGIC **Pipeline:** API + Bulk → Validation → Consolidation → Bronze

# COMMAND ----------

# DBTITLE 1,Overview
# MAGIC %md
# MAGIC ## 01. Project Overview
# MAGIC
# MAGIC Raw ingestion of drug adverse event reports from the openFDA API and bulk data files.
# MAGIC
# MAGIC The data is stored in JSON format before being consolidated into a Delta table.
# MAGIC
# MAGIC **Sources**
# MAGIC - openFDA Drug Event API
# MAGIC - openFDA Bulk Data
# MAGIC
# MAGIC **Storage**
# MAGIC - API files: `bronze/`
# MAGIC - Bulk files: `bronze_bulk/raw/`
# MAGIC - Consolidated table: `workspace.default.fda_reports_bronze`
# MAGIC
# MAGIC Each API execution uses a separate run ID to keep ingestion runs independent.
# MAGIC
# MAGIC **Pipeline position:** This notebook is the entry point of the medallion pipeline. `02_silver_transform`
# MAGIC consumes the consolidated Bronze table `workspace.default.fda_reports_bronze` produced by section 09;
# MAGIC `03_gold_aggregate` builds analytical aggregates on top of Silver. Re-running sections 03–07 re-downloads
# MAGIC data; sections 08–10 can validate and re-consolidate existing downloads.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 02. Pipeline Configuration
# MAGIC
# MAGIC Define the shared configuration used throughout the ingestion pipeline, including API settings, storage paths,
# MAGIC ingestion targets, and execution identifiers.
# MAGIC
# MAGIC All pipeline stages use these centralized settings to ensure consistency.

# COMMAND ----------

# DBTITLE 1,Pipeline Configuration
# ============================================================
# 02. PIPELINE CONFIGURATION
# OpenFDA Adverse Event Data Engineering Pipeline
# ============================================================

import uuid
from datetime import datetime, timezone


# ------------------------------------------------------------
# 1. API CONFIGURATION
# ------------------------------------------------------------

API_URL = "https://api.fda.gov/drug/event.json"

# API keys are optional; unauthenticated openFDA requests have a lower rate limit.
# A missing secret must not prevent the documented no-key fallback.
try:
    API_KEY = dbutils.secrets.get(
        scope="fda-secrets",
        key="openfda-api-key"
    )
except Exception:
    API_KEY = None

API_TARGET_RECORDS = 100_000
API_PAGE_SIZE = 1_000
API_MAX_PAGES = API_TARGET_RECORDS // API_PAGE_SIZE

API_REQUEST_DELAY = 0.25
API_REQUEST_TIMEOUT = 120


# ------------------------------------------------------------
# 2. BULK CONFIGURATION
# ------------------------------------------------------------

BULK_TARGET_RECORDS = 900_000


# ------------------------------------------------------------
# 3. EXECUTION METADATA
# ------------------------------------------------------------

EXECUTION_TIMESTAMP = datetime.now(timezone.utc)

INGESTION_DATE = EXECUTION_TIMESTAMP.strftime("%Y-%m-%d")

RUN_ID = (
    EXECUTION_TIMESTAMP.strftime("%Y%m%dT%H%M%S")
    + "_"
    + uuid.uuid4().hex[:8]
)


# ------------------------------------------------------------
# 4. STORAGE PATHS
# ------------------------------------------------------------

BASE_PATH = "/Volumes/workspace/default/fda_data"

CONTROL_PATH = f"{BASE_PATH}/control"

BRONZE_PATH = f"{BASE_PATH}/bronze"
API_RAW_PATH = f"{BRONZE_PATH}/api"
BULK_RAW_PATH = f"{BASE_PATH}/bronze_bulk/raw"

BULK_MANIFEST_PATH = f"{CONTROL_PATH}/bulk_manifest_metadata"
BULK_SELECTION_PATH = f"{CONTROL_PATH}/bulk_selection"

API_RUN_PATH = (
    f"{API_RAW_PATH}/"
    f"ingestion_date={INGESTION_DATE}/"
    f"run_id={RUN_ID}"
)

BRONZE_DELTA_PATH = f"{BRONZE_PATH}/fda_reports_delta"

BRONZE_TABLE = "workspace.default.fda_reports_bronze"


# ------------------------------------------------------------
# 5. CONFIGURATION VALIDATION
# ------------------------------------------------------------

assert API_TARGET_RECORDS > 0, "API target must be positive."
assert API_PAGE_SIZE > 0, "API page size must be positive."
assert API_TARGET_RECORDS % API_PAGE_SIZE == 0, (
    "API target must be divisible by API page size."
)
assert BULK_TARGET_RECORDS > 0, "Bulk target must be positive."


# ------------------------------------------------------------
# 6. CONFIGURATION SUMMARY
# ------------------------------------------------------------

print("=" * 65)
print("OPENFDA BRONZE PIPELINE")
print("=" * 65)

print(f"Ingestion date:       {INGESTION_DATE}")
print(f"Run ID:               {RUN_ID}")
print("-" * 65)
print(f"API target:           {API_TARGET_RECORDS:,} records")
print(f"API page size:        {API_PAGE_SIZE:,}")
print(f"API maximum pages:    {API_MAX_PAGES}")
print(f"Bulk target:          {BULK_TARGET_RECORDS:,} records")
print("-" * 65)
print(f"API output:           {API_RUN_PATH}")
print(f"Bulk output:          {BULK_RAW_PATH}")
print(f"Manifest:             {BULK_MANIFEST_PATH}")
print(f"Selection:            {BULK_SELECTION_PATH}")
print(f"Bronze Delta:         {BRONZE_DELTA_PATH}")
print(f"Bronze table:         {BRONZE_TABLE}")
print("=" * 65)
print("Configuration validated successfully.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 03. API Data Ingestion
# MAGIC
# MAGIC Retrieve adverse event reports from the OpenFDA API using paginated requests.
# MAGIC
# MAGIC Store the raw API responses in the Bronze storage layer, preserving the original JSON structure and ingestion
# MAGIC metadata.

# COMMAND ----------

# DBTITLE 1,API Data Ingestion

# 03. API DATA INGESTION

import json
import re
import time
import requests

from urllib.parse import urljoin, urlparse, parse_qsl, urlencode, urlunparse
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

session = requests.Session()

retry = Retry(
    total=5,
    backoff_factor=2,
    status_forcelist=[429, 500, 502, 503, 504],
    allowed_methods=["GET"],
    respect_retry_after_header=True
)

session.mount("https://", HTTPAdapter(max_retries=retry))
session.headers.update({
    "User-Agent": "OpenFDA-DataEngineering-Pipeline/1.0"
})

dbutils.fs.mkdirs(API_RUN_PATH)

CHECKPOINT_PATH = f"{API_RUN_PATH}/checkpoint.json"
METADATA_PATH = f"{API_RUN_PATH}/ingestion_metadata.json"


def save_json(path, data):
    dbutils.fs.put(
        path,
        json.dumps(data, indent=2, ensure_ascii=False),
        overwrite=True
    )


def clean_url(url):
    parsed = urlparse(url)
    query = [
        (key, value)
        for key, value in parse_qsl(parsed.query, keep_blank_values=True)
        if key.lower() != "api_key"
    ]

    return urlunparse((
        parsed.scheme,
        parsed.netloc,
        parsed.path,
        parsed.params,
        urlencode(query),
        parsed.fragment
    ))


def reset_old_ingestion():
    for item in dbutils.fs.ls(API_RUN_PATH):
        if (
            re.fullmatch(r"page_\d{5}\.json", item.name)
            or item.name in ("checkpoint.json", "ingestion_metadata.json")
        ):
            dbutils.fs.rm(item.path, True)


def load_checkpoint():
    try:
        checkpoint = json.loads(dbutils.fs.head(CHECKPOINT_PATH))

        if checkpoint.get("run_id") != RUN_ID:
            raise ValueError("Checkpoint RUN_ID mismatch.")

        if checkpoint.get("target_records") != API_TARGET_RECORDS:
            raise ValueError("Checkpoint target mismatch.")

        if (
            checkpoint.get("version") != 3
            or (
                not checkpoint.get("next_url")
                and checkpoint.get("status") != "SUCCESS"
            )
        ):
            print("Resetting incompatible API checkpoint.")
            reset_old_ingestion()
            checkpoint = None

    except Exception as error:
        if isinstance(error, ValueError):
            raise
        checkpoint = None

    if checkpoint is None:
        checkpoint = {
            "version": 3,
            "run_id": RUN_ID,
            "ingestion_date": INGESTION_DATE,
            "target_records": API_TARGET_RECORDS,
            "pages_downloaded": 0,
            "records_downloaded": 0,
            "next_url": None,
            "status": "INITIALIZED"
        }

    return checkpoint


def ingest_api_data():
    checkpoint = load_checkpoint()

    if checkpoint["status"] == "SUCCESS":
        print("API ingestion already completed.")
        return checkpoint

    pages = checkpoint["pages_downloaded"]
    records = checkpoint["records_downloaded"]
    next_url = checkpoint["next_url"]

    start_time = time.time()

    print(f"Starting API ingestion | Target: {API_TARGET_RECORDS:,}")
    print(f"Previously downloaded: {records:,}")

    try:
        while records < API_TARGET_RECORDS:

            if next_url:
                response = session.get(
                    next_url,
                    params={"api_key": API_KEY},
                    timeout=API_REQUEST_TIMEOUT
                )
            else:
                response = session.get(
                    API_URL,
                    params={
                        "api_key": API_KEY,
                        "search": "safetyreportid:*",
                        "limit": API_PAGE_SIZE,
                        "sort": "receivedate:asc"
                    },
                    timeout=API_REQUEST_TIMEOUT
                )

            response.raise_for_status()
            payload = response.json()
            results = payload.get("results")

            if not isinstance(results, list) or not results:
                raise RuntimeError("OpenFDA returned no valid results.")

            remaining = API_TARGET_RECORDS - records
            results = results[:remaining]

            page_number = pages + 1
            output_file = f"{API_RUN_PATH}/page_{page_number:05d}.json"

            with open(output_file, "w", encoding="utf-8") as file:
                json.dump(
                    {
                        "meta": payload.get("meta", {}),
                        "results": results
                    },
                    file,
                    ensure_ascii=False,
                    separators=(",", ":")
                )

            pages += 1
            records += len(results)

            next_link = response.links.get("next", {}).get("url")
            next_url = (
                clean_url(urljoin(response.url, next_link))
                if next_link else None
            )

            status = (
                "SUCCESS" if records >= API_TARGET_RECORDS
                else "IN_PROGRESS" if next_url
                else "INCOMPLETE"
            )

            checkpoint = {
                "version": 3,
                "run_id": RUN_ID,
                "ingestion_date": INGESTION_DATE,
                "target_records": API_TARGET_RECORDS,
                "pages_downloaded": pages,
                "records_downloaded": records,
                "next_url": next_url,
                "status": status
            }

            save_json(CHECKPOINT_PATH, checkpoint)
            save_json(METADATA_PATH, checkpoint)

            print(
                f"Page {pages:03d} | "
                f"Records: {len(results):,} | "
                f"Total: {records:,} | {status}"
            )

            if status == "INCOMPLETE":
                raise RuntimeError(
                    "Pagination ended before reaching the target."
                )

            if status == "SUCCESS":
                break

            time.sleep(API_REQUEST_DELAY)

        checkpoint["duration_seconds"] = round(
            time.time() - start_time, 2
        )
        checkpoint["output_path"] = API_RUN_PATH

        save_json(CHECKPOINT_PATH, checkpoint)
        save_json(METADATA_PATH, checkpoint)

        print("\nAPI INGESTION COMPLETED")
        print(json.dumps(checkpoint, indent=2))

        return checkpoint

    except Exception as error:
        # requests error messages embed the request URL, which carries
        # the API key as a query parameter — redact it before persisting
        # or re-raising so no secret lands in checkpoints or logs.
        message = str(error)
        if API_KEY:
            message = message.replace(API_KEY, "***REDACTED***")

        checkpoint.update({
            "status": "FAILED",
            "error": message
        })

        save_json(CHECKPOINT_PATH, checkpoint)
        save_json(METADATA_PATH, checkpoint)
        raise RuntimeError(message) from None


api_ingestion_result = ingest_api_data()


# COMMAND ----------

# MAGIC %md
# MAGIC ## 04. API Ingestion Validation
# MAGIC
# MAGIC Validate the API ingestion by checking downloaded files, record counts, and execution metadata.
# MAGIC
# MAGIC Confirm that the ingestion completed successfully and that the expected data was stored.

# COMMAND ----------

# DBTITLE 1,API Ingestion Validation
# 04. API INGESTION VALIDATION

import json
from pathlib import Path

# Load metadata
with open(f"{API_RUN_PATH}/checkpoint.json", encoding="utf-8") as f:
    checkpoint = json.load(f)

with open(f"{API_RUN_PATH}/ingestion_metadata.json", encoding="utf-8") as f:
    metadata = json.load(f)

# Validate ingestion status
assert checkpoint["run_id"] == RUN_ID
assert metadata["run_id"] == RUN_ID
assert checkpoint["status"] == "SUCCESS", checkpoint["status"]
assert checkpoint["records_downloaded"] == API_TARGET_RECORDS

# Validate JSON pages
page_files = sorted(Path(API_RUN_PATH).glob("page_*.json"))

assert len(page_files) == checkpoint["pages_downloaded"]

total_records = 0

for i, file_path in enumerate(page_files, start=1):
    assert file_path.name == f"page_{i:05d}.json"

    with open(file_path, encoding="utf-8") as f:
        payload = json.load(f)

    results = payload.get("results")
    assert isinstance(results, list) and results

    total_records += len(results)

# Final checks
assert total_records == API_TARGET_RECORDS
assert total_records == checkpoint["records_downloaded"]

# Validation summary
validation_result = {
    "run_id": RUN_ID,
    "status": "PASSED",
    "files_validated": len(page_files),
    "records_validated": total_records,
    "output_path": API_RUN_PATH
}

print("API INGESTION VALIDATION: PASSED")
print(json.dumps(validation_result, indent=2))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 05. Bulk Manifest Creation
# MAGIC
# MAGIC Retrieve the official OpenFDA Bulk download index and build a structured manifest of available historical data
# MAGIC partitions.
# MAGIC
# MAGIC Capture partition metadata, including download URLs, record counts, and file sizes.

# COMMAND ----------

# DBTITLE 1,Bulk Manifest Creation
# 05. BULK MANIFEST CREATION

import requests
from datetime import datetime, timezone
from urllib.parse import urlparse
from pyspark.sql.types import (
    StructType, StructField, IntegerType, StringType,
    DoubleType, TimestampType
)

# Retrieve official OpenFDA manifest
response = requests.get(
    "https://api.fda.gov/download.json",
    timeout=120
)
response.raise_for_status()

event = response.json()["results"]["drug"]["event"]
partitions = event["partitions"]
export_date = event["export_date"]
total_records = int(event["total_records"])

assert partitions, "No Bulk partitions found."

# Build manifest
rows = []
seen_urls = set()

for i, p in enumerate(partitions, start=1):
    url = p["file"]
    parsed = urlparse(url)

    if parsed.scheme != "https" or parsed.netloc != "download.open.fda.gov":
        raise ValueError(f"Invalid partition URL: {url}")

    if url in seen_urls:
        raise ValueError(f"Duplicate URL: {url}")

    seen_urls.add(url)

    rows.append((
        i,
        url.rsplit("/", 1)[-1],
        p.get("display_name", ""),
        url,
        int(p["records"]),
        float(p["size_mb"]),
        export_date,
        "drug/event",
        RUN_ID,
        datetime.now(timezone.utc)
    ))

# Create DataFrame
schema = StructType([
    StructField("partition_number", IntegerType(), False),
    StructField("partition_id", StringType(), False),
    StructField("display_name", StringType(), True),
    StructField("file_url", StringType(), False),
    StructField("records", IntegerType(), False),
    StructField("size_mb", DoubleType(), False),
    StructField("export_date", StringType(), False),
    StructField("source_endpoint", StringType(), False),
    StructField("run_id", StringType(), False),
    StructField("retrieved_at", TimestampType(), False)
])

manifest_df = spark.createDataFrame(rows, schema)

# Validate and save
assert manifest_df.count() == len(partitions)

partition_records = manifest_df.agg({"records": "sum"}).first()[0]
assert partition_records == total_records, "Manifest record count mismatch."

(
    manifest_df.write
    .format("delta")
    .mode("overwrite")
    .save(BULK_MANIFEST_PATH)
)

# Verify saved manifest
saved_manifest_df = spark.read.format("delta").load(BULK_MANIFEST_PATH)

assert saved_manifest_df.count() == len(partitions)

print("BULK MANIFEST CREATION: SUCCESS")
print(f"Export date: {export_date}")
print(f"Partitions: {len(partitions):,}")
print(f"Total records: {total_records:,}")
print(f"Compressed size: {sum(float(p['size_mb']) for p in partitions):,.2f} MB")
print(f"Location: {BULK_MANIFEST_PATH}")

display(saved_manifest_df.orderBy("partition_number").limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 06. Bulk Partition Selection
# MAGIC
# MAGIC Select historical Bulk partitions based on the configured record target.
# MAGIC
# MAGIC Prioritize older partitions and calculate the expected total volume before downloading.

# COMMAND ----------

# DBTITLE 1,Bulk Partition Selection
# 06. BULK PARTITION SELECTION

import re
from pyspark.sql import functions as F

manifest_df = spark.read.format("delta").load(BULK_MANIFEST_PATH)
rows = manifest_df.collect()

if not rows:
    raise ValueError("Bulk manifest is empty.")

partitions = []

for row in rows:
    url = row["file_url"]
    match = re.search(r"/(20\d{2})q([1-4])/", url)
    part_match = re.search(r"-(\d+)-of-\d+\.json\.zip$", url)

    if not part_match or not row["records"] or row["records"] <= 0:
        raise ValueError(f"Invalid partition metadata: {url}")

    if not match and "/all_other/" not in url:
        raise ValueError(f"Unknown partition format: {url}")

    year = int(match.group(1)) if match else 9999
    quarter = int(match.group(2)) if match else 9
    part = int(part_match.group(1))

    partitions.append((year, quarter, part, row))

partitions.sort(key=lambda x: (x[0], x[1], x[2], x[3]["file_url"]))

selected_rows = []
cumulative = 0

for _, _, _, row in partitions:
    if cumulative >= BULK_TARGET_RECORDS:
        break

    cumulative += row["records"]
    selected_rows.append(row.asDict())

if cumulative < BULK_TARGET_RECORDS:
    raise ValueError("Available partitions do not meet the configured target.")

# Assign a deterministic selection order and cumulative record counts.
ordered_rows = []
cumulative = 0

for index, item in enumerate(selected_rows, start=1):
    cumulative += item["records"]
    item["selection_order"] = index
    item["cumulative_records"] = cumulative
    item["run_id"] = RUN_ID
    item["selection_target"] = BULK_TARGET_RECORDS
    ordered_rows.append(item)

selected_df = spark.createDataFrame(ordered_rows)

selected_count = len(ordered_rows)
selected_records = cumulative
selected_size_mb = sum(float(row["size_mb"] or 0) for row in ordered_rows)

# Remove the previous Delta dataset to avoid schema conflicts
if any(x.name == "bulk_selection" for x in dbutils.fs.ls(CONTROL_PATH)):
    dbutils.fs.rm(BULK_SELECTION_PATH, True)

selected_df.write.format("delta").mode("overwrite").save(BULK_SELECTION_PATH)

saved_df = spark.read.format("delta").load(BULK_SELECTION_PATH)
saved = saved_df.agg(
    F.count("*").alias("partitions"),
    F.sum("records").alias("records")
).first()

if saved["partitions"] != selected_count or saved["records"] != selected_records:
    raise RuntimeError("Saved selection validation failed.")

print("BULK PARTITION SELECTION: SUCCESS")
print(f"Available partitions: {len(rows):,}")
print(f"Selected partitions: {selected_count:,}")
print(f"Target records: {BULK_TARGET_RECORDS:,}")
print(f"Selected records: {selected_records:,}")
print(f"Additional records: {selected_records - BULK_TARGET_RECORDS:,}")
print(f"Compressed size: {selected_size_mb:,.2f} MB")
print(f"Selection path: {BULK_SELECTION_PATH}")

display(
    saved_df.select(
        "selection_order", "display_name", "file_url",
        "records", "size_mb", "cumulative_records"
    ).orderBy("selection_order")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 07. Bulk Data Ingestion
# MAGIC
# MAGIC Download the selected Bulk partitions and extract their raw JSON files into Bronze storage.
# MAGIC
# MAGIC Validate archive integrity and track the ingestion status of each partition.

# COMMAND ----------

# DBTITLE 1,Bulk Data Ingestion
# 07. BULK DATA INGESTION

import os
import json
import time
import shutil
import zipfile
import tempfile
import requests

from urllib.parse import urlparse
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

session = requests.Session()
retry = Retry(
    total=5,
    backoff_factor=2,
    status_forcelist=[429, 500, 502, 503, 504],
    allowed_methods=["GET"],
    respect_retry_after_header=True
)
session.mount("https://", HTTPAdapter(max_retries=retry))
session.headers.update({
    "User-Agent": "OpenFDA-DataEngineering-Pipeline/1.0"
})

selection_df = (
    spark.read.format("delta").load(BULK_SELECTION_PATH)
    .orderBy("selection_order")
)
selected_partitions = selection_df.collect()

if not selected_partitions:
    raise ValueError("Bulk partition selection is empty.")

os.makedirs(BULK_RAW_PATH, exist_ok=True)


def download_partition(partition):
    file_url = partition["file_url"]
    partition_id = partition["partition_id"]
    expected_records = int(partition["records"])

    parsed = urlparse(file_url)

    if parsed.netloc != "download.open.fda.gov":
        raise ValueError(f"Invalid URL: {file_url}")

    folder_name = (
        f"{parsed.path.split('/')[-2]}__"
        f"{partition_id.removesuffix('.zip')}"
    )

    output_dir = os.path.join(BULK_RAW_PATH, folder_name)
    marker_path = os.path.join(output_dir, "_SUCCESS.json")

    if os.path.exists(marker_path):
        with open(marker_path, encoding="utf-8") as f:
            marker = json.load(f)

        if (
            marker.get("run_id") == RUN_ID
            and marker.get("expected_records") == expected_records
        ):
            return {
                "partition_id": folder_name,
                "status": "SKIPPED",
                "extracted_file_count": marker["extracted_file_count"]
            }

    os.makedirs(output_dir, exist_ok=True)

    for name in os.listdir(output_dir):
        path = os.path.join(output_dir, name)
        if os.path.isfile(path):
            os.remove(path)

    with tempfile.TemporaryDirectory(prefix="openfda_bulk_") as temp_dir:
        zip_path = os.path.join(temp_dir, "partition.zip")

        with session.get(
            file_url,
            stream=True,
            timeout=(30, 300)
        ) as response:
            response.raise_for_status()

            with open(zip_path, "wb") as f:
                for chunk in response.iter_content(
                    chunk_size=8 * 1024 * 1024
                ):
                    if chunk:
                        f.write(chunk)

        extracted_names = []

        with zipfile.ZipFile(zip_path) as archive:
            corrupted = archive.testzip()

            if corrupted:
                raise RuntimeError(
                    f"Corrupted ZIP member: {corrupted}"
                )

            members = [
                m for m in archive.infolist()
                if not m.is_dir()
                and m.filename.lower().endswith(".json")
            ]

            if not members:
                raise RuntimeError("ZIP contains no JSON files.")

            for i, member in enumerate(members, start=1):
                filename = f"part_{i:03d}.json"
                destination_path = os.path.join(
                    output_dir, filename
                )

                with (
                    archive.open(member) as source,
                    open(destination_path, "wb") as destination
                ):
                    shutil.copyfileobj(
                        source,
                        destination,
                        length=8 * 1024 * 1024
                    )

                extracted_names.append(filename)

    result = {
        "run_id": RUN_ID,
        "ingestion_date": INGESTION_DATE,
        "partition_id": partition_id,
        "partition_key": folder_name,
        "source_url": file_url,
        "expected_records": expected_records,
        "extracted_files": extracted_names,
        "extracted_file_count": len(extracted_names),
        "status": "SUCCESS"
    }

    with open(marker_path, "w", encoding="utf-8") as f:
        json.dump(result, f, indent=2)

    return {
        "partition_id": folder_name,
        "status": "SUCCESS",
        "extracted_file_count": len(extracted_names)
    }


download_results = []
failed_partitions = []
start_time = time.time()

for index, partition in enumerate(selected_partitions, start=1):
    print(
        f"[{index}/{len(selected_partitions)}] "
        f"{partition['file_url']}"
    )

    try:
        result = download_partition(partition)
        download_results.append(result)

        print(
            f"  {result['status']} | "
            f"JSON files: {result['extracted_file_count']}"
        )

    except Exception as error:
        failed_partitions.append({
            "file_url": partition["file_url"],
            "error": str(error)
        })

        print(f"  FAILED: {error}")

    time.sleep(0.25)


successful = sum(
    r["status"] == "SUCCESS" for r in download_results
)
skipped = sum(
    r["status"] == "SKIPPED" for r in download_results
)

bulk_ingestion_result = {
    "run_id": RUN_ID,
    "status": (
        "SUCCESS"
        if not failed_partitions
        and successful + skipped == len(selected_partitions)
        else "FAILED"
    ),
    "selected_partitions": len(selected_partitions),
    "downloaded_partitions": successful,
    "skipped_partitions": skipped,
    "failed_partitions": len(failed_partitions),
    "duration_seconds": round(time.time() - start_time, 2),
    "output_path": BULK_RAW_PATH,
    "failures": failed_partitions
}

print(json.dumps(bulk_ingestion_result, indent=2))

if failed_partitions:
    raise RuntimeError(
        f"{len(failed_partitions)} partitions failed."
    )

print("BULK DATA INGESTION: SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 08. Bulk Ingestion Validation
# MAGIC
# MAGIC Verify the Bulk ingestion by comparing actual and expected record counts.
# MAGIC
# MAGIC Check downloaded files, partition completeness, and processing status before consolidation.

# COMMAND ----------

# DBTITLE 1,Bulk Ingestion Validation
# 08. BULK INGESTION VALIDATION

import os
import json
from urllib.parse import urlparse
from pyspark.sql import functions as F

selection = (
    spark.read.format("delta").load(BULK_SELECTION_PATH)
    .orderBy("selection_order")
    .collect()
)

expected = {}

for row in selection:
    parsed = urlparse(row["file_url"])
    filename = os.path.basename(parsed.path).removesuffix(".zip")
    partition_key = f"{parsed.path.split('/')[-2]}__{filename}"

    expected[partition_key] = int(row["records"])

    marker_path = f"{BULK_RAW_PATH}/{partition_key}/_SUCCESS.json"

    if not os.path.isfile(marker_path):
        raise FileNotFoundError(f"Missing marker: {marker_path}")

    with open(marker_path, encoding="utf-8") as f:
        marker = json.load(f)

    assert marker["status"] == "SUCCESS", partition_key
    assert marker["run_id"] == RUN_ID, partition_key
    assert marker["expected_records"] == int(row["records"])
    assert marker["extracted_file_count"] > 0

if len(expected) != len(selection):
    raise ValueError("Duplicate partition keys found.")

bulk_files = [
    f"{BULK_RAW_PATH}/{key}/*.json"
    for key in expected
]

bulk_df = (
    spark.read
    .option("multiLine", "true")
    .json(bulk_files)
)

if "results" not in bulk_df.columns:
    raise ValueError("Missing results field.")

actual_df = (
    bulk_df
    .select(
        F.regexp_extract(
            F.col("_metadata.file_path"),
            r"/raw/([^/]+)/",
            1
        ).alias("partition_key"),
        F.size("results").alias("records")
    )
    .groupBy("partition_key")
    .agg(F.sum("records").alias("actual_records"))
)

actual = {
    row["partition_key"]: row["actual_records"]
    for row in actual_df.collect()
}

errors = [
    {
        "partition": key,
        "expected": count,
        "actual": actual.get(key, 0)
    }
    for key, count in expected.items()
    if actual.get(key, 0) != count
]

if errors:
    raise ValueError(json.dumps(errors, indent=2))

bulk_validation_result = {
    "run_id": RUN_ID,
    "status": "PASSED",
    "validated_partitions": len(expected),
    "actual_records": sum(actual.values()),
    "expected_records": sum(expected.values())
}

print("BULK INGESTION VALIDATION: PASSED")
print(json.dumps(bulk_validation_result, indent=2))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 09. Bronze Data Consolidation
# MAGIC
# MAGIC Combine API and Bulk records into a unified Bronze dataset.
# MAGIC
# MAGIC Preserve the original report JSON and attach source, file, partition, and ingestion metadata for downstream
# MAGIC processing.

# COMMAND ----------

# DBTITLE 1,Bronze Data Consolidation
# 09. BRONZE DATA CONSOLIDATION

from pyspark.sql import functions as F
from urllib.parse import urlparse
import os

API_FILES_PATH = f"{API_RUN_PATH}/page_*.json"

# Read only the partitions of the current selection. A broad wildcard
# over BULK_RAW_PATH would also pick up directories left by earlier
# runs whose selection differed, contaminating the rebuild.
bulk_selection_rows = (
    spark.read.format("delta")
    .load(BULK_SELECTION_PATH)
    .orderBy("selection_order")
    .collect()
)

if not bulk_selection_rows:
    raise ValueError("Bulk selection is empty.")

BULK_FILES_PATH = []

for row in bulk_selection_rows:
    parsed = urlparse(row["file_url"])
    filename = os.path.basename(parsed.path).removesuffix(".zip")
    partition_key = f"{parsed.path.split('/')[-2]}__{filename}"
    BULK_FILES_PATH.append(f"{BULK_RAW_PATH}/{partition_key}/*.json")


def consolidate_source(file_path, source_name):
    source_df = (
        spark.read
        .option("multiLine", "true")
        .json(file_path)
    )

    if "results" not in source_df.columns:
        raise ValueError(f"{source_name}: missing results field.")

    return (
        source_df
        .select(
            F.col("_metadata.file_path").alias("source_file"),
            F.explode("results").alias("report")
        )
        .filter(F.col("report").isNotNull())
        .select(
            F.to_json("report").alias("report_json"),
            F.lit(source_name).alias("source"),
            F.lit(RUN_ID).alias("run_id"),
            F.lit(INGESTION_DATE).alias("ingestion_date"),
            F.when(
                F.lit(source_name) == "BULK",
                F.regexp_extract(
                    F.col("source_file"),
                    r"/raw/([^/]+)/",
                    1
                )
            ).otherwise(F.lit(None).cast("string")).alias("source_partition"),
            F.col("source_file"),
            F.current_timestamp().alias("consolidated_at")
        )
    )


api_bronze_df = consolidate_source(API_FILES_PATH, "API")
bulk_bronze_df = consolidate_source(BULK_FILES_PATH, "BULK")

api_count = api_bronze_df.count()
bulk_count = bulk_bronze_df.count()

bronze_df = api_bronze_df.unionByName(bulk_bronze_df)

total_count = bronze_df.count()

if total_count != api_count + bulk_count:
    raise ValueError("Bronze record count mismatch.")

(
    bronze_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(BRONZE_TABLE)
)

saved_bronze_df = spark.table(BRONZE_TABLE)
saved_count = saved_bronze_df.count()

if saved_count != total_count:
    raise ValueError(
        f"Bronze count mismatch: expected {total_count}, got {saved_count}"
    )

bronze_consolidation_result = {
    "run_id": RUN_ID,
    "status": "SUCCESS",
    "api_records": api_count,
    "bulk_records": bulk_count,
    "total_records": total_count,
    "table": BRONZE_TABLE
}

print("BRONZE DATA CONSOLIDATION: SUCCESS")
print(json.dumps(bronze_consolidation_result, indent=2))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Bronze Data Quality Checks
# MAGIC
# MAGIC Run final quality checks on the consolidated Bronze dataset.
# MAGIC
# MAGIC Validate record counts, required metadata, source distribution, and potential duplicate records before
# MAGIC proceeding to the Silver layer.

# COMMAND ----------

# DBTITLE 1,Bronze Data Quality Checks
# 10. BRONZE DATA QUALITY CHECKS

from pyspark.sql import functions as F

bronze_df = spark.table(BRONZE_TABLE)

total_records = bronze_df.count()

source_counts = {
    row["source"]: row["record_count"]
    for row in (
        bronze_df.groupBy("source")
        .agg(F.count("*").alias("record_count"))
        .collect()
    )
}

api_count = source_counts.get("API", 0)
bulk_count = source_counts.get("BULK", 0)

assert api_count == API_TARGET_RECORDS, (
    f"API count mismatch: {api_count:,}"
)

assert bulk_count == bulk_validation_result["actual_records"], (
    f"Bulk count mismatch: {bulk_count:,}"
)

assert total_records == api_count + bulk_count

quality_checks = bronze_df.agg(
    F.sum(
        F.when(
            F.col("report_json").isNull()
            | (F.trim("report_json") == ""),
            1
        ).otherwise(0)
    ).alias("invalid_report_json"),

    F.sum(F.when(F.col("source").isNull(), 1).otherwise(0))
    .alias("null_source"),

    F.sum(F.when(F.col("run_id").isNull(), 1).otherwise(0))
    .alias("null_run_id"),

    F.sum(F.when(F.col("source_file").isNull(), 1).otherwise(0))
    .alias("null_source_file"),

    F.sum(F.when(F.col("consolidated_at").isNull(), 1).otherwise(0))
    .alias("null_consolidated_at"),

    F.sum(
        F.when(
            F.from_json(
                F.col("report_json"),
                "MAP<STRING, STRING>"
            ).isNull(),
            1
        ).otherwise(0)
    ).alias("invalid_json_structure")
).first().asDict()

assert quality_checks["invalid_report_json"] == 0
assert quality_checks["null_source"] == 0
assert quality_checks["null_run_id"] == 0
assert quality_checks["null_source_file"] == 0
assert quality_checks["null_consolidated_at"] == 0

invalid_sources = (
    bronze_df
    .filter(~F.col("source").isin("API", "BULK"))
    .count()
)

assert invalid_sources == 0

duplicate_report_groups = (
    bronze_df
    .groupBy("report_json")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

quality_summary = [
    ("Total records", total_records),
    ("API records", api_count),
    ("Bulk records", bulk_count),
    ("Invalid JSON strings", quality_checks["invalid_report_json"]),
    ("Invalid JSON structure", quality_checks["invalid_json_structure"]),
    ("Null source", quality_checks["null_source"]),
    ("Null run_id", quality_checks["null_run_id"]),
    ("Null source_file", quality_checks["null_source_file"]),
    ("Null consolidated_at", quality_checks["null_consolidated_at"]),
    ("Invalid source values", invalid_sources),
    ("Duplicate report groups", duplicate_report_groups)
]

quality_df = spark.createDataFrame(
    quality_summary,
    "quality_check STRING, result LONG"
)

display(quality_df)

assert quality_checks["invalid_json_structure"] == 0

print("=" * 55)
print("BRONZE DATA QUALITY SUMMARY")
print("=" * 55)
print(f"Total records:           {total_records:,}")
print(f"API records:             {api_count:,}")
print(f"Bulk records:            {bulk_count:,}")
print(f"Duplicate report groups: {duplicate_report_groups:,}")
print(f"Bronze table:            {BRONZE_TABLE}")
print("=" * 55)
print("BRONZE DATA QUALITY: PASSED")