# FDA Adverse Event Analytics Pipeline

![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD8)
![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)

A batch data pipeline that ingests nearly one million drug adverse-event reports from the **openFDA API** and the **FAERS quarterly bulk extracts**, transforms them through **Bronze → Silver → Gold** Delta tables on Databricks, and serves analytics through an AI/BI dashboard.

**[Published dashboard (Databricks access required)](https://dbc-a4bd6c77-a376.cloud.databricks.com/dashboardsv3/01f1e520a1fc1da0852d34f5efe8221b/published?o=7474648475439044)**

> The published view can lag the GitHub dashboard definition until the latest draft is republished. The screenshots below are a portfolio preview; the `.lvdash.json` file is the editable dashboard source.

## Overview

| Metric | Value |
|---|---|
| Safety reports in Silver | 929,220 |
| Drug records in Silver | 3,249,770 |
| Reaction records in Silver | 3,195,792 |
| Distinct drug names (Gold v2) | 147,693 |
| Distinct reactions (Gold v2) | 14,284 |
| Reporter countries | 210 |
| Serious / death-related reports | 631,991 / 95,818 |
| Period covered | 1986 – 2012 |

> Counts reflect the latest dashboard snapshot (2026-12-11); they can shift as openFDA republishes bulk extracts.

> **Disclaimer:** FAERS data is based on voluntary reporting. Report counts do not establish causation or relative drug safety.

## Dashboard preview

![Dashboard overview](assets/dashboard-1-overview.png)

<details>
<summary>Drug and reaction analysis</summary>

![Drug and reaction analysis](assets/dashboard-2-drugs-reactions.png)

</details>

<details>
<summary>Data quality and pipeline health</summary>

![Data quality and pipeline health](assets/dashboard-3-quality-pipeline.png)

</details>

## Architecture

```mermaid
flowchart LR
    A1[openFDA API] -->|pagination + retries| B[(Bronze<br/>raw JSON)]
    A2[FAERS quarterly<br/>bulk extracts] -->|download + ZIP validation| B
    B -->|parse, version dedupe,<br/>quality gates, NULL-safe joins| C[(Silver<br/>normalized Delta tables)]
    C -->|aggregate + validate| D[(Gold<br/>analytics tables)]
    D --> E[AI/BI Dashboard]
```

| Layer | Notebook | Responsibility |
|---|---|---|
| **Bronze** | `01_bronze_ingest` | Fetches raw JSON from the openFDA API with link-header pagination, per-page checkpoints (an interrupted run restarts where it stopped), transient-only retries (429/5xx) with exponential backoff, and request timeouts; the stored pagination URL is stripped of the API key. The bulk path downloads the selected FAERS quarterly ZIP partitions from download.open.fda.gov with chunked streaming, verifies ZIP integrity, and extracts them into the `fda_data` volume. Consolidation reads only the current run's API pages and only the currently selected bulk partitions, then fully rebuilds the Bronze table; raw files accumulate per run under a unique `run_id`. |
| **Silver** | `02_silver_transform` | Parses JSON into three normalized Delta tables with explicit grains, normalizes patient age from multiple NCIT unit codes, keeps the latest `safetyreportversion` of each report, matches the winning payload back with a **NULL-safe join** (`<=>`) guarded by a payload-coverage assertion, and enforces hard quality gates. Silver is rebuilt from the complete Bronze history on every run. |
| **Gold** | `03_gold_aggregate` | Pre-aggregates reports, drugs, reactions, demographics, seriousness trends, drug–reaction co-occurrences, and data-quality metrics using `countDistinct(report_id)` to avoid inflated counts from join fan-out. A validation cell reconciles every Gold table against Silver and raises on any mismatch before the tables are used downstream. Tables include Unity Catalog comments and FAERS disclaimers. |

## Data Model

**Silver** (normalized)

| Table | Grain |
|---|---|
| `fda_reports` | One row per report (`report_id`) |
| `fda_report_drugs` | One row per drug occurrence per report (`report_id`, `drug_position`), with the role mapped to Suspect, Concomitant, Interacting, or Unknown |
| `fda_report_reactions` | One row per reaction per report (`report_id`, `reaction_name`) |
| `fda_report_conflicts` | Audit rows for conflicting same-version payloads (quarantined, never silently chosen) |

**Gold** (pre-aggregated)

| Table | Description |
|---|---|
| `gold_reports_summary` | Reports, serious/death counts, and average age by year × country × sex × age group |
| `gold_reports_by_country` | Unique reports and serious share by reporter country |
| `gold_top_drugs` / `gold_top_drugs_v2` | Drug rankings (all roles, distinct-report grain) with role breakdowns |
| `gold_top_reactions` / `gold_top_reactions_v2` | Reaction rankings at distinct-report grain |
| `gold_drug_reaction` / `gold_drug_reaction_v2` | Drug–reaction co-occurrence counts at distinct-report grain |
| `gold_seriousness_trends` | Volume, seriousness, and death counts and rates by report year |
| `gold_demographic_analysis` | Counts and serious/death rates by age group × sex |
| `gold_data_quality_metrics` | Missingness and coverage by quality dimension and category |

The `_v2` tables were introduced after a Silver join defect silently dropped the drug and reaction records of 928,314 reports. Since the fix, both generations are rebuilt from the corrected, full-coverage Silver tables and reconcile identically; the `_v2` names remain the canonical ones for dashboards.

## Engineering Highlights

- **Pre-write Gold gates.** Every Gold save first validates the aggregate's declared grain — non-null key columns, unique key combinations, and populated report counts — and aborts the write on a violation. Null average patient ages remain valid unknowns. The post-write reconciliation against Silver runs afterwards as a second safety net.
- **Gold reconciliation.** Every Gold table is reconciled against Silver totals (report counts and dimension sums) after the writes; any mismatch raises before the tables are used downstream, so a partially written Gold layer cannot be consumed silently.
- **Idempotent by design.** Silver is a deterministic full rebuild from the complete Bronze history (overwrite writes), so every run converges to the same state and can be safely replayed after a partial failure. Bronze preserves every ingestion run.
- **Version-aware selection.** openFDA reports carry `safetyreportversion`; Silver keeps the highest version of each report via a deterministic window (version, transmission date, received date, ingestion lineage). Conflicting same-version payloads are never silently chosen — they are quarantined in `fda_report_conflicts` for audit.
- **Child-table rebuilds.** Drug and reaction child tables are extracted from every report's winning payload through a NULL-safe join (`<=>`) guarded by a payload-coverage assertion, then fully rewritten — so stale child rows for dropped drugs or reactions disappear on every rebuild.
- **Data quality checks.** Raw report IDs and conflicting same-version payloads are validated before Silver writes. After the rebuild, the persisted tables are re-checked for null/duplicate report IDs, orphan drugs/reactions, and child-table coverage; a post-write failure blocks Gold but does not roll back Silver.
- **Soft warnings.** Missing dates, ages, and countries, and invalid age units, are counted and flagged (e.g. `age_is_invalid`) without blocking execution; blank drug/reaction names are dropped and counted.
- **Secret hygiene.** The API key is read from the Databricks secret scope `fda-secrets` (`openfda-api-key`). openFDA only accepts it as a URL query parameter, so the pipeline strips the key from the pagination URL persisted to the checkpoint (`clean_url`) and redacts it from persisted or raised error messages.
- **Resilient ingestion.** Transient HTTP responses (429/5xx) and network failures are retried by the requests adapter; other HTTP errors fail the run. The API ingestion targets a configured 100,000 records and fails if pagination ends before that target. Per-page checkpoints make an interrupted API run restartable. An API key is optional; without one, openFDA applies its lower unauthenticated rate limit.
- **Tested.** Pytest covers bronze pagination-URL key redaction, silver normalization helpers (FAERS date parsing, yes/no flags, duplicate-key detection), and gold aggregation semantics (distinct-report grain, per-role drug breakdowns, country filtering, co-occurrence pairs). CI runs lint and the local Spark/Delta test suite on every push.
- **Governed tables.** Unity Catalog provides governance and lineage, with documented Gold tables.
- **NULL-safe joins with regression guards.** `report_version` is NULL for ~99.9% of legacy bulk reports, so the payload match-back join in Silver uses NULL-safe equality (`<=>`) and aborts unless every report's winning payload is matched before child extraction. The original equi-join defect, its root cause, and the corrected `_v2` Gold tables are documented in the notebooks.

## Design decisions

- **Separate entity grains.** Reports, drugs, and reactions are stored separately to avoid a drug × reaction Cartesian fan-out.
- **Version-aware updates.** The highest report version wins; only a strictly newer version updates an existing report.
- **Replayable Silver.** Silver reads the complete append-only Bronze history and deterministically rebuilds all three tables on every run. The three overwrite writes are not one cross-table transaction; a failed run must be replayed in full, which converges to the same state. The Databricks Silver task retries up to two times at 30-second intervals, replaying the full Bronze history after a partial failure.
- **All-role drug ranking.** Gold ranks drugs at the distinct-report grain across all roles (Suspect, Concomitant, Interacting) with per-role mention breakdowns; the dashboard's role table shows how each drug is actually implicated.

## Limitations

- This is a batch portfolio project, not a production pharmacovigilance system.
- The current published corpus combines the FAERS bulk partitions 2004Q1–2007Q3 with a 100,000-report openFDA API sample (report received dates span 1986–2012). Newer quarters are not automatically added; the scheduled job is paused by default and, if enabled, would rerun the configured batch ingestion rather than maintain an incremental watermark.
- Report volume peaks around 2004–2007 and drops sharply afterwards, consistent with the corpus composition (bulk partitions end at 2007Q3; later years come mainly from the API sample) rather than a real-world decline in adverse events.
- Drug names are used as reported (brand vs. generic spellings), so the distinct-drug count is not a normalized active-ingredient count.
- Silver reprocesses the full Bronze history on every run; incremental ingestion requires a compatible child-table synchronization strategy.
- Silver validates raw input and the complete transformed batch before any write. Persisted-table checks run after the writes as a second safety net; a post-write failure blocks Gold but does not roll back committed tables — a replayed run converges to the same state.
- The local Spark/Delta suite validates transformation helper and aggregation semantics, but it does not prove that the complete pipeline has run successfully in every Databricks workspace configuration.
- Databricks bundle validation requires workspace credentials; without them the CI job reports a skip.

## Dashboard

The 2026-12-11 dashboard snapshot is a single-page executive overview with report-year, reporter-country, age-group, and patient-sex filters. The dashboard uses Gold aggregates for summary visuals and Silver-backed report, drug, and reaction datasets for filter-aware counts and rankings.

- **KPI counters:** total reports, serious reports, serious share, death-related reports, distinct drugs, and reporter countries respond to the available filters. The no-filter snapshot shows 929,220 reports, 631,991 serious reports, a 68.0% serious share, 95,818 death-related reports, 147,693 distinct drugs, and 210 reporter countries.
- **Report volume and serious/death share by year**; the dashboard displays 2003–2012, while the full corpus spans 1986–2012.
- **Top 15 countries by report volume** and a **United States vs other countries serious-share comparison**. The country filter does not apply to the comparison; report-year, age-group, and patient-sex filters do.
- **Top 10 drugs by distinct reports**, across suspect, concomitant, and interacting roles. The chart counts distinct reports per drug and recalculates the ranking after filters. Its no-filter counts reconcile with `gold_top_drugs_v2`.
- **Top 10 reactions by distinct reports**, plus a **drug-role breakdown** table (distinct reports vs mentions; suspect/concomitant/interacting).
- **Reports by age group and patient sex**, plus **serious share by age group** (`Not reported` and `Unknown` stay visible).
- **Top 15 drug-reaction co-occurrences** (full corpus; co-occurrence does not imply causation).
- **Data quality** (full-corpus field coverage) and **pipeline health** row counts by medallion layer.

The role-breakdown, drug-reaction co-occurrence, data-quality, and pipeline-health tables show full-corpus values. Other visuals respond only to filters supported by their dataset dimensions. FAERS reports are voluntary and do not establish causation or relative drug safety.

## Getting Started

**Requirements**

- Databricks workspace with Unity Catalog
- Unity Catalog Volume: `workspace.default.fda_data`
- *(Optional)* openFDA API key stored in the Databricks secret scope `fda-secrets`, key `openfda-api-key` (if absent, the notebook makes unauthenticated requests)

**Option 1: Run manually.** Clone the repo into a Databricks Git folder and run the notebooks in order: Bronze → Silver → Gold.

**Option 2: Deploy as a job.** The bundle defines a daily schedule at 06:00 UTC, but it is intentionally **paused by default**. Deploying the bundle does not mean the schedule is running; enable it explicitly in Databricks only after verifying workspace, volume, secret, and cost settings:

```bash
databricks bundle deploy
```

**Local development & tests.** The test suite runs Spark locally — no Databricks workspace needed:

```bash
pip install -r requirements-dev.txt   # pytest, flake8, pyspark, delta-spark
pytest -v                             # JDK 17 required for the Spark tests
flake8 notebooks/ tests/               # config in .flake8 (incl. notebook cell-import exceptions)
```

Tests extract the transformation functions from the notebook sources via AST (so no Databricks session is needed) and run them against a local Spark + Delta session. Coverage includes bronze pagination-URL API-key redaction, silver normalization helpers (FAERS `yyyyMMdd` date parsing, openFDA yes/no flags, duplicate-key detection), and gold aggregation semantics — distinct-report grain, per-role drug breakdowns, country filtering, dense-rank ties, and drug–reaction co-occurrence pairs.

**CI (GitHub Actions)** runs three jobs on every push and pull request: flake8 lint over notebooks and tests, the pytest suite on Ubuntu with Temurin JDK 17, and `databricks bundle validate` (skipped with a notice when workspace credentials are not configured).

## Tech Stack

| Component | Technology |
|---|---|
| Compute & storage | Databricks (serverless), Delta Lake |
| Processing | PySpark |
| Governance | Unity Catalog |
| Orchestration | Declarative Automation Bundles |
| Source | openFDA API + FAERS quarterly bulk extracts (2004Q1–2007Q3 selected) |
| Visualization | Databricks AI/BI (Lakeview) |

## Roadmap

- [x] Automated tests for the transform logic (pytest, local Spark + Delta)
- [x] CI with GitHub Actions (lint, tests, bundle validation)
- [ ] Orchestrate with Apache Airflow as an alternative to bundles
- [ ] Add incremental ingestion with a persisted receivedate watermark
- [ ] Normalize drug names (brand/generic) for a cleaner distinct-drug count
- [x] Silver batch quality gates for duplicate report IDs and orphan children
- [x] Expand ingestion beyond the 5,000-report sample (FAERS bulk, 1986–2012)
- [x] Rank drugs at distinct-report grain with role breakdowns (all roles)

## Author

**Nicolás Romero**, Junior Data Engineer
[LinkedIn](https://www.linkedin.com/in/nicolasromero-data) · [GitHub](https://github.com/nicodatas)
