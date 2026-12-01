# Project Orion — Pharma Sales Force Lakehouse

End-to-end medallion lakehouse for **Fiction Care Lifesciences** (pharma sales force analytics), built on Databricks and fully managed as a **Declarative Automation Bundle (DAB)**.

The platform ingests raw Excel field-force data, applies config-driven transformations with data-quality quarantine, models a Gold star schema, and serves executive KPIs through an AI/BI dashboard that refreshes automatically at the end of every pipeline run.

## Architecture

```
Excel (UC Volume)
      │
      ▼
┌─────────┐   config-driven ingest (MongoDB Atlas)   ┌──────────────┐
│ BRONZE  │ ────────────────────────────────────────► │ Audit/Watermark│
│ 25 sheets│  incremental, checksum-based              └──────────────┘
└────┬────┘
     ▼  Spark Declarative Pipeline (SDP)
┌─────────┐   MongoDB transformation/schema/DQ master  ┌──────────────┐
│ SILVER  │ ──────────────────────────────────────────► │ Quarantine    │
│ 75 tables│  typed casts, DQ checks, late-arrival fix  └──────────────┘
└────┬────┘
     ▼  star schema
┌─────────┐
│  GOLD   │  6 dimensions + 10 facts (sales, visits, Rx, MTP,
│ 16 tables│  training, geo-validation, certifications, …)
└────┬────┘
     ▼
┌──────────────────────────┐
│ AI/BI Dashboard           │  refreshed by the job's final task
│ (4 pages · 28 widgets)    │
└──────────────────────────┘
```

All Silver transformation logic (column casts, timestamp parsing, DQ ranges/not-null/unique rules, quarantine routing) is **externalised to MongoDB** collections (`bronze_sheet_config`, `transformation_master`, `schema_master`, `dq_checks`, `loading_master`, `gold_job_config`) — no code change is needed to onboard a new sheet or adjust a data-quality rule.

## Repository layout

```
project-orion-Individual/
├── databricks.yml                     # DAB root: bundle, variables, dev/prod targets
├── resources/
│   ├── project_orion_pipeline.job.yml         # Lakeflow Job: Bronze → Silver → Gold → Dashboard refresh
│   ├── project_orion_silver.pipeline.yml      # Silver Spark Declarative Pipeline
│   └── project_orion_analytics.dashboard.yml  # AI/BI dashboard resource
├── dashboards/
│   └── project_orion_analytics.lvdash.json    # Executive dashboard definition (source of truth)
├── bronze/
│   ├── 00_bronze_orchestrator         # orchestrates setup → ingest → audit report
│   ├── 01_setup_bronze_env            # schemas, volumes, audit + watermark tables (idempotent)
│   ├── 02_ingest_excel_to_bronze      # ExcelIngester: incremental, checksummed, TIME-safe
│   └── 03_bronze_audit_report         # ingestion audit summary
├── Project_Orion_Silver_Pipeline/
│   └── transformations/               # my_transformation.py, lms_pipeline.py (SDP source)
├── Gold_Implementations/
│   ├── 00_Common_Utilities / Main     # gold orchestration entry point (job task Gold_Main)
│   ├── Dimensions/ (01–06)            # dim_date, dim_employee, dim_territory, dim_brand, dim_doctor, dim_retailer
│   ├── Facts/ (01–10)                 # fact_doctor_visit … fact_certification
│   └── KPI_Views/ (01–05)             # curated KPI logic per persona (Executive, ZSM, DSM, FSO, Training)
├── Audit_Framework_integration/
│   └── Audit_table_creation           # audit schema bootstrap
├── pipeline_framework/                # reusable Python framework: context, enums, managers, schemas
├── config/
│   └── config_notebook                # publishes pipeline config to MongoDB (secrets-scope connection string)
├── utils/
│   ├── 00_reset_bronze / 00_reset_silver / 00_reset_gold   # type-aware DROP utilities (scratch → prod reruns)
│   ├── 01_excel_to_csv_with_modified_date                  # raw file prep
│   ├── 02_insert_config_to_mongodb                         # config loader
│   └── 03_switch_pipeline_ownership                        # dev ⇄ prod table-ownership promotion
└── Test/                              # ad-hoc experiments (not part of the deployed bundle)
```

## Declarative Automation Bundle

| Resource | Key | Notes |
| --- | --- | --- |
| Lakeflow Job | `project_orion_pipeline` | `Setup_Bronze_Env → Bronze_Ingestion → Silver_Pipeline → Gold_Main → Refresh_Analytics_Dashboard` |
| Silver pipeline | `project_orion_silver` | Spark Declarative Pipeline, serverless |
| Dashboard | `project_orion_analytics` | 4 pages, global Year/Region/Territory/Speciality filters |

**Targets**

- `dev` (default, development mode) — resources prefixed `[dev <user>]`, triggers paused
- `prod` (production mode) — scheduled daily at **2:00 AM Asia/Kolkata**

Variables: `catalog` (`brickbuilder`), `silver_schema`, plus `warehouse_id` (lookup: *Serverless Starter Warehouse*) used by the dashboard and its refresh task. The MongoDB connection string is read at runtime from secret scope `project_orion` (key `mongo_connection_string`) — no credentials are stored in the repo.

### Deploy & run

```bash
databricks bundle validate --target dev
databricks bundle deploy  --target dev
databricks bundle run project_orion_pipeline --target dev
```

Use `--target prod` for production. The job's final `dashboard_task` refreshes the deployed dashboard after every Gold build.

### dev ⇄ prod promotion (table ownership)

Silver tables are pipeline-managed; moving them between the dev and prod SDP pipelines requires re-pointing the `pipelines.pipelineId` table property. Run `utils/03_switch_pipeline_ownership` with the destination pipeline id (its status cell reports the current breakdown).

> ⚠️ **Verification gotcha:** `SHOW TBLPROPERTIES` on **materialized views** can serve stale cached ownership within a Spark session. Confirm transfers via the Unity Catalog REST API, Catalog Explorer, or a fresh session.

## Data quality

- Rules live in MongoDB (`dq_checks`): `not_null`, `range`, `unique`
- Violations are **quarantined** to `brickbuilder.silver_quarantine.*` tables, never dropped silently
- Known legacy data quirks surfaced by the dashboard are filtered at the widget level (e.g. unnamed doctors in `dim_doctor`)

## Operations notes

- Bronze ingest is **incremental**: per-sheet checksums + watermarks in `brickbuilder.audit.ingestion_watermark`; `01_setup_bronze_env` is guarded to never wipe them
- The Excel ingester casts `TIME` columns (e.g. `check_in`) to strings at the boundary to stay compatible with Silver timestamp parsing
- Reset utilities (`utils/00_reset_*`) are type-aware (STREAMING TABLE / MATERIALIZED VIEW / TABLE) and are the supported way to do a clean scratch rerun

## Dashboard

**Project Orion Analytics** — served from the Gold star schema:

- **Executive Overview** — primary/secondary sales, growth %, achievement %, prescription volume, visit completion, monthly sales trend, brand share, top territories
- **Field Force Performance** — compliance, doctor coverage, calls/day, geo-validation mix, coverage-vs-growth scatter, FSO leaderboard
- **Doctor & Brand Engagement** — visits by speciality, visit outcomes, top doctors by prescriptions, samples by brand, Rx trend
- **Training & Compliance** — training completion, quiz scores by program, certification status, MTP adherence by region and over time

Every metric on the dashboard mirrors the curated KPI logic in `Gold_Implementations/KPI_Views`.

---

*Author: Shrinath Petkar (Bizmetric) · License: see [LICENSE](LICENSE)*