# Databricks notebook source
# MAGIC %md
# MAGIC ##  Cell 1 — Markdown
# MAGIC ## 
# MAGIC ##  Project Orion — 02_ingest_excel_to_bronze
# MAGIC ##  Fiction Care Lifesciences | Bronze Layer
# MAGIC ## #
# MAGIC ##  Purpose : Reads all 25 sheets from Excel workbooks in Unity Catalog Volumes
# MAGIC ##             using spark.read.format('excel') and writes them as Delta tables
# MAGIC ##             in the bronze schema. Logs every result to the audit table.
# MAGIC ## #
# MAGIC ##  Depends on : config/config_notebook (run via %run)
# MAGIC ##               01_setup_bronze_env must be run once before this.
# MAGIC ## #
# MAGIC ##  Author  : Shrinath Petkar | Bizmetric

# COMMAND ----------

# MAGIC %run "../config/config_notebook"

# COMMAND ----------

# Cell 2 — Load Config
print("✅ Config loaded successfully.")

# COMMAND ----------

# Cell 3 — Audit Logger Class

# Defines the AuditLogger class. This is a simple utility class with one job — write a single log row to the audit Delta table after each sheet is processed.

from datetime import datetime
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType

class AuditLogger:
    """
    Writes one log row per sheet into the audit Delta table.
    Called after every sheet ingestion — success or failure.
    """

    def __init__(self, catalog, audit_schema):
        self.audit_table = f"{catalog}.{audit_schema}.ingestion_audit_log"

    def log(self, run_id, sheet_name, target_table, status, rows_ingested=None, error_message=None):

        audit_schema = StructType([
            StructField("run_id",        StringType(),    False),
            StructField("sheet_name",    StringType(),    False),
            StructField("target_table",  StringType(),    False),
            StructField("status",        StringType(),    False),
            StructField("rows_ingested", IntegerType(),   True),
            StructField("error_message", StringType(),    True),
            StructField("ingested_at",   TimestampType(), False),
        ])

        log_row = [(
            run_id,
            sheet_name,
            target_table,
            status,
            rows_ingested,
            error_message,
            datetime.now()
        )]

        log_df = spark.createDataFrame(log_row, schema=audit_schema)

        (
            log_df.write
            .format("delta")
            .mode("append")             # append — never overwrite audit history
            .saveAsTable(self.audit_table)
        )


print("✅ AuditLogger class defined.")

# COMMAND ----------

# DBTITLE 1,Cell 3b — Load Audit Log Framework
# Cell 3b — Load Audit Log Framework

import importlib.util
import sys

def load_module(module_name, file_path):
    """Load Python module directly from file path."""
    spec   = importlib.util.spec_from_file_location(module_name, file_path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module

# Add parent to sys.path so internal package imports resolve
# Resolves the Project Orion root from (in order): this file's location,
# the Git folder, DAB deployment directories, or the original workspace
# folder — so the pipeline is portable across environments.
import os as _os
import glob as _glob


def _find_project_root():
    _candidates = []
    try:
        _candidates.append(
            _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__)))
        )
    except NameError:
        pass
    _candidates += [
        "/Workspace/Users/shrinath.petkar@gmail.com/project-orion-Individual",
        "/Workspace/Users/shrinath.petkar@gmail.com/orion_proj",
    ]
    _candidates += sorted(
        _glob.glob("/Workspace/Users/*/.bundle/*/*/files")
    )
    for _root in _candidates:
        if _os.path.isdir(_os.path.join(_root, "pipeline_framework")):
            return _root
    raise FileNotFoundError(
        "Project Orion root not found "
        "(expected a folder containing pipeline_framework)"
    )


ORION_PROJECT_ROOT = _find_project_root()
sys.path.insert(0, ORION_PROJECT_ROOT)

BASE = f"{ORION_PROJECT_ROOT}/pipeline_framework"

# Load all framework modules
pipeline_status_mod  = load_module("pipeline_status",  f"{BASE}/enums/pipeline_status.py")
log_level_mod        = load_module("log_level",         f"{BASE}/enums/log_level.py")
audit_schema_mod     = load_module("audit_schema",      f"{BASE}/schemas/audit_schema.py")
log_schema_mod       = load_module("log_schema",        f"{BASE}/schemas/log_schema.py")
pipeline_context_mod = load_module("pipeline_context",  f"{BASE}/context/pipeline_context.py")
audit_manager_mod    = load_module("audit_manager",     f"{BASE}/managers/audit_manager.py")

# Make classes available globally
PipelineStatus  = pipeline_status_mod.PipelineStatus
LogLevel        = log_level_mod.LogLevel
PipelineContext = pipeline_context_mod.PipelineContext
AuditManager    = audit_manager_mod.AuditManager

# Framework table names
FW_AUDIT_TABLE = f"{CATALOG}.audit.pipeline_execution_audit"
FW_LOG_TABLE   = f"{CATALOG}.audit.pipeline_execution_logs"

print("✅ Audit Log Framework loaded.")
print(f"   Audit table : {FW_AUDIT_TABLE}")
print(f"   Log table   : {FW_LOG_TABLE}")

# COMMAND ----------

# DBTITLE 1,Cell 6 — CSV Ingester Class
# Cell 4 — CSV Ingester Class (modified_date + Hash Based Incremental)

import re
from pyspark.sql.functions import (
    col, md5, concat_ws, current_timestamp,
    current_date, lit, max as spark_max, to_date
)
from delta.tables import DeltaTable

class ExcelIngester:
    """
    Reads data from CSV files (converted from Excel)
    and performs incremental ingestion into Bronze Delta.

    Two layer incremental check:
    Layer 1 — modified_date watermark
        Filter CSV rows where modified_date > last_watermark_value
        Only new/updated rows pass through

    Layer 2 — MD5 hash comparison
        Compute hash per row
        Compare with existing Bronze Delta hashes
        Insert only rows with new hashes
        Prevents duplicates even if date filter passes same rows

    Flow:
        Read CSV
            ↓
        Filter by modified_date > watermark
            ↓
        Compute _row_hash
            ↓
        Compare hashes with Bronze Delta
            ↓
        Insert new rows only
            ↓
        Update watermark
    """

    def __init__(self, spark_session):
        self.spark = spark_session

    def _sanitize_columns(self, df):
        """
        Cleans column names.
        Handles spaces, #, / and other special characters.
        """
        clean_columns = []
        for col_name in df.columns:
            new_col = col_name.lower()
            new_col = new_col.replace("#", "_")
            new_col = new_col.replace("/", "_")
            new_col = re.sub(r'[^a-z0-9_]', '_', new_col)
            new_col = re.sub(r'_+', '_', new_col)
            new_col = new_col.strip('_')
            clean_columns.append(new_col)

        for old, new in zip(df.columns, clean_columns):
            df = df.withColumnRenamed(old, new)
        return df

    def _cast_time_columns(self, df):
        """
        Casts TIME-typed columns (inferred from HH:MM:SS values in the
        CSV) to STRING. Delta Lake does not support the TIME data type
        on all runtimes — the Silver SDP pipeline fails reading bronze
        tables that contain it (DELTA_TIME_TYPE_NOT_SUPPORTED).
        """
        for field in df.schema.fields:
            type_str = field.dataType.simpleString().lower()
            # match "time" and "time(6)" (with precision) but NOT "timestamp"
            is_time = (
                type_str == "time"
                or (type_str.startswith("time(") and type_str.endswith(")"))
            )
            if is_time:
                print(f"   🕐  Cast {type_str.upper()} → STRING : {field.name}")
                df = df.withColumn(field.name, col(field.name).cast("string"))
        return df

    def _compute_row_hash(self, df):
        """
        Computes MD5 hash of all business columns per row.
        Business columns = all except metadata (_*) 
        and modified_date.
        Hash changes if ANY business column value changes.
        """
        business_cols = [
            c for c in df.columns
            if not c.startswith("_")
            and c != "modified_date"
        ]
        df = df.withColumn(
            "_row_hash",
            md5(
                concat_ws(
                    "||",
                    *[col(c).cast("string") for c in business_cols]
                )
            )
        )
        return df

    def _table_exists(self, target_table):
        """
        Checks if Delta table exists AND has _row_hash column.
        If no _row_hash → treat as first run.
        """
        try:
            df = self.spark.read.table(target_table)
            return "_row_hash" in df.columns
        except:
            return False

    def _get_last_watermark(self, target_table, watermark_column):
        """
        Gets max(modified_date) from existing Bronze Delta table.
        Returns None if first run.
        """
        try:
            result = (
                self.spark.read
                .table(target_table)
                .agg(spark_max(col(watermark_column)))
                .collect()[0][0]
            )
            return result
        except:
            return None

    def _full_insert(self, df, target_table):
        """
        First run — write all rows to Bronze Delta.
        """
        (
            df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(target_table)
        )
        inserted = df.count()
        return inserted, 0

    def _incremental_insert(self, df, target_table,
                            watermark_column, last_watermark):
        """
        Subsequent runs:
        Layer 1 → filter by modified_date > last_watermark
        Layer 2 → hash comparison → insert only new rows
        """
        # Layer 1 — Date filter
        # Skip when no watermark (bronze table exists but its watermark row
        # is missing) — fall back to hash-only comparison instead of
        # casting a literal 'None' string to DATE
        if last_watermark is None:
            df_filtered = df
        else:
            df_filtered = df.filter(
                to_date(col(watermark_column)) > lit(str(last_watermark))
            )

        date_filtered_count = df_filtered.count()
        print(f"   📅 Date filter   : {date_filtered_count} rows pass")

        if date_filtered_count == 0:
            print(f"   ⏭️  No new rows after date filter — skipping")
            return 0, df.count()

        # Layer 2 — Hash comparison
        existing_hashes = (
            self.spark.read
            .table(target_table)
            .select("_row_hash")
        )

        new_rows = df_filtered.join(
            existing_hashes,
            on  = "_row_hash",
            how = "left_anti"
        )

        inserted = new_rows.count()
        skipped  = df.count() - inserted

        print(f"   #️⃣  Hash filter   : {inserted} new rows")

        if inserted > 0:
            (
                new_rows.write
                .format("delta")
                .mode("append")
                .saveAsTable(target_table)
            )

        return inserted, skipped

    def ingest(self, csv_path, sheet_name, target_table,
               watermark_column, run_id, last_watermark=None):
        """
        Main ingestion method.
        Reads from CSV, applies two layer incremental check,
        writes to Bronze Delta.
        """

        # Step 1 — Read CSV
        df = (
            self.spark.read
            .format("csv")
            .option("header",      "true")
            .option("inferSchema", "true")
            .load(csv_path)
        )

        # Step 1b — Cast TIME columns to STRING
        # (CSV schema inference maps HH:MM:SS values to the TIME type,
        #  which Delta Lake does not support on all runtimes — bronze
        #  must never store it or the Silver SDP reads will fail)
        df = self._cast_time_columns(df)

        # Step 2 — Sanitize columns
        df = self._sanitize_columns(df)

        # Step 3 — Compute row hash
        df = self._compute_row_hash(df)

        # Step 4 — Add metadata columns
        df = (
            df
            .withColumn("_ingested_at", current_timestamp())
            .withColumn("_source_file", lit(csv_path))
            .withColumn("_sheet_name",  lit(sheet_name))
            .withColumn("_run_id",      lit(run_id))
        )

        # Step 5 — First run or incremental

        if not self._table_exists(target_table):
            print(f"   🆕 First run — full insert")
            inserted, skipped = self._full_insert(df, target_table)
        else:
            print(f"   🔄 Incremental | Last watermark : {last_watermark}")
            inserted, skipped = self._incremental_insert(
                df, target_table,
                watermark_column, last_watermark
            )

        return inserted, skipped


print("✅ ExcelIngester class defined.")

# COMMAND ----------

# Cell 5 — Bronze Ingestion Pipeline (with Framework Integration)

import uuid
from datetime import datetime
from pyspark.sql.functions import max as spark_max
from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, TimestampType, DateType
)

class BronzeIngestionPipeline:
    """
    Orchestrates incremental ingestion of all 25 sheets.

    Dual audit system:
    1. Our AuditLogger    → ingestion_audit_log (existing)
    2. Framework Manager  → pipeline_execution_audit (new)
    """

    def __init__(self, catalog, audit_schema, sheet_config):
        self.sheet_config    = sheet_config
        self.watermark_table = f"{catalog}.{audit_schema}.ingestion_watermark"
        self.ingester        = ExcelIngester(spark)
        self.logger          = AuditLogger(catalog, audit_schema)
        self.run_id          = str(uuid.uuid4())[:8]

        # Framework AuditManager
        self.fw_manager = AuditManager(
            spark       = spark,
            audit_table = FW_AUDIT_TABLE,
            log_table   = FW_LOG_TABLE
        )

    def _get_watermark(self, sheet_name):
        try:
            wm_df = (
                spark.read
                .table(self.watermark_table)
                .filter(col("sheet_name") == sheet_name)
            )
            count = wm_df.count()
            if count == 0:
                print(f"   ⚠️  No watermark found for : {sheet_name}")
                return None
            
            watermark_val = wm_df.collect()[0]["last_watermark_value"]
            
            if watermark_val is None:
                print(f"   ⚠️  Watermark is null for : {sheet_name}")
                return None
                
            return watermark_val

        except Exception as e:
            print(f"   ⚠️  Watermark read error : {str(e)}")
            return None

    def _update_watermark(self, sheet_name, target_table,
                          inserted, skipped, total_rows,
                          watermark_column):
        try:
            max_date = (
                spark.read
                .table(target_table)
                .agg(spark_max(watermark_column))
                .collect()[0][0]
            )
        except:
            max_date = None

        watermark_schema = StructType([
            StructField("sheet_name",           StringType(),    False),
            StructField("target_table",         StringType(),    False),
            StructField("last_run_id",          StringType(),    True),
            StructField("last_watermark_value", DateType(),      True),
            StructField("rows_inserted",        IntegerType(),   True),
            StructField("rows_skipped",         IntegerType(),   True),
            StructField("total_rows",           IntegerType(),   True),
            StructField("last_run_at",          TimestampType(), True),
        ])

        watermark_row = [(
            sheet_name,
            target_table,
            self.run_id,
            max_date,
            inserted,
            skipped,
            total_rows,
            datetime.now()
        )]

        watermark_df = spark.createDataFrame(
            watermark_row, schema=watermark_schema
        )

        delta_wm = DeltaTable.forName(spark, self.watermark_table)
        (
            delta_wm.alias("target")
            .merge(
                watermark_df.alias("source"),
                "target.sheet_name = source.sheet_name"
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    def _create_context(self, sheet_name, target_table,
                        csv_path, watermark_column):
        """
        Creates a PipelineContext for one sheet ingestion.
        """
        context = PipelineContext()

        # Parse target table parts
        parts = target_table.split(".")

        context.pipeline_name  = "Project_Orion_Bronze"
        context.layer          = "bronze"
        context.source_system  = "csv"
        context.source_path    = csv_path
        context.source_file    = csv_path.split("/")[-1]
        context.source_sheet   = sheet_name
        context.target_catalog = parts[0] if len(parts) > 0 else None
        context.target_schema  = parts[1] if len(parts) > 1 else None
        context.target_table   = parts[2] if len(parts) > 2 else None

        return context

    def run(self):

        print(f"🚀 Incremental Bronze Ingestion | Run ID : {self.run_id}")
        print("=" * 65)

        # Use SHEET_CONFIG directly from MongoDB via config_notebook
        sheets = self.sheet_config

        success_count  = 0
        failure_count  = 0
        total_inserted = 0
        total_skipped  = 0

        for row in sheets:
            sheet_name       = row["sheet_name"]
            target_table     = row["target_table"]
            watermark_column = row["watermark_column"]
            csv_path         = row["csv_path"]

            print(f"\n📄 Sheet    : {sheet_name}")
            print(f"   Target   : {target_table}")
            print(f"   CSV Path : {csv_path}")

            # Create framework context for this sheet
            context = self._create_context(
                sheet_name       = sheet_name,
                target_table     = target_table,
                csv_path         = csv_path,
                watermark_column = watermark_column
            )

            # Start framework execution tracking
            self.fw_manager.start_execution(context)

            try:
                # Log ingestion start
                self.fw_manager.log_info(
                    context   = context,
                    event     = "INGESTION_STARTED",
                    message   = f"Starting ingestion for {sheet_name}",
                    component = "ExcelIngester"
                )

                # Get watermark
                last_wm = self._get_watermark(sheet_name)
                if last_wm:
                    print(f"   Watermark : {last_wm}")
                    self.fw_manager.log_info(
                        context   = context,
                        event     = "WATERMARK_LOADED",
                        message   = f"Last watermark : {last_wm}",
                        component = "BronzeIngestionPipeline"
                    )
                else:
                    print(f"   Watermark : None — will do full scan")
                    self.fw_manager.log_info(
                        context   = context,
                        event     = "WATERMARK_LOADED",
                        message   = "No watermark found — full scan",
                        component = "BronzeIngestionPipeline"
                    )

                # Ingest
                inserted, skipped = self.ingester.ingest(
                    csv_path         = csv_path,
                    sheet_name       = sheet_name,
                    target_table     = target_table,
                    watermark_column = watermark_column,
                    run_id           = self.run_id,
                    last_watermark   = last_wm        # ← pass watermark from table
                )

                # Get total rows
                total_rows = spark.read.table(target_table).count()

                # Update watermark
                self._update_watermark(
                    sheet_name       = sheet_name,
                    target_table     = target_table,
                    inserted         = inserted,
                    skipped          = skipped,
                    total_rows       = total_rows,
                    watermark_column = watermark_column
                )

                # Update framework context metrics
                context.records_read     = inserted + skipped
                context.records_written  = inserted
                context.records_rejected = 0

                # Log completion
                self.fw_manager.log_info(
                    context   = context,
                    event     = "INGESTION_COMPLETE",
                    message   = f"Inserted: {inserted} | Skipped: {skipped} | Total: {total_rows}",
                    component = "ExcelIngester"
                )

                # Complete framework execution
                self.fw_manager.complete_execution(context)

                # Log to our existing audit logger
                self.logger.log(
                    run_id        = self.run_id,
                    sheet_name    = sheet_name,
                    target_table  = target_table,
                    status        = "SUCCESS",
                    rows_ingested = inserted,
                    error_message = None
                )

                print(f"   ✅ SUCCESS | "
                      f"Inserted : {inserted} | "
                      f"Skipped  : {skipped} | "
                      f"Total    : {total_rows}")

                success_count  += 1
                total_inserted += inserted
                total_skipped  += skipped

            except Exception as e:
                # Fail framework execution
                self.fw_manager.fail_execution(context, e)

                # Log warning
                self.fw_manager.log_error(
                    context   = context,
                    event     = "INGESTION_FAILED",
                    message   = str(e)[:500],
                    component = "BronzeIngestionPipeline"
                )

                # Log to our existing audit logger
                self.logger.log(
                    run_id        = self.run_id,
                    sheet_name    = sheet_name,
                    target_table  = target_table,
                    status        = "FAILED",
                    rows_ingested = None,
                    error_message = str(e)[:500]
                )

                print(f"   ❌ FAILED | Error : {str(e)[:200]}")
                failure_count += 1

        # Final summary
        print("\n" + "=" * 65)
        print(f"🏁 Ingestion Complete | Run ID : {self.run_id}")
        print(f"   ✅ Success   : {success_count}")
        print(f"   ❌ Failed    : {failure_count}")
        print(f"   ➕ Inserted  : {total_inserted}")
        print(f"   ⏭️  Skipped   : {total_skipped}")


print("✅ BronzeIngestionPipeline class defined.")

# COMMAND ----------

# Cell 6 — Run the Pipeline

# Single trigger cell — creates the pipeline object and calls .run(). This is the only cell you need to re-run if you want to re-ingest everything.

pipeline = BronzeIngestionPipeline(
    catalog       = CATALOG,    
    audit_schema  = AUDIT_SCHEMA,
    sheet_config = SHEET_CONFIG    # ← directly from MongoDB
)

pipeline.run()

# COMMAND ----------

# Cell 7 — Sample Table Verification

class BronzeVerifier:
    """
    Spot checks a sample of bronze Delta tables.
    Confirms metadata columns exist and shows row counts.
    """

    def __init__(self, catalog, bronze_schema):
        self.catalog       = catalog
        self.bronze_schema = bronze_schema

    def verify_table(self, table_name):
        """
        Shows row count + sample rows for one table.
        """
        full_table = f"{self.catalog}.{self.bronze_schema}.{table_name}"

        print(f"\n{'='*60}")
        print(f"📋 Table : {full_table}")

        # Row count
        count = spark.read.table(full_table).count()
        print(f"   Rows  : {count}")

        # Check metadata columns exist
        columns = spark.read.table(full_table).columns
        metadata_cols = ["_ingested_at", "_source_file", "_sheet_name", "_run_id"]
        for col in metadata_cols:
            status = "✅" if col in columns else "❌ MISSING"
            print(f"   {status} {col}")

        # Show sample rows
        print(f"\n   Sample Data (2 rows) :")
        display(spark.read.table(full_table).limit(2))


    def verify_all_samples(self, table_list):
        """
        Loops through provided table names and verifies each.
        """
        print("🔍 Starting Bronze Table Verification...")

        for table in table_list:
            self.verify_table(table)

        print(f"\n{'='*60}")
        print(f"✅ Verification Complete — {len(table_list)} tables checked.")


# ── Define sample tables to check (one from each workbook) ──
sample_tables = [
    "lms_quiz_assessment",           # Learnsphere LMS
    "master_employee_hierarchy",     # Master Data
    "medisphere_doctor_visit",       # Medisphere
    "salespulse_daily_attendance",   # Sales Pulse
    "trackforce_manager_review"      # TrackForce CRM
]

# ── Run Verifier ─────────────────────────────────────────
verifier = BronzeVerifier(
    catalog       = CATALOG,
    bronze_schema = BRONZE_SCHEMA
)

verifier.verify_all_samples(sample_tables)

# COMMAND ----------

# Quick Verify — run this in any notebook

display(spark.sql(f"SHOW TABLES IN {CATALOG}.{BRONZE_SCHEMA}"))

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {CATALOG}.{AUDIT_SCHEMA}.ingestion_audit_log ORDER BY ingested_at"))

# COMMAND ----------

# Verify both audit systems

print("📋 Our Audit Log (ingestion_audit_log):")
display(
    spark.read
    .table("brickbuilder.audit.ingestion_audit_log")
    .orderBy("ingested_at")
    .limit(5)
)

print("📋 Framework Audit (pipeline_execution_audit):")
display(
    spark.read
    .table("brickbuilder.audit.pipeline_execution_audit")
    .orderBy("start_time")
    .limit(5)
)

print("📋 Framework Logs (pipeline_execution_logs):")
display(
    spark.read
    .table("brickbuilder.audit.pipeline_execution_logs")
    .orderBy("log_time")
    .limit(10)
)

# COMMAND ----------

# # Cell 7 — Delta Table Verification (One table per workbook)

# verification_tables = [
#     "lms_quiz_assessment",           # Learnsphere LMS
#     "master_employee_hierarchy",     # Master Data
#     "medisphere_doctor_visit",       # Medisphere
#     "salespulse_daily_attendance",   # Sales Pulse
#     "trackforce_manager_review"      # TrackForce CRM
# ]

# for table in verification_tables:
#     full_table = f"{CATALOG}.{BRONZE_SCHEMA}.{table}"
#     df = spark.read.table(full_table)

#     print(f"\n{'='*60}")
#     print(f"📋 {full_table}")
#     print(f"   Rows    : {df.count()}")
#     print(f"   Columns : {df.columns}")
#     display(df.limit(3))

# COMMAND ----------

# # Debug Cell — verify exact sheet names in the workbook

# import subprocess

# result = subprocess.run(
#     ['python3', '-c', f"""
# import zipfile
# with zipfile.ZipFile('/Volumes/fiction_care_lifesciences/bronze/raw/learnsphere_lms/Learnsphere LMS.xlsx') as z:
#     xl_files = [f for f in z.namelist() if 'sheet' in f.lower()]
#     print('Files:', xl_files)
    
#     # Read workbook.xml to get sheet names
#     with z.open('xl/workbook.xml') as wb:
#         content = wb.read().decode('utf-8')
#         import re
#         sheets = re.findall(r'name="([^"]+)"', content)
#         print('Sheet names:', sheets)
# """],
#     capture_output=True, text=True
# )
# print(result.stdout)
# print(result.stderr)

# COMMAND ----------

# # Debug Cell — correct index

# df_raw = (
#     spark.read
#     .format("excel")
#     .option("header",      "false")
#     .option("dataAddress", "Ayan_Quiz Assessment Data")
#     .option("inferSchema", "false")
#     .load(WORKBOOK_PATHS["learnsphere"])
# )

# # Extract header from index 0
# header_row_data = df_raw.collect()[0]
# new_headers = [str(val) if val is not None else f"col_{i}" 
#                for i, val in enumerate(header_row_data)]
# print(f"Headers found : {new_headers}")

# # Keep only rows after index 0
# from pyspark.sql.functions import monotonically_increasing_id
# df_indexed = df_raw.withColumn("_row_idx", monotonically_increasing_id())
# df_data = df_indexed.filter(df_indexed._row_idx > 0).drop("_row_idx")

# # Rename columns
# for old, new in zip(df_data.columns, new_headers):
#     df_data = df_data.withColumnRenamed(old, new)

# print(f"Columns : {df_data.columns}")
# print(f"Rows    : {df_data.count()}")
# display(df_data.limit(3))

# COMMAND ----------

# # Add new rows to lms_quiz_assessment CSV
# # New rows get modified_date = 2026-07-15 (after watermark 2026-06-15)

# from pyspark.sql import Row
# from pyspark.sql.types import StructType, StructField, StringType

# # Read existing CSV
# csv_path = f"{VOLUME_BASE}/pipeline_config/csv_sheets/lms_quiz_assessment"

# df_existing = (
#     spark.read
#     .format("csv")
#     .option("header", "true")
#     .load(csv_path)
# )

# print(f"Existing rows : {df_existing.count()}")
# print(f"Columns       : {df_existing.columns}")

# # Create 3 new rows with modified_date = 2026-07-15
# new_data = [
#     ("QZ201", "FSO081", "Cardio Excellence", "40", "36", "90",   "2026-07-15"),
#     ("QZ202", "DSM031", "Diabetes Therapy",  "35", "30", "85.7", "2026-07-15"),
#     ("QZ203", "ZSM011", "Product Knowledge", "50", "45", "90",   "2026-07-15"),
# ]

# new_df = spark.createDataFrame(
#     new_data,
#     schema = df_existing.columns
# )

# # Combine existing + new rows
# df_combined = df_existing.union(new_df)

# print(f"Combined rows : {df_combined.count()}")

# # Overwrite CSV
# (
#     df_combined.coalesce(1)
#     .write
#     .format("csv")
#     .option("header", "true")
#     .mode("overwrite")
#     .save(csv_path)
# )

# print(f"✅ CSV updated with 3 new rows | modified_date = 2026-07-15")