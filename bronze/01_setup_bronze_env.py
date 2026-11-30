# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 1 — Markdown
# MAGIC ## 
# MAGIC ## Project Orion — 01_setup_bronze_env
# MAGIC ## Fiction Care Lifesciences | Bronze Layer
# MAGIC ## #
# MAGIC ## Purpose : One-time setup notebook.
# MAGIC ##             - Creates bronze, config, audit schemas
# MAGIC ##             - Creates sheet config Delta table
# MAGIC ##             - Creates audit log Delta table
# MAGIC ## #
# MAGIC ##  Run this ONCE before running any other notebook.
# MAGIC ##  Author  : Shrinath Petkar | Bizmetric

# COMMAND ----------

# MAGIC %run "../config/config_notebook"

# COMMAND ----------

# Cell 3 — Create Schemas

class SchemaSetup:
    """
    Responsible for creating all required schemas
    in the Unity Catalog for Project Orion.
    """

    def __init__(self, catalog, schemas):
        self.catalog  = catalog
        self.schemas  = schemas   # list of schema names

    def create_all(self):
        # Set catalog first
        spark.sql(f"USE CATALOG {self.catalog}")
        print(f"✅ Using catalog : {self.catalog}")
        
        for schema in self.schemas:
            spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
            print(f"✅ Schema ready : {self.catalog}.{schema}")


# ── Run Schema Setup ─────────────────────────────────────
schemas_to_create = [BRONZE_SCHEMA, AUDIT_SCHEMA]

schema_setup = SchemaSetup(
    catalog = CATALOG,
    schemas = schemas_to_create
)

schema_setup.create_all()

# COMMAND ----------

# DBTITLE 1,Cell 4 — Create Audit Log Delta Table
# Cell 5 — Create Audit Log Delta Table

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType

class AuditTableSetup:
    """
    Creates the ingestion_audit_log Delta table
    in the audit schema.
    One row per sheet per ingestion run.
    """

    def __init__(self, catalog, audit_schema):
        self.catalog       = catalog
        self.audit_schema  = audit_schema
        self.table_name    = f"{catalog}.{audit_schema}.ingestion_audit_log"

    def create_table(self):

        audit_schema = StructType([
            StructField("run_id",          StringType(),   False),  # unique run identifier
            StructField("sheet_name",      StringType(),   False),  # which sheet
            StructField("target_table",    StringType(),   False),  # which Delta table
            StructField("status",          StringType(),   False),  # SUCCESS / FAILED
            StructField("rows_ingested",   IntegerType(),  True),   # row count
            StructField("error_message",   StringType(),   True),   # null if success
            StructField("ingested_at",     TimestampType(),False),  # timestamp
        ])

        # Create only if missing — never wipe existing audit history
        # (this notebook runs as the first task of every job run)
        if not spark.catalog.tableExists(self.table_name):
            empty_df = spark.createDataFrame([], audit_schema)

            (
                empty_df.write
                .format("delta")
                .mode("overwrite")
                .saveAsTable(self.table_name)
            )

            print(f"✅ Audit log table created : {self.table_name}")
            print(f"   Columns : run_id | sheet_name | target_table | status | rows_ingested | error_message | ingested_at")
        else:
            print(f"✅ Audit log table exists — existing data preserved : {self.table_name}")


# ── Run Audit Table Setup ────────────────────────────────
audit_table_setup = AuditTableSetup(
    catalog      = CATALOG,
    audit_schema = AUDIT_SCHEMA
)

audit_table_setup.create_table()

# COMMAND ----------

# # Run this in a new cell — drop old watermark table

# spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{AUDIT_SCHEMA}.ingestion_watermark")
# print("✅ Old watermark table dropped.")

# COMMAND ----------

# DBTITLE 1,Cell 6 — Create Ingestion Watermark Table
# Cell 5 — Create Ingestion Watermark Table

from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, TimestampType, DateType
)

class WatermarkTableSetup:
    """
    Creates ingestion_watermark Delta table in audit schema.

    One row per sheet — tracks last successful ingestion.

    Columns:
        sheet_name            → which sheet
        target_table          → which Delta table
        last_run_id           → last successful run ID
        last_watermark_value  → max(modified_date) from last run
        rows_inserted         → new rows added in last run
        rows_skipped          → unchanged rows in last run
        total_rows            → total rows in Delta after last run
        last_run_at           → timestamp of last successful run
    """

    def __init__(self, catalog, audit_schema):
        self.table_name = f"{catalog}.{audit_schema}.ingestion_watermark"

    def create_table(self):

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

        # Create only if missing — never wipe existing watermarks
        # (this notebook runs as the first task of every job run)
        if not spark.catalog.tableExists(self.table_name):
            empty_df = spark.createDataFrame([], watermark_schema)

            (
                empty_df.write
                .format("delta")
                .mode("overwrite")
                .saveAsTable(self.table_name)
            )

            print(f"✅ Watermark table created : {self.table_name}")
            print(f"   Columns :")
            print(f"   sheet_name | target_table | last_run_id |")
            print(f"   last_watermark_value | rows_inserted |")
            print(f"   rows_skipped | total_rows | last_run_at")
        else:
            print(f"✅ Watermark table exists — existing data preserved : {self.table_name}")


# ── Run ───────────────────────────────────────────────────
watermark_setup = WatermarkTableSetup(
    catalog      = CATALOG,
    audit_schema = AUDIT_SCHEMA
)

watermark_setup.create_table()

print("\n🎉 Environment setup complete. Ready for incremental ingestion.")

# COMMAND ----------

# # Cell 4 — Create Config Delta Table

# from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# class ConfigTableSetup:
#     """
#     Creates the sheet_ingestion_config Delta table
#     in the config schema from SHEET_CONFIG list.

#     Columns:
#         workbook_path    → full path to Excel file
#         sheet_name       → exact sheet name in Excel
#         target_table     → full Delta table name
#         header_row       → header row number in Excel
#         watermark_column → column used for incremental
#         csv_path         → path to CSV file in Volume
#     """

#     def __init__(self, catalog, config_schema, sheet_config):
#         self.catalog       = catalog
#         self.config_schema = config_schema
#         self.sheet_config  = sheet_config
#         self.table_name    = (
#             f"{catalog}.{config_schema}.sheet_ingestion_config"
#         )

#     def create_table(self):

#         # Updated schema with new columns
#         config_schema = StructType([
#             StructField("workbook_path",    StringType(),  False),
#             StructField("sheet_name",       StringType(),  False),
#             StructField("target_table",     StringType(),  False),
#             StructField("header_row",       IntegerType(), False),
#             StructField("watermark_column", StringType(),  True),
#             StructField("csv_path",         StringType(),  True),
#         ])

#         # Convert SHEET_CONFIG to rows
#         config_rows = [
#             (
#                 entry["workbook_path"],
#                 entry["sheet_name"],
#                 entry["target_table"],
#                 entry["header_row"],
#                 entry.get("watermark_column", "modified_date"),
#                 entry.get("csv_path", None)
#             )
#             for entry in self.sheet_config
#         ]

#         # Create DataFrame
#         config_df = spark.createDataFrame(
#             config_rows,
#             schema = config_schema
#         )

#         # Drop old table first — schema changed
#         spark.sql(
#             f"DROP TABLE IF EXISTS {self.table_name}"
#         )

#         # Write as Delta table
#         (
#             config_df.write
#             .format("delta")
#             .mode("overwrite")
#             .option("overwriteSchema", "true")
#             .saveAsTable(self.table_name)
#         )

#         print(f"✅ Config table created : {self.table_name}")
#         print(f"   Total sheets    : {config_df.count()}")
#         print(f"   Columns         : {config_df.columns}")


# # ── Run Config Table Setup ────────────────────────────────
# config_table_setup = ConfigTableSetup(
#     catalog       = CATALOG,
#     config_schema = CONFIG_SCHEMA,
#     sheet_config  = SHEET_CONFIG
# )

# config_table_setup.create_table()