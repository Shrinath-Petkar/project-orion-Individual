# Databricks notebook source
# MAGIC %md
# MAGIC ##  Cell 1 — Markdown
# MAGIC ## 
# MAGIC ##  Project Orion — 03_bronze_audit_report
# MAGIC ##  Fiction Care Lifesciences | Bronze Layer
# MAGIC ## #
# MAGIC ##  Purpose : Reads the audit log Delta table and generates
# MAGIC ##             a clean summary report of the ingestion run.
# MAGIC ##             Shows per-sheet status, row counts, and any failures.
# MAGIC ## #
# MAGIC ##  Run this AFTER 02_ingest_excel_to_bronze completes.
# MAGIC ##  Author  : Shrinath Petkar | Bizmetric

# COMMAND ----------

# MAGIC %run "../config/config_notebook"

# COMMAND ----------

# Cell 2 — Load Config
print("✅ Config loaded successfully.")

# COMMAND ----------

# Cell 3 — Audit Reporter Class

from pyspark.sql.functions import col, count, sum, max, when

class AuditReporter:
    """
    Reads the ingestion_audit_log Delta table and
    generates a structured summary report.
    """

    def __init__(self, catalog, audit_schema, bronze_schema):
        self.audit_table  = f"{catalog}.{audit_schema}.ingestion_audit_log"
        self.bronze_schema = f"{catalog}.{bronze_schema}"

    def run(self):

        # Step 1 — Read audit log
        df_audit = spark.read.table(self.audit_table)

        if df_audit.count() == 0:
            print("⚠️  Audit log is empty. Run 02_ingest_excel_to_bronze first.")
            return

        # Step 2 — Get latest run_id
        latest_run = (
            df_audit
            .orderBy(col("ingested_at").desc())
            .limit(1)
            .collect()[0]["run_id"]
        )

        print(f"📊 Bronze Ingestion Audit Report")
        print(f"   Run ID : {latest_run}")
        print("=" * 70)

        # Step 3 — Filter for latest run
        df_run = df_audit.filter(col("run_id") == latest_run)

        # Step 4 — Overall summary
        total   = df_run.count()
        success = df_run.filter(col("status") == "SUCCESS").count()
        failed  = df_run.filter(col("status") == "FAILED").count()
        total_rows = df_run.agg(
            sum("rows_ingested")
        ).collect()[0][0]

        print(f"\n📌 Overall Summary")
        print(f"   Total Sheets  : {total}")
        print(f"   ✅ Success    : {success}")
        print(f"   ❌ Failed     : {failed}")
        print(f"   📦 Total Rows : {total_rows}")

        # Step 5 — Per sheet detail
        print(f"\n📋 Per Sheet Detail")
        print("-" * 70)
        print(f"{'Sheet':<45} {'Status':<10} {'Rows':>8}  {'Time'}")
        print("-" * 70)

        rows = df_run.orderBy("ingested_at").collect()
        for row in rows:
            status = "✅" if row["status"] == "SUCCESS" else "❌"
            rows_in = row["rows_ingested"] if row["rows_ingested"] else 0
            time    = str(row["ingested_at"]).split(".")[0]   # clean timestamp
            print(f"{row['sheet_name']:<45} {status:<10} {rows_in:>8}  {time}")

        # Step 6 — Show failures in detail if any
        if failed > 0:
            print(f"\n❌ Failed Sheets Detail")
            print("-" * 70)
            failed_rows = df_run.filter(col("status") == "FAILED").collect()
            for row in failed_rows:
                print(f"   Sheet : {row['sheet_name']}")
                print(f"   Error : {row['error_message']}")
                print()

        print("=" * 70)
        print(f"✅ Audit Report Complete.")


print("✅ AuditReporter class defined.")

# COMMAND ----------

# Cell 4 — Run Audit Report

# Step 1 — Print text summary
reporter = AuditReporter(
    catalog       = CATALOG,
    audit_schema  = AUDIT_SCHEMA,
    bronze_schema = BRONZE_SCHEMA
)

reporter.run()

# Step 2 — Visual audit table (all runs)
print("\n📊 Full Audit Log (All Runs) :")
display(
    spark.read.table(f"{CATALOG}.{AUDIT_SCHEMA}.ingestion_audit_log")
    .orderBy(col("ingested_at").desc())
)

# COMMAND ----------

# Check Watermark Table

display(
    spark.read.table(f"{CATALOG}.{AUDIT_SCHEMA}.ingestion_watermark")
    .orderBy("last_run_at")
)