# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC ##  Cell 1 — Markdown
# MAGIC ## 
# MAGIC ##  Project Orion — 00_reset_bronze
# MAGIC ##  Fiction Care Lifesciences | Bronze Layer
# MAGIC ## #
# MAGIC ##  Purpose : Drops all 25 bronze Delta tables and clears
# MAGIC ##             the audit log for a completely fresh pipeline run.
# MAGIC ## #
# MAGIC ##  ⚠️  WARNING : This deletes all ingested data.
# MAGIC ##                Only run this when a full reload is needed.
# MAGIC ## #
# MAGIC ##  Author  : Shrinath Petkar | Bizmetric

# COMMAND ----------

# MAGIC %run "../config/config_notebook"

# COMMAND ----------

# Cell 3 — Upgraded BronzeReset Class

class BronzeReset:
    """
    Complete reset utility for Bronze Layer.
    
    Resets:
    1. All 25 Bronze Delta tables
    2. ingestion_audit_log
    3. ingestion_watermark
    4. pipeline_execution_audit (framework)
    5. pipeline_execution_logs (framework)
    6. config.sheet_ingestion_config (if exists)
    """

    def __init__(self, catalog, bronze_schema,
                 config_schema, audit_schema, sheet_config):
        self.catalog        = catalog
        self.bronze_schema  = bronze_schema
        self.config_schema  = config_schema
        self.audit_schema   = audit_schema
        self.sheet_config   = sheet_config

        # All audit tables
        self.audit_table          = f"{catalog}.{audit_schema}.ingestion_audit_log"
        self.watermark_table      = f"{catalog}.{audit_schema}.ingestion_watermark"
        self.fw_audit_table       = f"{catalog}.{audit_schema}.pipeline_execution_audit"
        self.fw_log_table         = f"{catalog}.{audit_schema}.pipeline_execution_logs"
        self.config_table         = f"{catalog}.{config_schema}.sheet_ingestion_config"

    def _drop_bronze_tables(self):
        """
        Drops all 25 Bronze Delta tables.
        """
        print("\n📦 Step 1 — Dropping Bronze Delta Tables")
        print("-" * 60)

        dropped = 0
        skipped = 0

        for entry in self.sheet_config:
            table = entry["target_table"]
            try:
                spark.sql(f"DROP TABLE IF EXISTS {table}")
                print(f"   🗑️  Dropped : {table}")
                dropped += 1
            except Exception as e:
                print(f"   ⚠️  Skipped : {table}")
                print(f"       Reason  : {str(e)[:100]}")
                skipped += 1

        print(f"\n   ✅ Dropped : {dropped} | ⚠️  Skipped : {skipped}")
        return dropped, skipped

    def _truncate_audit_tables(self):
        """
        Truncates all audit and log tables.
        Keeps table structure intact.
        """
        print("\n📋 Step 2 — Clearing Audit Tables")
        print("-" * 60)

        audit_tables = [
            (self.audit_table,     "ingestion_audit_log"),
            (self.watermark_table, "ingestion_watermark"),
            (self.fw_audit_table,  "pipeline_execution_audit"),
            (self.fw_log_table,    "pipeline_execution_logs"),
        ]

        for table, name in audit_tables:
            try:
                spark.sql(f"TRUNCATE TABLE {table}")
                print(f"   🗑️  Cleared : {name}")
            except Exception as e:
                print(f"   ⚠️  Skipped : {name}")
                print(f"       Reason  : {str(e)[:100]}")

    def _drop_config_table(self):
        """
        Drops config Delta table if it exists.
        """
        print("\n⚙️  Step 3 — Dropping Config Table")
        print("-" * 60)

        try:
            spark.sql(f"DROP TABLE IF EXISTS {self.config_table}")
            print(f"   🗑️  Dropped : {self.config_table}")
        except Exception as e:
            print(f"   ⚠️  Skipped : {self.config_table}")
            print(f"       Reason  : {str(e)[:100]}")

    def reset(self, drop_config=False):
        """
        Executes full bronze reset.

        Parameters:
            drop_config : bool
                True  → also drops config Delta table
                False → keeps config table (default)
        """
        print("⚠️  Starting Full Bronze Reset...")
        print("=" * 60)

        # Step 1 — Drop bronze tables
        dropped, skipped = self._drop_bronze_tables()

        # Step 2 — Clear audit tables
        self._truncate_audit_tables()

        # Step 3 — Drop config table (optional)
        if drop_config:
            self._drop_config_table()
        else:
            print(f"\n⚙️  Step 3 — Config table kept (drop_config=False)")

        # Final summary
        print("\n" + "=" * 60)
        print(f"✅ Reset Complete")
        print(f"   🗑️  Bronze tables dropped : {dropped}")
        print(f"   ⚠️  Bronze tables skipped : {skipped}")
        print(f"   🗑️  Audit tables cleared  : 4")
        print(f"   ⚙️  Config table dropped  : {drop_config}")
        print(f"\n▶️  You can now run 02_ingest_excel_to_bronze for fresh load.")


print("✅ BronzeReset class defined.")

# COMMAND ----------

# Cell 4 — Run Reset

# Safety flag — must set to True to proceed
CONFIRM_RESET = True      # ← change to True when needed
DROP_CONFIG   = True      # ← change to True to also drop config table

if CONFIRM_RESET:
    reset = BronzeReset(
        catalog       = CATALOG,
        bronze_schema = BRONZE_SCHEMA,
        config_schema = CONFIG_SCHEMA,
        audit_schema  = AUDIT_SCHEMA,
        sheet_config  = SHEET_CONFIG
    )
    reset.reset(drop_config=DROP_CONFIG)
else:
    print("⛔ Reset not triggered.")
    print("   Set CONFIRM_RESET = True to proceed.")
    print("   Set DROP_CONFIG   = True to also drop config table.")