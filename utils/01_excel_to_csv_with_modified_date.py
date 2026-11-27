# Databricks notebook source
# MAGIC %md
# MAGIC ###  Cell 1 — Markdown
# MAGIC ### 
# MAGIC ###  Project Orion — 01_excel_to_csv_with_modified_date
# MAGIC ###  Fiction Care Lifesciences | Bronze Layer
# MAGIC ### #
# MAGIC ###  Purpose : Reads all 25 Excel sheets via Spark,
# MAGIC ###             adds modified_date column proportionally,
# MAGIC ###             writes each sheet as CSV to Volume.
# MAGIC ### #
# MAGIC ###  Cluster : cs_databricks_hackathon (All Purpose Compute)
# MAGIC ###  Run     : Once manually before incremental ingestion.
# MAGIC ### #
# MAGIC ###  Author  : Shrinath Petkar | Bizmetric

# COMMAND ----------

# MAGIC %run "../config/config_notebook"

# COMMAND ----------

# CSV output base path
CSV_BASE_PATH = f"{VOLUME_BASE}/pipeline_config/csv_sheets"

print(f"✅ Config loaded.")
print(f"   CSV output path : {CSV_BASE_PATH}")

# COMMAND ----------

# Cell 3 — ExcelToCsvConverter Class

from pyspark.sql.functions import (
    monotonically_increasing_id,
    lit, floor, when, col
)
from pyspark.sql.types import StringType

class ExcelToCsvConverter:
    """
    Reads each Excel sheet via spark.read.format('excel'),
    adds modified_date column proportionally based on
    row count, and writes as CSV to Volume.

    Date distribution:
        Divides each sheet into 6 equal groups.
        Every sheet uses all 6 dates evenly.

    Example (25 rows, group size = 4):
        Rows 1-4   → 2026-01-15
        Rows 5-8   → 2026-02-15
        Rows 9-12  → 2026-03-15
        Rows 13-16 → 2026-04-15
        Rows 17-20 → 2026-05-15
        Rows 21-25 → 2026-06-15
    """

    # 6 date groups
    DATE_GROUPS = [
        "2026-01-15",
        "2026-02-15",
        "2026-03-15",
        "2026-04-15",
        "2026-05-15",
        "2026-06-15",
    ]

    def __init__(self, spark_session, csv_base_path):
        self.spark         = spark_session
        self.csv_base_path = csv_base_path

    def _read_excel_sheet(self, workbook_path, sheet_name):
        """
        Reads one Excel sheet using spark.read.format('excel').
        Extracts headers manually from row index 0.
        Returns clean DataFrame.
        """
        import re

        # Read raw — no header
        df_raw = (
            self.spark.read
            .format("excel")
            .option("header",      "false")
            .option("dataAddress", sheet_name)
            .option("inferSchema", "false")
            .load(workbook_path)
        )

        # Extract headers from index 0
        header_data = df_raw.collect()[0]
        new_headers = [
            str(val) if val is not None else f"col_{i}"
            for i, val in enumerate(header_data)
        ]

        # Filter out header row
        df_indexed = df_raw.withColumn(
            "_row_idx", monotonically_increasing_id()
        )
        df_data = (
            df_indexed
            .filter(df_indexed._row_idx > 0)
            .drop("_row_idx")
        )

        # Rename columns
        for old, new in zip(df_data.columns, new_headers):
            df_data = df_data.withColumnRenamed(old, new)

        # Drop unnamed columns
        cols_to_keep = [
            c for c in df_data.columns
            if not c.startswith("col_")
        ]
        df_data = df_data.select(cols_to_keep)

        # Sanitize column names
        clean_cols = []
        for c in df_data.columns:
            new_c = c.lower()
            new_c = new_c.replace("#", "_")
            new_c = new_c.replace("/", "_")
            new_c = re.sub(r'[^a-z0-9_]', '_', new_c)
            new_c = re.sub(r'_+', '_', new_c)
            new_c = new_c.strip('_')
            clean_cols.append(new_c)

        for old, new in zip(df_data.columns, clean_cols):
            df_data = df_data.withColumnRenamed(old, new)

        return df_data

    def _add_modified_date(self, df):
        """
        Adds modified_date column proportionally.
        Divides rows into 6 equal groups.
        Each group gets a different date.
        """
        total_rows = df.count()
        group_size = max(1, total_rows // len(self.DATE_GROUPS))

        print(f"      Total rows : {total_rows}")
        print(f"      Group size : {group_size} rows per date")

        # Add row index
        df = df.withColumn(
            "_row_idx", monotonically_increasing_id()
        )

        # Compute group index (0 to 5)
        df = df.withColumn(
            "_group_idx",
            floor(col("_row_idx") / group_size)
                .cast("integer")
        )

        # Cap group index at 5 (max date group)
        df = df.withColumn(
            "_group_idx",
            when(col("_group_idx") > 5, 5)
            .otherwise(col("_group_idx"))
        )

        # Map group index to date
        date_map = {i: d for i, d in enumerate(self.DATE_GROUPS)}

        # Apply date mapping using when/otherwise chain
        date_col = when(
            col("_group_idx") == 0, self.DATE_GROUPS[0]
        )
        for i in range(1, len(self.DATE_GROUPS)):
            date_col = date_col.when(
                col("_group_idx") == i, self.DATE_GROUPS[i]
            )
        date_col = date_col.otherwise(self.DATE_GROUPS[-1])

        df = df.withColumn("modified_date", date_col)

        # Drop helper columns
        df = df.drop("_row_idx", "_group_idx")

        return df

    def _write_csv(self, df, csv_path):
        """
        Writes DataFrame as single CSV file to Volume.
        coalesce(1) ensures one file not multiple parts.
        """
        (
            df.coalesce(1)
            .write
            .format("csv")
            .option("header", "true")
            .mode("overwrite")
            .save(csv_path)
        )

    def convert_sheet(self, workbook_path, sheet_name, target_table):
        """
        Converts one Excel sheet to CSV with modified_date.
        Returns CSV path.
        """
        # Build CSV output path from table name
        table_short_name = target_table.split(".")[-1]
        csv_path         = f"{self.csv_base_path}/{table_short_name}"

        print(f"\n   📄 Sheet : {sheet_name}")
        print(f"      CSV   : {csv_path}")

        # Step 1 — Read Excel sheet
        df = self._read_excel_sheet(workbook_path, sheet_name)

        # Step 2 — Add modified_date
        df = self._add_modified_date(df)

        # Step 3 — Write CSV
        self._write_csv(df, csv_path)

        print(f"      ✅ CSV written successfully")

        return csv_path

    def convert_all(self, sheet_config):
        """
        Converts all 25 sheets to CSV.
        """
        print("🚀 Converting all Excel sheets to CSV...")
        print("=" * 65)

        success = 0
        failed  = 0

        for entry in sheet_config:
            workbook_path = entry["workbook_path"]
            sheet_name    = entry["sheet_name"]
            target_table  = entry["target_table"]

            try:
                self.convert_sheet(
                    workbook_path = workbook_path,
                    sheet_name    = sheet_name,
                    target_table  = target_table
                )
                success += 1

            except Exception as e:
                print(f"      ❌ FAILED : {sheet_name}")
                print(f"         Error  : {str(e)[:200]}")
                failed += 1

        print("\n" + "=" * 65)
        print(f"✅ Conversion Complete")
        print(f"   ✅ Success : {success}")
        print(f"   ❌ Failed  : {failed}")
        print(f"   📁 CSV Location : {self.csv_base_path}")


print("✅ ExcelToCsvConverter class defined.")

# COMMAND ----------

# Cell 4 — Run Converter

converter = ExcelToCsvConverter(
    spark_session = spark,
    csv_base_path = CSV_BASE_PATH
)

converter.convert_all(SHEET_CONFIG)

# COMMAND ----------

# # Cell 5 — Verify CSVs

# print("🔍 Verifying CSV files...")
# print("=" * 65)

# csv_files = dbutils.fs.ls(CSV_BASE_PATH)
# print(f"   Total folders : {len(csv_files)}")

# for f in csv_files:
#     print(f"   📁 {f.name}")

# # Spot check — read one CSV and verify modified_date
# print(f"\n📋 Spot check — lms_quiz_assessment")

# csv_folder = f"{CSV_BASE_PATH}/lms_quiz_assessment"
# csv_files_inner = [
#     f.path for f in dbutils.fs.ls(csv_folder)
#     if f.name.endswith(".csv")
# ]

# df_check = spark.read.format("csv") \
#     .option("header", "true") \
#     .load(csv_files_inner[0])

# print(f"   Columns : {df_check.columns}")
# print(f"   Rows    : {df_check.count()}")
# display(df_check.select("quiz_id", "employee_id", "modified_date").limit(6))

# COMMAND ----------

# # Update sheet_config.csv — point to CSV paths

# csv_content = """workbook_key,sheet_name,target_table,header_row,watermark_column,csv_path
# learnsphere,Ayan_Quiz Assessment Data,lms_quiz_assessment,2,modified_date,{base}/lms_quiz_assessment
# learnsphere,Ayan_Learning Attendance Data,lms_learning_attendance,2,modified_date,{base}/lms_learning_attendance
# learnsphere,Ayan_Certification Tracker,lms_certification_tracker,2,modified_date,{base}/lms_certification_tracker
# learnsphere,AyanCoaching Effectiveness Data,lms_coaching_effectiveness,2,modified_date,{base}/lms_coaching_effectiveness
# learnsphere,Ayan_LMS Login Activity,lms_login_activity,2,modified_date,{base}/lms_login_activity
# learnsphere,Ayan_Skill Matrix Data,lms_skill_matrix,2,modified_date,{base}/lms_skill_matrix
# master_data,Ayan_employee_hierarchy,master_employee_hierarchy,2,modified_date,{base}/master_employee_hierarchy
# master_data,Ayan_marketing_execution_data,master_marketing_execution,2,modified_date,{base}/master_marketing_execution
# master_data,Ayan_training_compliance data,master_training_compliance,2,modified_date,{base}/master_training_compliance
# master_data,Ayan_crm_visit_data,master_crm_visit,2,modified_date,{base}/master_crm_visit
# master_data,Ayan_primary sales data,master_primary_sales,2,modified_date,{base}/master_primary_sales
# medisphere,Doctor Visit Data,medisphere_doctor_visit,2,modified_date,{base}/medisphere_doctor_visit
# medisphere,FSO Performance Snapshot,medisphere_fso_performance,2,modified_date,{base}/medisphere_fso_performance
# medisphere,Monthly Tour Plan (MTP) Data,medisphere_mtp,2,modified_date,{base}/medisphere_mtp
# medisphere,Sample Distribution Data,medisphere_sample_distribution,2,modified_date,{base}/medisphere_sample_distribution
# medisphere,Prescription RX Data,medisphere_prescription_rx,2,modified_date,{base}/medisphere_prescription_rx
# sales_pulse,Daily Attendance Data,salespulse_daily_attendance,2,modified_date,{base}/salespulse_daily_attendance
# sales_pulse,Mobile Visit Activity Log,salespulse_mobile_visit,2,modified_date,{base}/salespulse_mobile_visit
# sales_pulse,Geo-Tracking Data,salespulse_geo_tracking,2,modified_date,{base}/salespulse_geo_tracking
# sales_pulse,Digital Detailing Activity,salespulse_digital_detailing,2,modified_date,{base}/salespulse_digital_detailing
# sales_pulse,Mobile App Sync Logs,salespulse_app_sync_logs,2,modified_date,{base}/salespulse_app_sync_logs
# sales_pulse,Route Optimization Data,salespulse_route_optimization,2,modified_date,{base}/salespulse_route_optimization
# trackforce,Retailer Chemist Data,trackforce_retailer_chemist,2,modified_date,{base}/trackforce_retailer_chemist
# trackforce,Geo-Validation Data,trackforce_geo_validation,2,modified_date,{base}/trackforce_geo_validation
# trackforce,Manager Review Data,trackforce_manager_review,2,modified_date,{base}/trackforce_manager_review""".format(
#     base=f"{VOLUME_BASE}/pipeline_config/csv_sheets"
# )

# config_path = f"{VOLUME_BASE}/pipeline_config"

# dbutils.fs.put(
#     f"{config_path}/sheet_config.csv",
#     csv_content,
#     overwrite=True
# )

# print("✅ sheet_config.csv updated with csv_path column")

# # Verify
# df_check = (
#     spark.read
#     .format("csv")
#     .option("header", "true")
#     .load(f"{config_path}/sheet_config.csv")
# )

# print(f"   Columns : {df_check.columns}")
# print(f"   Rows    : {df_check.count()}")
# display(df_check)