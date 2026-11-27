# Databricks notebook source
# Check if DLT is available
try:
    import dlt
    print("✅ DLT available")
except ImportError:
    print("❌ DLT not available — use regular PySpark")

# COMMAND ----------

import dlt
print("✅ DLT available")

# COMMAND ----------

display(spark.table("brickbuilder.bronze.lms_quiz_assessment").limit(5))

# COMMAND ----------

spark.sql("DROP TABLE IF EXISTS brickbuilder.silver.lms_quiz_assessment")

# COMMAND ----------

from pyspark.sql import functions as F

# Pick one existing row and break it
spark.sql("""
    UPDATE brickbuilder.bronze.lms_quiz_assessment
    SET correct_answers = 999
    WHERE quiz_id = 'QZ003'
""")

# COMMAND ----------

spark.sql("""
    UPDATE brickbuilder.bronze.lms_quiz_assessment
    SET correct_answers = 20
    WHERE quiz_id = 'QZ003'
""")

# COMMAND ----------

display(spark.table("brickbuilder.bronze.lms_certification_tracker").limit(5))

# COMMAND ----------

# MAGIC %sql
# MAGIC UPDATE brickbuilder.bronze.lms_quiz_assessment
# MAGIC SET correct_answers = 20
# MAGIC WHERE quiz_id = 'QZ003'

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from brickbuilder.bronze.lms_quiz_assessment
# MAGIC where quiz_id = 'QZ003'

# COMMAND ----------

display(spark.table("brickbuilder.bronze.lms_learning_attendance").limit(5))

# COMMAND ----------

display(spark.table("brickbuilder.bronze.lms_coaching_effectiveness").limit(5))

# COMMAND ----------

display(spark.table("brickbuilder.bronze.lms_login_activity").limit(5))

# COMMAND ----------

display(spark.table("brickbuilder.silver.lms_coaching_effectiveness"))

# COMMAND ----------

# Cell 2 — Install pymongo

%pip install pymongo dnspython

dbutils.library.restartPython()

# COMMAND ----------

# DBTITLE 1,Scratch cell — inspect dq_checks collection fully
# ============================================================
# Scratch cell — inspect dq_checks collection fully
# Run this in a regular notebook (not the DLT pipeline file)
# ============================================================

from pymongo import MongoClient
import json

CONNECTION_STRING = dbutils.secrets.get(
    scope = "project_orion",
    key   = "mongo_connection_string"
)

client = MongoClient(CONNECTION_STRING)
db = client["project_orion"]

# 1. What check_types exist across the whole collection?
distinct_check_types = db["dq_checks"].distinct("dq_checks.check_type")
print("=" * 60)
print("DISTINCT CHECK TYPES FOUND:")
print("=" * 60)
for ct in distinct_check_types:
    print(f"  - {ct}")

# 2. One sample document per check_type, so we see the exact
#    'parameters' shape for each — this is what our rule builder
#    needs to map correctly.
print("\n" + "=" * 60)
print("SAMPLE DOCUMENT PER CHECK TYPE:")
print("=" * 60)
for ct in distinct_check_types:
    sample = db["dq_checks"].find_one({"dq_checks.check_type": ct})
    print(f"\n--- check_type: {ct} ---")
    print(json.dumps(sample, indent=2, default=str))

# 3. Full breakdown: which tables + columns have which check_types
#    (compact view, easier to screenshot/scroll than full documents)
print("\n" + "=" * 60)
print("TABLE / COLUMN / CHECK_TYPE MATRIX:")
print("=" * 60)
all_docs = list(db["dq_checks"].find({}))
for doc in all_docs:
    table = doc.get("table_name")
    column = doc.get("column_name")
    for check in doc.get("dq_checks", []):
        print(f"{table:35s} | {column:25s} | {check.get('check_type'):15s} | active={check.get('is_active')} | params={check.get('parameters')}")

# COMMAND ----------

tables_to_drop = [
    "lms_quiz_assessment_raw", "lms_quiz_assessment", "lms_quiz_assessment_quarantine",
    "lms_certification_tracker_raw", "lms_certification_tracker", "lms_certification_tracker_quarantine",
    "lms_learning_attendance_raw", "lms_learning_attendance", "lms_learning_attendance_quarantine",
    "lms_coaching_effectiveness_raw", "lms_coaching_effectiveness", "lms_coaching_effectiveness_quarantine",
    "lms_login_activity_raw", "lms_login_activity", "lms_login_activity_quarantine",
]

for t in tables_to_drop:
    spark.sql(f"DROP TABLE IF EXISTS brickbuilder.silver.{t}")
    print(f"Dropped: {t}")

# COMMAND ----------

# DBTITLE 1,Create secret scope via API (scratch)
import requests

DATABRICKS_HOST = "https://dbc-3b393574-ebd3.cloud.databricks.com"  # from your browser's address bar
DATABRICKS_TOKEN = "<REDACTED — store tokens in a Databricks secret, never in code>"

response = requests.post(
    f"{DATABRICKS_HOST}/api/2.0/secrets/scopes/create",
    headers={"Authorization": f"Bearer {DATABRICKS_TOKEN}"},
    json={"scope": "project_orion"}
)
print(response.status_code, response.text)

# COMMAND ----------

# DBTITLE 1,Store secret via API (scratch)
import requests

DATABRICKS_HOST = "https://dbc-3b393574-ebd3.cloud.databricks.com"
DATABRICKS_TOKEN = "<REDACTED — store tokens in a Databricks secret, never in code>"

# Use the REAL connection string — the one from your original Bronze config_notebook,
# with the actual password (URL-encoded if it contains special characters like #)
mongo_connection_string = dbutils.secrets.get(scope="project_orion", key="mongo_connection_string")

response = requests.post(
    f"{DATABRICKS_HOST}/api/2.0/secrets/put",
    headers={"Authorization": f"Bearer {DATABRICKS_TOKEN}"},
    json={
        "scope": "project_orion",
        "key": "mongo_connection_string",
        "string_value": mongo_connection_string
    }
)
print(response.status_code, response.text)

# COMMAND ----------

for s in dbutils.secrets.list("project_orion"):
    print(s.key)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS brickbuilder.silver_quarantine;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS brickbuilder.silver_staging;

# COMMAND ----------

raw_tables = [
    "lms_quiz_assessment_raw", "lms_certification_tracker_raw", "lms_learning_attendance_raw",
    "lms_coaching_effectiveness_raw", "lms_login_activity_raw", "lms_skill_matrix_raw",
    "master_employee_hierarchy_raw", "master_marketing_execution_raw", "master_training_compliance_raw",
    "master_crm_visit_raw", "master_primary_sales_raw",
    "medisphere_doctor_visit_raw", "medisphere_fso_performance_raw", "medisphere_mtp_raw",
    "medisphere_sample_distribution_raw", "medisphere_prescription_rx_raw",
    "salespulse_mobile_visit_raw", "salespulse_daily_attendance_raw", "salespulse_geo_tracking_raw",
    "salespulse_digital_detailing_raw", "salespulse_app_sync_logs_raw", "salespulse_route_optimization_raw",
    "trackforce_retailer_chemist_raw", "trackforce_geo_validation_raw", "trackforce_manager_review_raw",
]
for t in raw_tables:
    spark.sql(f"DROP TABLE IF EXISTS brickbuilder.silver.{t}")
print("Cleaned up old raw tables from silver schema")

# COMMAND ----------

from pymongo import MongoClient
from bson import ObjectId

client = MongoClient(dbutils.secrets.get(scope="project_orion", key="mongo_connection_string"))
db = client["project_orion"]

# check_in document
db["dq_checks"].update_one(
    {"_id": ObjectId("6a5a191781c8944095142417")},
    {"$set": {
        "dq_checks.0.check_type": "not_null_unless",
        "dq_checks.0.parameters": {
            "skip_column": "attendance_status",
            "skip_values": ["Absent"]
        }
    }}
)

# check_out document
db["dq_checks"].update_one(
    {"_id": ObjectId("6a5a191781c8944095142418")},
    {"$set": {
        "dq_checks.0.check_type": "not_null_unless",
        "dq_checks.0.parameters": {
            "skip_column": "attendance_status",
            "skip_values": ["Absent"]
        }
    }}
)

# Verify both landed correctly
for doc in db["dq_checks"].find({"_id": {"$in": [ObjectId("6a5a191781c8944095142417"), ObjectId("6a5a191781c8944095142418")]}}):
    print(doc["column_name"], "->", doc["dq_checks"][0])

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from brickbuilder.bronze.medisphere_mtp;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT territory, month, COUNT(*) c
# MAGIC FROM brickbuilder.silver.master_primary_sales
# MAGIC GROUP BY territory, month
# MAGIC HAVING COUNT(*) > 1

# COMMAND ----------

