# Databricks notebook source
# MAGIC %md
# MAGIC ###   Cell 1 — Markdown
# MAGIC ###  
# MAGIC ###   Project Orion — Config Notebook
# MAGIC ###   Fiction Care Lifesciences | Bronze Layer
# MAGIC ###  #
# MAGIC ###   Purpose : Fully dynamic and parameterized config notebook.
# MAGIC ###              - Widgets for all environment settings
# MAGIC ###              - Workbook registry for folder and filename mapping
# MAGIC ###              - Reads sheet_config.csv from Volume dynamically
# MAGIC ###              - Builds SHEET_CONFIG list for ingestion pipeline
# MAGIC ###  #
# MAGIC ###   Usage   : %run ./config/config_notebook from any bronze notebook
# MAGIC ###              OR pass parameters via Databricks Job
# MAGIC ###  #
# MAGIC ###   Author  : Shrinath Petkar | Bizmetric

# COMMAND ----------

# Cell 2 — Install pymongo

%pip install pymongo dnspython

# dbutils.library.restartPython()

# COMMAND ----------

# Cell 2 — Widgets (All Environment Settings)

# ── Remove old widgets ────────────────────────────────────
dbutils.widgets.removeAll()

# ── Create Widgets ────────────────────────────────────────
dbutils.widgets.text("catalog_name",       "brickbuilder")
dbutils.widgets.text("bronze_schema",      "bronze")
dbutils.widgets.text("config_schema",      "config")
dbutils.widgets.text("audit_schema",       "audit")
dbutils.widgets.text("raw_volume_folder",  "raw")

# ── Read Widget Values ────────────────────────────────────
CATALOG           = dbutils.widgets.get("catalog_name")
BRONZE_SCHEMA     = dbutils.widgets.get("bronze_schema")
CONFIG_SCHEMA     = dbutils.widgets.get("config_schema")
AUDIT_SCHEMA      = dbutils.widgets.get("audit_schema")
RAW_VOLUME_FOLDER = dbutils.widgets.get("raw_volume_folder")

# ── Auto Build Volume Base Path ───────────────────────────
VOLUME_BASE = f"/Volumes/{CATALOG}/{BRONZE_SCHEMA}/{RAW_VOLUME_FOLDER}"

# ── Config CSV Path ───────────────────────────────────────
CONFIG_CSV_PATH = f"{VOLUME_BASE}/pipeline_config/sheet_config.csv"

# ── Print Summary ─────────────────────────────────────────
print(f"✅ Widgets loaded.")
print(f"   Catalog           : {CATALOG}")
print(f"   Bronze Schema     : {BRONZE_SCHEMA}")
print(f"   Config Schema     : {CONFIG_SCHEMA}")
print(f"   Audit Schema      : {AUDIT_SCHEMA}")
print(f"   Volume Base       : {VOLUME_BASE}")
print(f"   Config CSV Path   : {CONFIG_CSV_PATH}")

# COMMAND ----------

# Cell 4 — Workbook Registry
# Maps workbook_key (from CSV) → folder name + filename
# To add a new workbook → add one entry here + rows in CSV

WORKBOOK_REGISTRY = {
    "learnsphere"  : {
        "folder"   : "learnsphere_lms",
        "filename" : "Learnsphere LMS.xlsx"
    },
    "master_data"  : {
        "folder"   : "master_data",
        "filename" : "Master Data for Fabric Hackathon.xlsx"
    },
    "medisphere"   : {
        "folder"   : "medisphere_data",
        "filename" : "Medisphere Data - Fiction Care Healthcare.xlsx"
    },
    "sales_pulse"  : {
        "folder"   : "sales_pulse",
        "filename" : "Sales Pulse Mobility Platform.xlsx"
    },
    "trackforce"   : {
        "folder"   : "trackforce_crm",
        "filename" : "TrackForce CRM.xlsx"
    },
}

# ── Build Full File Paths from Registry ───────────────────
WORKBOOK_PATHS = {
    key : f"{VOLUME_BASE}/{val['folder']}/{val['filename']}"
    for key, val in WORKBOOK_REGISTRY.items()
}

# ── Print Summary ─────────────────────────────────────────
print(f"✅ Workbook registry loaded — {len(WORKBOOK_REGISTRY)} workbooks.")
for key, path in WORKBOOK_PATHS.items():
    print(f"   → {key} : {path}")

# COMMAND ----------

# DBTITLE 1,Cell 5 — Build SHEET_CONFIG from MongoDB
# Cell 5 — Build SHEET_CONFIG from MongoDB

from pymongo import MongoClient

class SheetConfigLoader:
    """
    Fetches sheet config from MongoDB Atlas at runtime.
    Replaces CSV based config loading.

    MongoDB Details:
        Database   : project_orion
        Collection : bronze_sheet_config
        Filter     : is_active = True, layer = bronze
    """

    # Credential loaded from the Databricks secret scope — never hardcode
    # connection strings (this file is stored in a public Git repository).
    CONNECTION_STRING = dbutils.secrets.get(
        scope = "project_orion",
        key   = "mongo_connection_string"
    )
    DATABASE_NAME     = "project_orion"
    COLLECTION_NAME   = "bronze_sheet_config"

    def __init__(self, catalog, bronze_schema):
        self.catalog       = catalog
        self.bronze_schema = bronze_schema

    def _get_collection(self):
        """
        Connects to MongoDB and returns collection.
        """
        client     = MongoClient(self.CONNECTION_STRING)
        db         = client[self.DATABASE_NAME]
        collection = db[self.COLLECTION_NAME]
        return client, collection

    def load(self):
        """
        Fetches all active bronze sheet configs from MongoDB.
        Builds SHEET_CONFIG list for ingestion pipeline.
        """
        print(f"🔗 Connecting to MongoDB Atlas...")

        client, collection = self._get_collection()

        try:
            # Fetch only active bronze layer configs
            docs = list(collection.find(
                {
                    "is_active" : True,
                    "layer"     : "bronze"
                },
                {"_id": 0}     # exclude MongoDB _id field
            ))

            print(f"✅ MongoDB connected.")
            print(f"   Database   : {self.DATABASE_NAME}")
            print(f"   Collection : {self.COLLECTION_NAME}")
            print(f"   Documents  : {len(docs)} fetched")

            if len(docs) == 0:
                raise Exception(
                    "No active bronze configs found in MongoDB."
                )

            # Build SHEET_CONFIG list
            sheet_config = []

            for doc in docs:
                sheet_config.append({
                    "workbook_path"    : doc["workbook_path"],
                    "sheet_name"       : doc["sheet_name"],
                    "target_table"     : doc["full_table_name"],
                    "header_row"       : doc["header_row"],
                    "watermark_column" : doc["watermark_column"],
                    "csv_path"         : doc["csv_path"]
                })

            # Print summary
            print(f"\n✅ SHEET_CONFIG built from MongoDB.")
            print(f"   Total sheets : {len(sheet_config)}")
            print(f"\n   Sheet → Target Table mapping :")
            for entry in sheet_config:
                print(
                    f"   → {entry['sheet_name']:<45} "
                    f": {entry['target_table']}"
                )

            return sheet_config

        finally:
            # Always close connection
            client.close()
            print(f"\n✅ MongoDB connection closed.")


# ── Run Loader ────────────────────────────────────────────
loader = SheetConfigLoader(
    catalog       = CATALOG,
    bronze_schema = BRONZE_SCHEMA
)

SHEET_CONFIG = loader.load()

# COMMAND ----------

# # Create sheet_config.csv in new Volume

# CSV_BASE    = "/Volumes/brickbuilder/bronze/raw/pipeline_config/csv_sheets"
# config_path = "/Volumes/brickbuilder/bronze/raw/pipeline_config"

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
#     base=CSV_BASE
# )

# # Write using Python open()
# with open(f"{config_path}/sheet_config.csv", "w") as f:
#     f.write(csv_content)

# print("✅ sheet_config.csv created successfully")

# # Verify
# df_check = (
#     spark.read
#     .format("csv")
#     .option("header", "true")
#     .load(f"{config_path}/sheet_config.csv")
# )
# print(f"   Rows    : {df_check.count()}")
# print(f"   Columns : {df_check.columns}")
# display(df_check.limit(3))