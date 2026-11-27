# Databricks notebook source
# MAGIC %md
# MAGIC ### Cell 1 — Markdown
# MAGIC
# MAGIC ### Project Orion — 02_insert_config_to_mongodb
# MAGIC ### Fiction Care Lifesciences | Bronze Layer
# MAGIC ###
# MAGIC ### Purpose : Inserts all 25 sheet config documents
# MAGIC ###            into MongoDB Atlas collection.
# MAGIC ###
# MAGIC ### Database   : project_orion
# MAGIC ### Collection : bronze_sheet_config
# MAGIC ###
# MAGIC ### Run once — before switching ingestion to MongoDB config.
# MAGIC ### Author  : Shrinath Petkar | Bizmetric

# COMMAND ----------

# Cell 2 — Install pymongo

%pip install pymongo dnspython

dbutils.library.restartPython()

# COMMAND ----------

# DBTITLE 1,Cell 3 — Load Config + MongoDB Connection
# Cell 3 — Load Config + MongoDB Connection

%run ../config/config_notebook

from pymongo import MongoClient
from pymongo.errors import ConnectionFailure

class MongoDBConnector:
    """
    Manages MongoDB Atlas connection for Project Orion.
    """

    # Connection details
    # Credential loaded from the Databricks secret scope — never hardcode
    # connection strings (this file is stored in a public Git repository).
    CONNECTION_STRING = dbutils.secrets.get(
        scope = "project_orion",
        key   = "mongo_connection_string"
    )
    DATABASE_NAME     = "project_orion"

    def __init__(self):
        self.client = None
        self.db     = None

    def connect(self):
        """
        Establishes connection to MongoDB Atlas.
        """
        try:
            self.client = MongoClient(self.CONNECTION_STRING)
            self.db     = self.client[self.DATABASE_NAME]

            # Ping to verify connection
            self.client.admin.command("ping")
            print(f"✅ Connected to MongoDB Atlas")
            print(f"   Database : {self.DATABASE_NAME}")
            return True

        except ConnectionFailure as e:
            print(f"❌ Connection failed : {str(e)}")
            return False

    def disconnect(self):
        """
        Closes MongoDB connection.
        """
        if self.client:
            self.client.close()
            print(f"✅ Disconnected from MongoDB Atlas")

    def get_collection(self, collection_name):
        """
        Returns a collection from the database.
        """
        return self.db[collection_name]


# ── Test Connection ───────────────────────────────────────
connector = MongoDBConnector()
connector.connect()

# COMMAND ----------

# Cell 4 — Insert 25 Sheet Config Documents to MongoDB

class MongoConfigInserter:
    """
    Inserts all 25 sheet config documents into MongoDB.

    Collection : bronze_sheet_config

    Document structure:
    {
        "workbook_key"    : "learnsphere",
        "sheet_name"      : "Ayan_Quiz Assessment Data",
        "target_table"    : "lms_quiz_assessment",
        "full_table_name" : "fiction_care_lifesciences.bronze.lms_quiz_assessment",
        "header_row"      : 2,
        "watermark_column": "modified_date",
        "csv_path"        : "/Volumes/.../lms_quiz_assessment",
        "workbook_path"   : "/Volumes/.../Learnsphere LMS.xlsx",
        "is_active"       : true,
        "layer"           : "bronze"
    }
    """

    COLLECTION_NAME = "bronze_sheet_config"

    def __init__(self, connector, sheet_config):
        self.collection  = connector.get_collection(
            self.COLLECTION_NAME
        )
        self.sheet_config = sheet_config

    def _build_document(self, entry):
        """
        Builds a MongoDB document from SHEET_CONFIG entry.
        """
        # Extract short table name
        full_table   = entry["target_table"]
        table_short  = full_table.split(".")[-1]

        # Extract workbook key from path
        workbook_path = entry["workbook_path"]
        workbook_key  = [
            k for k, v in WORKBOOK_REGISTRY.items()
            if v["filename"] in workbook_path
        ]
        workbook_key = workbook_key[0] if workbook_key else "unknown"

        return {
            "workbook_key"     : workbook_key,
            "sheet_name"       : entry["sheet_name"],
            "target_table"     : table_short,
            "full_table_name"  : full_table,
            "header_row"       : entry["header_row"],
            "watermark_column" : entry.get("watermark_column", "modified_date"),
            "csv_path"         : entry.get("csv_path", None),
            "workbook_path"    : workbook_path,
            "is_active"        : True,
            "layer"            : "bronze"
        }

    def insert_all(self):
        """
        Inserts all 25 sheet config documents.
        Drops existing collection first for clean insert.
        """
        print(f"🚀 Inserting config to MongoDB...")
        print(f"   Collection : {self.COLLECTION_NAME}")
        print("=" * 65)

        # Build documents
        documents = [
            self._build_document(entry)
            for entry in self.sheet_config
        ]

        # Upsert each document — no drop, no duplicates
        inserted  = 0
        updated   = 0

        for doc in documents:
            result = self.collection.update_one(
                # Match on sheet_name — unique identifier
                {"sheet_name" : doc["sheet_name"]},
                # Update or insert
                {"$set" : doc},
                upsert = True
            )
            if result.upserted_id:
                inserted += 1
            else:
                updated += 1

        print(f"\n✅ Upsert complete")
        print(f"   ➕ Inserted : {inserted}")
        print(f"   🔄 Updated  : {updated}")
        print(f"   📊 Total    : {inserted + updated}")
        # print(f"\n   Document structure sample:")
        # sample = documents[0]
        # for key, val in sample.items():
        #     print(f"   {key:<20} : {val}")

        # return len(result.inserted_ids)


# ── Run Inserter ──────────────────────────────────────────
inserter = MongoConfigInserter(
    connector    = connector,
    sheet_config = SHEET_CONFIG
)

inserter.insert_all()

# COMMAND ----------

# Cell 5 — Verify documents in MongoDB

print("🔍 Verifying MongoDB documents...")
print("=" * 65)

# Reconnect fresh
connector2 = MongoDBConnector()
connector2.connect()

collection = connector2.get_collection("bronze_sheet_config")

# Count documents
total = collection.count_documents({})
print(f"   Total documents : {total}")

# Show all sheet names
print(f"\n   Sheets in MongoDB:")
docs = list(collection.find(
    {},
    {"sheet_name": 1, "target_table": 1, "_id": 0}
))
for i, doc in enumerate(docs, 1):
    print(f"   {i:>2}. {doc['sheet_name']:<45} → {doc['target_table']}")

# Show one full document
print(f"\n   Sample full document (lms_quiz_assessment):")
sample_doc = collection.find_one(
    {"target_table": "lms_quiz_assessment"},
    {"_id": 0}
)
for key, val in sample_doc.items():
    print(f"   {key:<20} : {val}")

# Disconnect
connector2.disconnect()

# COMMAND ----------

# DBTITLE 1,Temporary Fix — Update MongoDB documents with brickbuilder paths
# Temporary Fix — Update MongoDB documents with brickbuilder paths

from pymongo import MongoClient

CONNECTION_STRING = dbutils.secrets.get(
    scope = "project_orion",
    key   = "mongo_connection_string"
)

client     = MongoClient(CONNECTION_STRING)
db         = client["project_orion"]
collection = db["bronze_sheet_config"]

# Update full_table_name
result1 = collection.update_many(
    {},
    [{"$set": {
        "full_table_name": {
            "$replaceAll": {
                "input"      : "$full_table_name",
                "find"       : "fiction_care_lifesciences",
                "replacement": "brickbuilder"
            }
        }
    }}]
)

# Update workbook_path
result2 = collection.update_many(
    {},
    [{"$set": {
        "workbook_path": {
            "$replaceAll": {
                "input"      : "$workbook_path",
                "find"       : "fiction_care_lifesciences",
                "replacement": "brickbuilder"
            }
        }
    }}]
)

# Update csv_path
result3 = collection.update_many(
    {},
    [{"$set": {
        "csv_path": {
            "$replaceAll": {
                "input"      : "$csv_path",
                "find"       : "fiction_care_lifesciences",
                "replacement": "brickbuilder"
            }
        }
    }}]
)

print(f"✅ full_table_name updated : {result1.modified_count} docs")
print(f"✅ workbook_path updated   : {result2.modified_count} docs")
print(f"✅ csv_path updated        : {result3.modified_count} docs")

# Verify
doc = collection.find_one(
    {"target_table": "lms_quiz_assessment"},
    {"_id": 0}
)
print(f"\n✅ Sample document after update:")
for key, val in doc.items():
    print(f"   {key:<20} : {val}")

client.close()
print("\n✅ MongoDB updated successfully.")