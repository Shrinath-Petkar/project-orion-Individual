# Databricks notebook source
# MAGIC %run "../00_Common_Utilities"

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import *
from pyspark.sql.functions import *

# COMMAND ----------

# ==========================================
# Configuration
# ==========================================

CATALOG_NAME = "brickbuilder"

SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"

SOURCE_TABLE = f"{CATALOG_NAME}.{SILVER_SCHEMA}.master_training_compliance"
TARGET_TABLE = f"{CATALOG_NAME}.{GOLD_SCHEMA}.fact_training"

WRITE_MODE = "overwrite"

# COMMAND ----------

class FactTraining:
    """
    Purpose:
    Creates the Gold Fact Training table by transforming
    Training Compliance data and replacing business keys
    with surrogate keys from Gold Dimension tables.
    """
    def __init__(self, audit):
        """
        Initializes the FactTraining class by configuring
        catalog details, source and target tables,
        logger, and required instance variables.
        """
        self.logger = Logger("FactTraining")
        self.catalog_name = "brickbuilder"
        self.silver_schema = "silver"
        self.gold_schema = "gold"
        self.source_table = "master_training_compliance"
        self.target_table = "fact_training"
        self.df = None
        self.dim_employee = None
        self.dim_date = None
        self.audit=audit

    def read_source(self):
        """
        Reads the Training Compliance data from the
        Silver layer and loads the required Gold
        Dimension tables for Employee and Date lookups.
        """
        self.logger.info("Reading Source and Dimension Tables")

        self.df = spark.table(
            f"{self.catalog_name}.{self.silver_schema}.{self.source_table}"
        )

        self.dim_employee = spark.table(
            f"{self.catalog_name}.{self.gold_schema}.dim_employee"
        )

        self.dim_date = spark.table(
            f"{self.catalog_name}.{self.gold_schema}.dim_date"
        )

        self.logger.info(
            "Source and Dimension Tables Loaded Successfully"
        )
        self.audit.info(
            event="Read Source",
            message="Training source and dimension tables loaded successfully."
        )

    def clean_data(self):
        """
        Cleans and standardizes the source data by
        formatting employee IDs, trimming text columns,
        and converting the training date into Date format.
        """
        self.logger.info("Cleaning Training Data")

        self.df = (

            self.df

            .withColumn(
                "employee_id",
                F.upper(F.trim(F.col("employee_id")))
            )

            .withColumn(
                "training_name",
                F.trim(F.col("training_name"))
            )

            .withColumn(
                "status",
                F.trim(F.col("status"))
            )

            .withColumn(
                "training_date",
                F.to_date("training_date")
            )

        )

        self.logger.info(
            "Training Data Cleaned Successfully"
        )
        self.audit.info(
            event="Clean Data",
            message="Training data cleaned successfully."
        )
    def lookup(self):
        """
        Performs lookups against the Employee and
        Date Dimension tables to replace business
        keys with their corresponding surrogate keys.
        """
        self.logger.info("Performing Dimension Lookups")

        # ============================================================
        # Prepare Employee Dimension
        # ============================================================

        employee_dim = (
            self.dim_employee
            .select(
                "employee_id",
                "employee_key"
            )
        )

        # ============================================================
        # Prepare Date Dimension
        # ============================================================

        date_dim = (
            self.dim_date
            .select(
                F.col("full_date").alias("training_date"),
                "date_key"
            )
        )

        # ============================================================
        # Lookup Employee & Date Keys
        # ============================================================

        self.df = (

            self.df
            .join(
                F.broadcast(employee_dim),
                "employee_id",
                "left"
            )

            .join(
                F.broadcast(date_dim),
                "training_date",
                "left"
            )
        )

        self.logger.info(
            "Dimension Lookups Completed Successfully"
        )
        self.audit.info(
            event="Lookup",
            message="Employee and Date dimension lookup completed successfully."
        )
    def transform(self):
        """
        Transforms the source data by selecting the
        required surrogate keys and training details
        to prepare the final Fact Training schema.
        """
        self.logger.info("Transforming Fact Training Data")
        self.df = (

            self.df
            .select(
                "employee_key",
                "date_key",
                "training_name",
                "status",
                "quiz_score"
            )
        )

        self.logger.info(
            "Transformation Completed Successfully"
        )
        self.audit.info(
            event="Transform",
            message="Fact Training transformed successfully."
        )
    def validate(self):
        """
        Validates the transformed DataFrame by checking
        for empty datasets and null surrogate keys
        before loading the data into the Gold layer.
        """
        self.logger.info("Validating Fact Training Data")

        Validation.validate_not_empty(
            self.df,
            self.target_table
        )

        Validation.validate_nulls(
            self.df,
            "employee_key"
        )

        Validation.validate_nulls(
            self.df,
            "date_key"
        )

        self.logger.info(
            "Validation Completed Successfully"
        )
        self.audit.info(
            event="Validation",
            message="Fact Training validation completed successfully."
        )

    def write_data(self):
        """
        Writes the validated Fact Training DataFrame
        to the Gold Delta table using the configured
        write mode.
        """
        self.logger.info("Writing Fact Training Table")

        (
            self.df
            .write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(
                f"{self.catalog_name}.{self.gold_schema}.{self.target_table}"
            )
        )

        self.logger.info(
            "Fact Training Table Created Successfully"
        )
        self.audit.info(
                event="Write Gold",
                message="Fact Training written successfully."
            )
    def process(self):
        """
        Executes the complete Fact Training ETL pipeline
        by reading source data, cleaning records,
        performing dimension lookups, transforming data,
        validating results, and writing the final
        Delta table.
        """
        self.logger.info("=" * 60)
        self.logger.info(
            f"Starting Gold Table Creation : {self.target_table}"
        )
        self.logger.info("=" * 60)

        self.read_source()

        records_read = self.df.count()

        self.clean_data()

        self.lookup()

        self.transform()

        self.validate()

        records_written = self.df.count()

        self.write_data()

        return {

            "records_read": records_read,

            "records_written": records_written,

            "records_rejected": 0

        }
    def execute(self):

        self.audit.execute_pipeline(

            component=self.target_table,

            pipeline_name=self.target_table,

            layer="Gold",

            source_system="Silver",

            source_path=None,

            source_file=self.source_table,

            source_sheet=None,

            target_catalog=self.catalog_name,

            target_schema=self.gold_schema,

            target_table=self.target_table,

            pipeline_function=self.process

        )

# COMMAND ----------

logger = Logger(TARGET_TABLE)

audit = AuditHelper(
    spark=spark,
    audit_table=AUDIT_TABLE,
    log_table=LOG_TABLE
)

fact_training = FactTraining(
    audit=audit
)

fact_training.execute()

# COMMAND ----------

# display(
#     spark.table("brickbuilder.gold.fact_training")
# )