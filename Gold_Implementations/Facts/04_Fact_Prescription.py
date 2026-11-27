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
SOURCE_TABLE = f"{CATALOG_NAME}.{SILVER_SCHEMA}.medisphere_prescription_rx"
TARGET_TABLE = f"{CATALOG_NAME}.{GOLD_SCHEMA}.fact_prescription"
WRITE_MODE = "overwrite"

# COMMAND ----------

class FactPrescription:
    """
    Purpose:
    Creates the Gold Fact Prescription table by transforming
    Prescription data and replacing business keys with
    surrogate keys from Gold Dimension tables.
    """
    def __init__(self,audit):
        """
        Initializes the FactPrescription class by configuring
        catalog details, source and target tables,
        logger, and required instance variables.
        """
        self.logger = Logger("FactPrescription")
        self.catalog_name = "brickbuilder"
        self.silver_schema = "silver"
        self.gold_schema = "gold"
        self.source_table = "medisphere_prescription_rx"
        self.target_table = "fact_prescription"
        self.df = None
        self.dim_doctor = None
        self.dim_brand = None
        self.dim_territory = None
        self.dim_date = None
        self.audit = audit

    def read_source(self):
        """
        Reads the Prescription data from the Silver layer
        and loads the required Gold Dimension tables for
        Doctor, Brand, Territory, and Date lookups.
        """
        self.logger.info("Reading Source and Dimension Tables")

        self.df = spark.table(
            f"{self.catalog_name}.{self.silver_schema}.{self.source_table}"
        )

        self.dim_doctor = spark.table(
            f"{self.catalog_name}.{self.gold_schema}.dim_doctor"
        )

        self.dim_brand = spark.table(
            f"{self.catalog_name}.{self.gold_schema}.dim_brand"
        )

        self.dim_territory = spark.table(
            f"{self.catalog_name}.{self.gold_schema}.dim_territory"
        )

        self.dim_date = spark.table(
            f"{self.catalog_name}.{self.gold_schema}.dim_date"
        )

        self.logger.info("Source and Dimension Tables Loaded Successfully")
        self.audit.info(
            event="Read Source",
            message="source and dimension tables loaded successfully."
        )
    def clean_data(self):
        """
        Cleans and standardizes the source data by trimming
        string columns, converting text to uppercase where
        required, and formatting the month column as a Date.
        """
        self.logger.info("Cleaning Source Data")

        self.df = (

            self.df

            .withColumn(
                "doctor_id",
                F.trim(F.col("doctor_id"))
            )

            .withColumn(
                "brand",
                F.upper(
                    F.trim(F.col("brand"))
                )
            )

            .withColumn(
                "territory",
                F.upper(
                    F.trim(F.col("territory"))
                )
            )

            .withColumn(
                "month",
                F.to_date("month")
            )
        )
        self.audit.info(
            event="Clean Data",
            message="Prescription data cleaned successfully."
        )
        self.logger.info("Data Cleaning Completed Successfully")    

    def lookup(self):
        """
        Performs lookups against the Doctor, Brand,
        Territory, and Date Dimension tables to replace
        business keys with their corresponding surrogate keys.
        """
        self.logger.info("Performing Dimension Lookups")

        # Prepare Doctor Dimension
        doctor_dim = (

            self.dim_doctor

            .withColumn(
                "doctor_id",
                F.trim(F.col("doctor_id"))
            )

            .select(
                "doctor_id",
                "doctor_key"
            )
        )

        # Prepare Brand Dimension
        brand_dim = (

            self.dim_brand
            .withColumn(
                "brand",
                F.upper(
                    F.trim(F.col("brand"))
                )
            )

            .select(
                "brand",
                "brand_key"
            )
        )

        # Prepare Territory Dimension
        territory_dim = (

            self.dim_territory

            .withColumn(
                "territory",
                F.upper(
                    F.trim(F.col("territory"))
                )
            )

            .select(
                "territory",
                "territory_key"
            )

        )

        # Prepare Date Dimension
        date_dim = (

            self.dim_date
            .select(
                F.col("full_date").alias("month"),
                "date_key"
            )
        )

        # Perform Lookups
        self.df = (

            self.df
            .join(
                F.broadcast(doctor_dim),
                "doctor_id",
                "left"
            )

            .join(
                F.broadcast(brand_dim),
                "brand",
                "left"
            )

            .join(
                F.broadcast(territory_dim),
                "territory",
                "left"
            )

            .join(
                F.broadcast(date_dim),
                "month",
                "left"
            )

        )

        self.logger.info("Dimension Lookups Completed Successfully")
        self.audit.info(
            event="Lookup Dimensions",
            message="Doctor, Brand, Territory and Date lookup completed."
        )
    def transform(self):
        """
        Transforms the source data by selecting the required
        surrogate keys and prescription measures to prepare
        the final Fact Prescription schema.
        """
        self.logger.info("Transforming Fact Prescription Data")

        self.df = (

            self.df
            .select(
                "doctor_key",
                "brand_key",
                "territory_key",
                "date_key",
                "rx_count"
            )
        )

        self.logger.info("Transformation Completed Successfully")
        self.audit.info(
            event="Transformation",
            message="Fact Prescription transformed successfully."
        )
    def validate(self):
        """
        Validates the transformed DataFrame by checking for
        empty datasets and null surrogate keys before
        loading the data into the Gold layer.
        """
        self.logger.info("Validating Fact Prescription Data")

        Validation.validate_not_empty(
            self.df,
            self.target_table
        )

        Validation.validate_nulls(
            self.df,
            "doctor_key"
        )

        Validation.validate_nulls(
            self.df,
            "brand_key"
        )

        Validation.validate_nulls(
            self.df,
            "territory_key"
        )

        Validation.validate_nulls(
            self.df,
            "date_key"
        )

        self.logger.info("Validation Completed Successfully")
        self.audit.info(
            event="Validation",
            message="Fact Prescription validation completed."
        )
    def write_data(self):
        """
        Writes the validated Fact Prescription DataFrame
        to the Gold Delta table using the configured
        write mode.
        """
        self.logger.info("Writing Fact Prescription Table")

        (
            self.df
            .write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(
                f"{self.catalog_name}.{self.gold_schema}.{self.target_table}"
            )
        )

        self.logger.info("Fact Prescription Table Created Successfully")
        self.audit.info(
            event="Write Gold",
            message=f"{self.target_table} loaded successfully."
        )
    def process(self):
        """
        Executes the complete Fact Prescription ETL pipeline
        by reading source data, cleaning records, performing
        dimension lookups, transforming data, validating
        results, and writing the final Delta table.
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

        self.logger.info("=" * 60)
        self.logger.info(
            f"{self.target_table} created successfully."
        )
        self.logger.info("=" * 60)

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

logger = Logger("fact_prescription")

audit = AuditHelper(
    spark=spark,
    audit_table=AUDIT_TABLE,
    log_table=LOG_TABLE
)

fact_prescription = FactPrescription(
    audit=audit
)

fact_prescription.execute()

# COMMAND ----------

# display(
#     spark.table("brickbuilder.gold.fact_prescription")
# )

# COMMAND ----------

# %sql
# select * from brickbuilder.audit.pipeline_execution_audit where layer='Gold';

# COMMAND ----------

# %sql
# select * from brickbuilder.audit.pipeline_execution_logs where component='fact_prescription' order by log_time asc;