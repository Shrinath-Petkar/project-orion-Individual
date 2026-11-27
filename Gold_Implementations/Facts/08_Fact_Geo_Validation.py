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

SOURCE_TABLE = f"{CATALOG_NAME}.{SILVER_SCHEMA}.trackforce_geo_validation"
TARGET_TABLE = f"{CATALOG_NAME}.{GOLD_SCHEMA}.fact_route"

WRITE_MODE = "overwrite"

# COMMAND ----------

class FactGeoValidation:
    """
    Purpose:
    Creates the Gold Fact Geo Validation table by
    transforming Geo Validation data and replacing
    business keys with surrogate keys from the
    Employee Dimension table.
    """
    def __init__(self,audit):
        """
        Initializes the FactGeoValidation class by configuring
        catalog details, source and target tables,
        logger, and required instance variables.
        """

        self.logger = Logger("FactGeoValidation")
        self.catalog_name = "brickbuilder"
        self.silver_schema = "silver"
        self.gold_schema = "gold"
        self.source_table = "trackforce_geo_validation"
        self.target_table = "fact_geo_validation"
        self.df = None
        self.dim_employee = None
        self.audit = audit

    def read_source(self):
        """
        Reads the Geo Validation data from the Silver
        layer and loads the required Employee
        Dimension table for surrogate key lookup.
        """
        self.logger.info("Reading Source and Dimension Tables")

        self.df = spark.table(
            f"{self.catalog_name}.{self.silver_schema}.{self.source_table}"
        )

        self.dim_employee = spark.table(
            f"{self.catalog_name}.{self.gold_schema}.dim_employee"
        )

        self.logger.info(
            "Source and Dimension Tables Loaded Successfully"
        )

        self.audit.info(
            event="read_source",
            message="Source and dimension table read successfully"
        )        

    def clean_data(self):
        """
        Cleans and standardizes the source data by
        formatting employee IDs and trimming the
        geo validation status values.
        """
        self.logger.info("Cleaning Geo Validation Data")

        self.df = (
            self.df
            .withColumn(
                "fso_id",
                F.upper(
                    F.trim(F.col("fso_id"))
                )
            )

            .withColumn(
                "geo_status",
                F.trim(F.col("geo_status"))
            )
        )

        self.logger.info(
            "Geo Validation Data Cleaned Successfully"
        )

        self.audit.info(
            event="clean_data",
            message="Geo validation data cleaned successfully"
        )        

    def lookup(self):
        """
        Performs lookup against the Employee
        Dimension table to replace the employee
        business key with its corresponding
        surrogate key.
        """
        self.logger.info("Performing Dimension Lookups")

        employee_dim = (

            self.dim_employee
            .select(
                F.col("employee_id").alias("fso_id"),
                "employee_key"
            )
        )

        self.df = (
            self.df
            .join(
                F.broadcast(employee_dim),
                "fso_id",
                "left"
            )
        )

        self.logger.info(
            "Dimension Lookups Completed Successfully"
        )

        self.audit.info(
            event="lookup",
            message="Dimension lookups completed successfully"
        )        

    def transform(self):
        """
        Transforms the source data by selecting the
        required surrogate key, visit details,
        location coordinates, and geo validation
        status to prepare the final Fact Geo
        Validation schema.
        """
        self.logger.info("Transforming Fact Geo Validation Data")

        self.df = (
            self.df
            .select(
                "visit_id",
                "employee_key",
                "planned_lat",
                "planned_long",
                "actual_lat",
                "actual_long",
                "geo_status"
            )
        )

        self.logger.info(
            "Transformation Completed Successfully"
        )

        self.audit.info(
            event="transform",
            message="Transformation completed successfully"
        )        

    def validate(self):
        """
        Validates the transformed DataFrame by checking
        for empty datasets, null employee surrogate
        keys, and null visit identifiers before
        loading the data into the Gold layer.
        """
        self.logger.info("Validating Fact Geo Validation Data")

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
            "visit_id"
        )

        self.logger.info(
            "Validation Completed Successfully"
        )

        self.audit.info(
            event="validate",
            message="Validation completed successfully"
        )        

    def write_data(self):
        """
        Writes the validated Fact Geo Validation
        DataFrame to the Gold Delta table using
        the configured write mode.
        """
        self.logger.info("Writing Fact Geo Validation Table")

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
            "Fact Geo Validation Table Created Successfully"
        )

        self.audit.info(
            event="write_data",
            message="Fact Geo Validation table written successfully"
        )        

    def process(self):
        self.logger.info("=" * 60)
        self.logger.info(f"Starting Gold Table Creation : {self.target_table}")
        self.logger.info("=" * 60)

        self.read_source()
        records_read = self.df.count()

        self.clean_data()
        self.lookup()
        self.transform()
        self.validate()

        records_written = self.df.count()
        self.write_data()

        self.logger.info("Fact Geo Validation Pipeline Executed Successfully")

        return {
            "records_read": records_read,
            "records_written": records_written,
            "records_rejected": 0
        }        

    def execute(self):
        """
        Executes the complete Fact Geo Validation
        ETL pipeline by reading source data,
        cleaning records, performing dimension
        lookups, transforming data, validating
        results, and writing the final Delta table.
        """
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

logger = Logger("fact_geo_validation")

audit = AuditHelper(
    spark=spark,
    audit_table=AUDIT_TABLE,
    log_table=LOG_TABLE
)

fact_geo_validation = FactGeoValidation(audit=audit)
fact_geo_validation.execute()

# COMMAND ----------

# display(
#     spark.table("brickbuilder.gold.fact_geo_validation")
# )