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

SOURCE_TABLE = f"{CATALOG_NAME}.{SILVER_SCHEMA}.medisphere_fso_performance"
TARGET_TABLE = f"{CATALOG_NAME}.{GOLD_SCHEMA}.fact_fso_performance"

WRITE_MODE = "overwrite"

# COMMAND ----------

class FactFSOPerformance:
    """
    Purpose:
    Creates the Gold Fact FSO Performance table by
    transforming FSO Performance data and replacing
    business keys with surrogate keys from the
    Employee and Territory Dimension tables.
    """
    def __init__(self,audit):
        """
        Initializes the FactFSOPerformance class by
        configuring catalog details, source and target
        tables, logger, and required instance variables.
        """
        self.logger = Logger("FactFSOPerformance")
        self.catalog_name = "brickbuilder"
        self.silver_schema = "silver"
        self.gold_schema = "gold"
        self.source_table = "medisphere_fso_performance"
        self.target_table = "fact_fso_performance"
        self.df = None
        self.dim_employee = None
        self.dim_territory = None
        self.audit = audit

    def read_source(self):
        """
        Reads the FSO Performance data from the Silver
        layer and loads the required Employee and
        Territory Dimension tables for surrogate
        key lookups.
        """
        self.logger.info("Reading Source and Dimension Tables")

        self.df = spark.table(
            f"{self.catalog_name}.{self.silver_schema}.{self.source_table}"
        )

        self.dim_employee = spark.table(
            f"{self.catalog_name}.{self.gold_schema}.dim_employee"
        )

        self.dim_territory = spark.table(
            f"{self.catalog_name}.{self.gold_schema}.dim_territory"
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
        formatting employee IDs and territory values
        to ensure successful dimension lookups.
        """
        self.logger.info("Cleaning FSO Performance Data")

        self.df = (
            self.df
            .withColumn(
                "fso_id",
                F.upper(
                    F.trim(F.col("fso_id"))
                )
            )
            .withColumn(
                "territory",
                F.upper(
                    F.trim(F.col("territory"))
                )
            )
        )

        self.logger.info(
            "FSO Performance Data Cleaned Successfully"
        )

        self.audit.info(
            event="clean_data",
            message="FSO Performance data cleaned successfully"
        )        

    def lookup(self):
        """
        Performs lookups against the Employee and
        Territory Dimension tables to replace
        business keys with their corresponding
        surrogate keys.
        """
        self.logger.info("Performing Dimension Lookups")

        employee_dim = (
            self.dim_employee
            .select(
                F.col("employee_id").alias("fso_id"),
                "employee_key"
            )
        )

        territory_dim = (
            self.dim_territory
            .select(
                "territory",
                "territory_key"
            )
        )

        self.df = (
            self.df
            .join(
                F.broadcast(employee_dim),
                "fso_id",
                "left"
            )

            .join(
                F.broadcast(territory_dim),
                "territory",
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
        required surrogate keys and FSO performance
        metrics to prepare the final Fact FSO
        Performance schema.
        """
        self.logger.info("Transforming Fact FSO Performance Data")

        self.df = (
            self.df
            .select(
                "employee_key",
                "territory_key",
                "compliance_pct",
                "coverage_pct",
                "avg_calls_per_day",
                "growth_pct"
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
        for empty datasets and null surrogate keys
        before loading the data into the Gold layer.
        """
        self.logger.info("Validating Fact FSO Performance Data")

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
            "territory_key"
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
        Writes the validated Fact FSO Performance
        DataFrame to the Gold Delta table using
        the configured write mode.
        """
        self.logger.info("Writing Fact FSO Performance Table")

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
            "Fact FSO Performance Table Created Successfully"
        )

        self.audit.info(
            event="write_data",
            message="Fact FSO Performance table written successfully"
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

        self.logger.info("Fact FSO Performance Pipeline Executed Successfully")

        return {
            "records_read": records_read,
            "records_written": records_written,
            "records_rejected": 0
        }                

    def execute(self):
        """
        Executes the complete Fact FSO Performance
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

logger = Logger("fact_fso_performance")

audit = AuditHelper(
    spark=spark,
    audit_table=AUDIT_TABLE,
    log_table=LOG_TABLE
)

fact_fso_performance = FactFSOPerformance(audit=audit)
fact_fso_performance.execute()

# COMMAND ----------

# display(
#     spark.table("brickbuilder.gold.fact_fso_performance")
# )