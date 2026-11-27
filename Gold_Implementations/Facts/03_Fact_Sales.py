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
SOURCE_TABLE = f"{CATALOG_NAME}.{SILVER_SCHEMA}.master_primary_sales"
TARGET_TABLE = f"{CATALOG_NAME}.{GOLD_SCHEMA}.fact_sales"
WRITE_MODE = "overwrite"

# COMMAND ----------

class FactSales:
    """
    Purpose:
    Creates the Gold Fact Sales table by transforming
    Primary Sales data and replacing business keys
    with surrogate keys from Gold Dimension tables.
    """
        
    def __init__(self,audit):
        """
        Initializes the FactSales class by configuring
        catalog details, source and target tables,
        logger, and required instance variables.
        """

        self.logger = Logger("FactSales")
        self.catalog_name = "brickbuilder"
        self.silver_schema = "silver"
        self.gold_schema = "gold"
        self.source_table = "master_primary_sales"
        self.target_table = "fact_sales"
        self.df = None
        self.dim_date = None
        self.dim_territory = None
        self.audit = audit

    def read_source(self):
        """
        Reads the Primary Sales transactional data from the
        Silver layer and loads the required Gold Dimension
        tables for Date and Territory lookups.
        """
        self.logger.info("Reading Source and Dimension Tables")

        self.df = spark.table(
            f"{self.catalog_name}.{self.silver_schema}.{self.source_table}"
        )

        self.dim_date = spark.table(
            f"{self.catalog_name}.{self.gold_schema}.dim_date"
        )

        self.dim_territory = spark.table(
            f"{self.catalog_name}.{self.gold_schema}.dim_territory"
        )

        self.logger.info("Source and Dimension Tables Loaded Successfully")
        self.audit.info(
            event="Read Source",
            message="Primary Sales source and dimension tables loaded successfully."
        )
    def clean_data(self):
        """
        Cleans and standardizes the source data by formatting
        territory values and converting the month column
        into Date format for dimension lookup.
        """
        self.logger.info("Cleaning Source Data")

        self.df = (

            self.df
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

        self.logger.info("Data Cleaning Completed Successfully")
        self.audit.info(
            event="Clean Data",
            message="Primary Sales data cleaned successfully."
        )
    def lookup(self):
        """
        Performs lookups against the Date and Territory
        Dimension tables to replace business keys with
        their corresponding surrogate keys.
        """
        self.logger.info("Performing Dimension Lookups")

        # Prepare Date Dimension
        date_dim = (
            self.dim_date
            .select(
                F.col("full_date").alias("month"),
                "date_key"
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

        # Perform Lookups
        self.df = (
            self.df
            .join(
                F.broadcast(date_dim),
                "month",
                "left"
            )

            .join(
                F.broadcast(territory_dim),
                "territory",
                "left"
            )
        )

        self.logger.info("Dimension Lookups Completed Successfully")
        self.audit.info(
            event="Lookup Dimensions",
            message="Date and Territory lookup completed."
        )
    def transform(self):
        """
        Transforms the source data by selecting the required
        measures and surrogate keys to prepare the final
        Fact Sales schema.
        """
        self.logger.info("Transforming Fact Sales Data")

        self.df = (

            self.df.select(
                "territory_key",
                "date_key",
                "primary_sales",
                "secondary_sales",
                "growth_pct",
                "achievement_pct"
            )
        )

        self.logger.info("Transformation Completed Successfully")  
        self.audit.info(
            event="Transformation",
            message="Fact Sales transformed successfully."
        )
    def validate(self):
        """
        Validates the transformed DataFrame by checking for
        empty datasets, null surrogate keys, and duplicate
        sales records before loading into the Gold layer.
        """
        self.logger.info("Validating Fact Sales Data")

        Validation.validate_not_empty(
            self.df,
            self.target_table
        )

        Validation.validate_nulls(
            self.df,
            "territory_key"
        )

        Validation.validate_nulls(
            self.df,
            "date_key"
        )

        Validation.validate_duplicates(
            self.df,
            ["territory_key", "date_key"]
        )

        self.logger.info("Validation Completed Successfully")
        self.audit.info(
                event="Validation",
                message="Fact Sales validation completed."
            )
    def write_data(self):
        """
        Writes the validated Fact Sales DataFrame to the
        Gold Delta table using the configured write mode.
        """
        self.logger.info("Writing Fact Sales Table")

        (
            self.df
            .write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(
                f"{self.catalog_name}.{self.gold_schema}.{self.target_table}"
            )
        )

        self.logger.info("Fact Sales Table Created Successfully")
        self.audit.info(
            event="Write Gold",
            message=f"{self.target_table} loaded successfully."
        )

    def process(self):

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

logger = Logger("fact_sales")

audit = AuditHelper(
    spark=spark,
    audit_table=AUDIT_TABLE,
    log_table=LOG_TABLE
)

fact_sales = FactSales(
    audit=audit
)

fact_sales.execute()

# COMMAND ----------

# display(
#     spark.table("brickbuilder.gold.fact_sales")
# )

# COMMAND ----------

# %sql
# select * from brickbuilder.audit.pipeline_execution_audit where layer='Gold';

# COMMAND ----------

# %sql
# select * from brickbuilder.audit.pipeline_execution_logs where component='fact_sales' order by log_time asc;