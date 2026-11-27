# Databricks notebook source
# MAGIC %run "../00_Common_Utilities"

# COMMAND ----------

# ============================================================
# Imports
# ============================================================

from datetime import datetime

from pyspark.sql import Window
from pyspark.sql import functions as F

# COMMAND ----------

# ============================================================
# Configuration
# ============================================================

CATALOG_NAME = "brickbuilder"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"
SOURCE_TABLE = "trackforce_retailer_chemist"
TARGET_TABLE = "dim_retailer"
WRITE_MODE = "overwrite"

# COMMAND ----------

class DimRetailer:
    """
    Purpose:
        Creates the Retailer Dimension from the Retailer Chemist
        dataset to provide retailer-related descriptive attributes
        for sales and distribution analysis.
    """
    # Constructor

    def __init__(
        self,
        catalog_name,
        silver_schema,
        gold_schema,
        source_table,
        target_table,
        write_mode,
        logger,
        audit
    ):
        """
        Initialize the DimRetailer class.

        Purpose:
            Initialize configuration required for creating
            the Retailer Dimension.
        """

        self.catalog_name = catalog_name
        self.silver_schema = silver_schema
        self.gold_schema = gold_schema
        self.source_table = source_table
        self.target_table = target_table
        self.write_mode = write_mode
        self.logger = logger
        self.audit=audit

    # ============================================================
    # Read Source
    # ============================================================

    def read_source(self):
        """
        Read retailer data from Silver layer.
        """

        self.logger.info("Reading source table...")

        retailer_df = spark.table(
            f"{self.catalog_name}.{self.silver_schema}.{self.source_table}"
        )
        self.audit.info(
            event="Read Source",
            message=f"Read data from {self.source_table}."
        )
        return retailer_df

    # ============================================================
    # Clean Retailer Data
    # ============================================================

    def clean_data(self, retailer_df):
        """
        Clean retailer data.

        Purpose:
            Select required columns,
            trim string values,
            remove null retailer ids,
            remove duplicate retailers.
        """

        self.logger.info("Cleaning Retailer data...")

        retailer_df = (
            retailer_df
            .select(
                "retailer_id",
                "retailer_name",
                "territory"
            )
            .filter(F.col("retailer_id").isNotNull())
        )

        retailer_df = Validation.trim_string_columns(retailer_df)

        retailer_df = (
            retailer_df
            .withColumn(
                "retailer_name",
                F.upper(F.col("retailer_name"))
            )
            .withColumn(
                "territory",
                F.upper(F.col("territory"))
            )
        )

        retailer_df = retailer_df.dropDuplicates(["retailer_id"])

        self.logger.info("Retailer data cleaned successfully.")
        self.audit.info(
            event="Clean Data",
            message="Retailer data cleaned successfully."
        )
        return retailer_df

    # ============================================================
    # Generate Surrogate Key
    # ============================================================

    def generate_surrogate_key(self, retailer_df):
        """
        Generate retailer surrogate key.
        """

        self.logger.info("Generating Retailer surrogate key...")

        window_spec = Window.orderBy("retailer_id")

        retailer_df = retailer_df.withColumn(
            "retailer_key",
            F.row_number().over(window_spec)
        )

        retailer_df = retailer_df.select(
            "retailer_key",
            "retailer_id",
            "retailer_name",
            "territory"
        )

        self.logger.info("Retailer surrogate key generated successfully.")
        self.audit.info(
            event="Generate Surrogate Key",
            message="Retailer surrogate keys generated successfully."
        )
        return retailer_df

    # ============================================================
    # Validate DataFrame
    # ============================================================

    def validate_dataframe(self, retailer_df):
        """
        Perform validations before loading Gold table.
        """

        self.logger.info("Validating Retailer Dimension...")

        Validation.validate_not_empty(
            retailer_df,
            self.target_table
        )

        Validation.validate_nulls(
            retailer_df,
            "retailer_key"
        )

        Validation.validate_duplicates(
            retailer_df,
            "retailer_key"
        )
        
        self.logger.info("Retailer validation successful.")
        self.audit.info(
            event="Validation",
            message="Retailer Dimension validation completed successfully."
        )
    # ============================================================
    # Write Gold Table
    # ============================================================

    def write_delta(self, retailer_df):
        """
        Write Retailer Dimension to Gold.
        """

        self.logger.info(
            f"Writing Gold table : {self.target_table}"
        )

        full_table_name = (
            f"{self.catalog_name}."
            f"{self.gold_schema}."
            f"{self.target_table}"
        )

        (
            retailer_df.write
            .format("delta")
            .mode(self.write_mode)
            .saveAsTable(full_table_name)
        )

        self.logger.info(
            f"Gold table '{full_table_name}' created successfully."
        )
        self.audit.info(
            event="Write Gold",
            message=f"{full_table_name} written successfully."
        )
    # ============================================================
    # process Pipeline
    # ============================================================

    def process(self):

        self.logger.info("=" * 60)
        self.logger.info(
            f"Starting Gold Table Creation : {self.target_table}"
        )
        self.logger.info("=" * 60)

        self.audit.info(
            event="Pipeline Started",
            message=f"{self.target_table} execution started."
        )

        retailer_df = self.read_source()

        records_read = retailer_df.count()

        retailer_df = self.clean_data(retailer_df)

        self.audit.info(
            event="Data Cleaning",
            message="Retailer data cleaned successfully."
        )

        retailer_df = self.generate_surrogate_key(
            retailer_df
        )

        self.audit.info(
            event="Surrogate Key",
            message="Retailer surrogate key generated."
        )

        self.validate_dataframe(
            retailer_df
        )

        self.audit.info(
            event="Validation",
            message="Retailer validation completed."
        )

        records_written = retailer_df.count()

        self.write_delta(
            retailer_df
        )

        self.audit.info(
            event="Write Gold",
            message=f"{self.target_table} loaded successfully."
        )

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

# ============================================================
# Initialize Logger
# ============================================================

logger = Logger("dim_retailer")

audit = AuditHelper(
    spark=spark,
    audit_table=AUDIT_TABLE,
    log_table=LOG_TABLE
)

dim_retailer = DimRetailer(
    catalog_name=CATALOG_NAME,
    silver_schema=SILVER_SCHEMA,
    gold_schema=GOLD_SCHEMA,
    source_table=SOURCE_TABLE,
    target_table=TARGET_TABLE,
    write_mode=WRITE_MODE,
    logger=logger,
    audit=audit
)
dim_retailer.execute()

# COMMAND ----------

# display(
#     spark.table(
#         f"{CATALOG_NAME}.{GOLD_SCHEMA}.{TARGET_TABLE}"
#     )
# )

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from brickbuilder.audit.pipeline_execution_audit where layer='Gold';

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from brickbuilder.audit.pipeline_execution_logs where component='dim_retailer';