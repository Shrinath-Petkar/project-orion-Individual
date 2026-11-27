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
SOURCE_TABLE = "medisphere_sample_distribution"
TARGET_TABLE = "dim_brand"
WRITE_MODE = "overwrite"

# COMMAND ----------

class DimBrand:
    """
    Gold Layer - Brand Dimension

    Purpose:
        Creates the Brand Dimension by extracting unique brands
        from the Sample Distribution dataset for brand-level
        analytical reporting.
    """

    # ============================================================
    # Constructor
    # ============================================================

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
        Initialize the DimBrand class.

        Purpose:
            Initialize all configuration values required for
            creating the Brand Dimension.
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
        Read Brand data from the Silver layer.

        Purpose:
            Read Brand values from both Sample Distribution and
            Doctor Visit tables so that the Brand Dimension
            contains all business brands used across facts.
        """

        self.logger.info("Reading source tables...")

        sample_brand_df = (
            spark.table(
                f"{self.catalog_name}.{self.silver_schema}.{self.source_table}"
            )
            .select(F.col("brand"))
        )

        doctor_brand_df = (
            spark.table(
                f"{self.catalog_name}.{self.silver_schema}.medisphere_doctor_visit"
            )
            .select(
                F.col("brand_discussed").alias("brand")
            )
        )

        brand_df = (
            sample_brand_df
            .unionByName(doctor_brand_df)
        )
        self.audit.info(
            event="Read Source",
            message=f"Read data from {self.source_table}."
        )
        return brand_df
    
    # ============================================================
    # Clean Brand Data
    # ============================================================

    def clean_data(self, brand_df):
        """
        Clean Brand Data.

        Purpose:
            Prepare the Brand Dimension by selecting the
            required business column, trimming string values,
            removing NULL values and duplicate brands.
        """

        self.logger.info("Cleaning Brand data...")

        brand_df = (
            brand_df
            .filter(F.col("brand").isNotNull())
            .withColumn(
                "brand",
                F.upper(
                    F.trim(F.col("brand"))
                )
            )
            .dropDuplicates(["brand"])
        )

        self.logger.info(
            "Brand data cleaned successfully."
        )
        self.audit.info(
            event="Clean Data",
            message="Brand data cleaned successfully."
        )
        return brand_df

    # ============================================================
    # Generate Brand Surrogate Key
    # ============================================================

    def generate_surrogate_key(self, df):
        """
        Generate Brand Surrogate Key.

        Purpose:
            Generate a sequential surrogate key for the
            Brand Dimension.
        """

        self.logger.info(
            "Generating Brand surrogate key..."
        )

        window_spec = Window.orderBy("brand")

        df = df.withColumn(
            "brand_key",
            F.row_number().over(window_spec)
        )

        df = df.select(
            "brand_key",
            "brand"
        )

        self.logger.info(
            "Brand surrogate key generated successfully."
        )
        self.audit.info(
            event="Generate Surrogate Key",
            message="Brand surrogate keys generated successfully."
        )
        return df

    # ============================================================
    # Validate Brand Dimension
    # ============================================================

    def validate_dataframe(self, df):
        """
        Validate Brand Dimension.

        Purpose:
            Perform data quality checks before loading the
            Brand Dimension into the Gold layer.
        """

        self.logger.info("Validating Brand Dimension...")

        Validation.validate_not_empty(
            df,
            self.target_table
        )

        Validation.validate_nulls(
            df,
            "brand_key"
        )

        Validation.validate_duplicates(
            df,
            "brand_key"
        )

        self.logger.info(
            "Brand Dimension validation successful."
        )
        self.audit.info(
            event="Validation",
            message="Brand Dimension validation completed successfully."
        )
    # ============================================================
    # Write Gold Table
    # ============================================================

    def write_delta(self, df):
        """
        Write Brand Dimension to Gold Layer.

        Purpose:
            Write the validated Brand Dimension into the
            Gold layer as a managed Delta table.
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
            df.write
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
    # Execute ETL Pipeline
    # ============================================================

    def process(self):
        """
        Execute the complete Brand Dimension ETL pipeline.
        """
        start_time = datetime.now()
        self.logger.info("=" * 60)
        self.logger.info(
            f"Starting Gold Table Creation : {self.target_table}"
        )
        self.logger.info("=" * 60)

        try:

            # Read
            brand_df = self.read_source()

            records_read = brand_df.count()
            self.audit.set_records_read(records_read)

            # Transform
            brand_df = self.clean_data(brand_df)
            brand_df = self.generate_surrogate_key(brand_df)

            # Validation
            self.validate_dataframe(brand_df)

            # Write
            self.write_delta(brand_df)

            records_written = brand_df.count()

            execution_time = datetime.now() - start_time

            self.logger.info("=" * 60)
            self.logger.info(
                f"{self.target_table} created successfully."
            )
            self.logger.info(
                f"Execution Time : {execution_time}"
            )
            self.logger.info("=" * 60)

        except Exception as e:
            self.logger.error(str(e))

            raise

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
# Initializing Logger
# ============================================================

logger = Logger(TARGET_TABLE)

audit = AuditHelper(
    spark=spark,
    audit_table=AUDIT_TABLE,
    log_table=LOG_TABLE
)

dim_brand = DimBrand(
    catalog_name=CATALOG_NAME,
    silver_schema=SILVER_SCHEMA,
    gold_schema=GOLD_SCHEMA,
    source_table=SOURCE_TABLE,
    target_table=TARGET_TABLE,
    write_mode=WRITE_MODE,
    logger=logger,
    audit=audit
)

dim_brand.execute()

# COMMAND ----------

# display(
#     spark.table(
#         f"{CATALOG_NAME}.{GOLD_SCHEMA}.{TARGET_TABLE}"
#     )
# )

# COMMAND ----------

# %sql
# select * from brickbuilder.audit.pipeline_execution_audit where layer='Gold' ;

# COMMAND ----------

# %sql
# select * from brickbuilder.audit.pipeline_execution_logs where component='dim_brand' order by log_time asc;