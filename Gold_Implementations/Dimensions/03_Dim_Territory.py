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
SOURCE_TABLE = "master_employee_hierarchy"
TARGET_TABLE = "dim_territory"
WRITE_MODE = "overwrite"

# COMMAND ----------

class DimTerritory:
    """
    Purpose:
        Creates the Territory Dimension by extracting unique
        territories from the Employee Hierarchy dataset for
        geographical reporting and analysis.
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
        Initialize the DimTerritory class.

        Purpose:
            Initialize all configuration values required for
            creating the Territory Dimension.
        """

        self.catalog_name = catalog_name
        self.silver_schema = silver_schema
        self.gold_schema = gold_schema
        self.source_table = source_table
        self.target_table = target_table
        self.prescription_df = None
        self.write_mode = write_mode
        self.logger = logger
        self.audit=audit

    # ============================================================
    # Read Source
    # ============================================================

    def read_source(self):
        """
        Read Territory data from the Silver layer.

        Purpose:
            Read the cleaned Territory table from the
            Silver layer.
        """

        self.logger.info("Reading source table...")

        territory_df = spark.table(
            f"{self.catalog_name}.{self.silver_schema}.{self.source_table}"
        )

        self.prescription_df = spark.table(
            f"{self.catalog_name}.{self.silver_schema}.medisphere_prescription_rx"
        )
        self.audit.info(
            event="Read Source",
            message=(
                f"Read {self.source_table} and "
                "medisphere_prescription_rx successfully."
            )
        )
        return territory_df, self.prescription_df

    # ============================================================
    # Clean Territory Data
    # ============================================================

    def clean_data(self, territory_df, prescription_df):
        """
        Clean Territory Data.

        Purpose:
            Prepare the Territory Dimension by selecting the
            required business column, trimming string values,
            removing NULL values and duplicate territories.
        """

        self.logger.info("Cleaning Territory data...")

        # ============================================================
        # Select Required Column
        # ============================================================

        # Employee territories
        employee_territory = (
            territory_df
            .select("territory")
        )

         # Prescription territories
        prescription_territory = (
            self.prescription_df
            .select("territory")
        )

        # Combine both sources
        territory_df = (
            employee_territory
            .unionByName(prescription_territory)
            .filter(F.col("territory").isNotNull())
            .dropDuplicates(["territory"])
        )

        # ============================================================
        # Trim String Columns
        # ============================================================

        territory_df = Validation.trim_string_columns(territory_df)

        territory_df = territory_df.withColumn(
            "territory",
            F.upper(F.trim(F.col("territory")))
        )

        self.logger.info(
            "Territory data cleaned successfully."
        )
        self.audit.info(
            event="Clean Data",
            message="Territory data cleaned successfully."
        )
        return territory_df

    # ============================================================
    # Generate Territory Surrogate Key
    # ============================================================

    def generate_surrogate_key(self, df):
        """
        Generate Territory Surrogate Key.

        Purpose:
            Generate a sequential surrogate key for the
            Territory Dimension.
        """

        self.logger.info(
            "Generating Territory surrogate key..."
        )

        window_spec = Window.orderBy("territory")

        df = df.withColumn(
            "territory_key",
            F.row_number().over(window_spec)
        )

        df = df.select(
            "territory_key",
            "territory"
        )

        self.logger.info(
            "Territory surrogate key generated successfully."
        )
        self.audit.info(
            event="Generate Surrogate Key",
            message="Territory surrogate keys generated successfully."
        )
        return df
    
    # ============================================================
    # Validate Employee Dimension
    # ============================================================

    def validate_dataframe(self, df):
        """
        Validate Territory Dimension.

        Purpose:
            Perform data quality checks before loading the
            Territory Dimension into the Gold layer.
        """

        self.logger.info("Validating Territory Dimension...")


        Validation.validate_not_empty(
            df,
            self.target_table
        )

        Validation.validate_nulls(
            df,
            "territory_key"
        )

        Validation.validate_duplicates(
            df,
            "territory_key"
        )

        self.logger.info(
            "Territory Dimension validation successful."
        )
        self.audit.info(
            event="Validation",
            message="Territory Dimension validation completed successfully."
        )

    # ============================================================
    # Write Gold Table
    # ============================================================

    def write_delta(self, df):
        """
        Write Territory Dimension to Gold Layer.

        Purpose:
            Write the validated Territory Dimension into the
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
    # process ETL Pipeline
    # ============================================================

    def process(self):

        self.logger.info("=" * 60)
        self.logger.info(
            f"Starting Gold Table Creation : {self.target_table}"
        )
        self.logger.info("=" * 60)

        territory_df, prescription_df = self.read_source()

        records_read = (territory_df.count() + prescription_df.count())

        territory_df = self.clean_data(territory_df, prescription_df)

        territory_df = self.generate_surrogate_key(territory_df)

        self.validate_dataframe(territory_df)

        records_written = territory_df.count()

        self.write_delta(territory_df)

        return {
            "records_read": records_read,
            "records_written": records_written,
            "records_rejected": 0
        }
        
    def execute(self):
        """
        Execute the Doctor Dimension pipeline using the
        centralized audit framework.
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

logger = Logger(TARGET_TABLE)

audit = AuditHelper(
    spark=spark,
    audit_table=AUDIT_TABLE,
    log_table=LOG_TABLE
)

dim_territory = DimTerritory(
    catalog_name=CATALOG_NAME,
    silver_schema=SILVER_SCHEMA,
    gold_schema=GOLD_SCHEMA,
    source_table=SOURCE_TABLE,
    target_table=TARGET_TABLE,
    write_mode=WRITE_MODE,
    logger=logger,
    audit=audit
)

dim_territory.execute()

# COMMAND ----------

display(
    spark.table(
        f"{CATALOG_NAME}.{GOLD_SCHEMA}.{TARGET_TABLE}"
    )
)

# COMMAND ----------

# %sql
# select * from brickbuilder.audit.pipeline_execution_audit where layer = 'Gold';

# COMMAND ----------

# %sql
# select * from brickbuilder.audit.pipeline_execution_logs where component='dim_territory' order by log_time asc;