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
TARGET_TABLE = "dim_employee"
WRITE_MODE = "overwrite"

# COMMAND ----------

class DimEmployee:
    """
    Purpose:
        Creates the Employee Dimension from the Employee Hierarchy
        dataset to provide employee-related descriptive attributes
        for analytical reporting.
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
        Initialize the DimEmployee class.

        Purpose:
            Initialize all configuration values required for
            creating the Employee Dimension.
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
        Read Employee data from the Silver layer.

        Purpose:
            Read the cleaned Employee Hierarchy table from the
            Silver layer.
        """

        self.logger.info(
            f"Reading Silver table : {self.source_table}"
        )

        df = spark.table(
            f"{self.catalog_name}.{self.silver_schema}.{self.source_table}"
        )

        self.logger.info("Employee source read successfully.")
        self.audit.info(
                event="Read Source",
                message=f"Read data from {self.source_table}."
            )
        return df
    
    # ============================================================
    # Clean Employee Data
    # ============================================================

    def clean_data(self, df):
        """
        Clean Employee Data.

        Purpose:
            Prepare the Employee Dimension by selecting the required
            business columns, trimming string values, filtering active
            employees and removing duplicate employee records.
        """

        self.logger.info("Cleaning Employee data...")

        # ============================================================
        # Select Required Columns
        # ============================================================

        df = df.select(
            "employee_id",
            "employee_name",
            "designation",
            "region",
            "reporting_manager",
            "territory"
        )

        # ============================================================
        # Trim String Columns
        # ============================================================

        df = Validation.trim_string_columns(df)

        # ============================================================
        # Remove Duplicate Employees
        # ============================================================

        df = df.dropDuplicates(["employee_id"])

        self.logger.info("Employee data cleaned successfully.")
        self.audit.info(
                event="Clean Data",
                message="Employee data cleaned successfully."
            )
        return df
    
    # ============================================================
    # Generate Employee Surrogate Key
    #
    # Business Key  : employee_id
    # Surrogate Key : employee_key
    #
    # Fact tables will reference employee_key instead of employee_id
    # to maintain referential integrity and support dimensional modeling.
    # ============================================================

    def generate_surrogate_key(self, df):
        """
        Generate Employee Surrogate Key.

        Purpose:
            Generate a sequential surrogate key for the Employee
            Dimension.
        """

        self.logger.info("Generating Employee surrogate key...")

        window_spec = Window.orderBy("employee_id")

        df = df.withColumn(
            "employee_key",
            F.row_number().over(window_spec)
        )

        df = df.select(
            "employee_key",
            "employee_id",
            "employee_name",
            "designation",
            "region",
            "reporting_manager",
            "territory"
        )

        self.logger.info("Employee surrogate key generated successfully.")
        self.audit.info(
            event="Generate Surrogate Key",
            message="Employee surrogate keys generated successfully."
        )
        return df
    
    # ============================================================
    # Validate Employee Dimension
    # ============================================================

    def validate_dataframe(self, df):
        """
        Validate Employee Dimension.

        Purpose:
            Perform data quality checks before loading the
            Employee Dimension into the Gold layer.
        """

        self.logger.info("Validating Employee Dimension...")

        Validation.validate_not_empty(
            df,
            self.target_table
        )

        Validation.validate_nulls(
            df,
            "employee_key"
        )

        Validation.validate_duplicates(
            df,
            "employee_key"
        )

        self.logger.info(
            "Employee Dimension validation successful."
        )
        self.audit.info(
            event="Validation",
            message="Employee Dimension validation completed successfully."
        )
    # ============================================================
    # Write Gold Table
    # ============================================================

    def write_delta(self, df):
        """
        Write Employee Dimension to Gold Layer.

        Purpose:
            Write the validated Employee Dimension into the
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
    # Whole methods
    # ============================================================

    def process(self):

        self.logger.info("=" * 60)
        self.logger.info(
            f"Starting Gold Table Creation : {self.target_table}"
        )
        self.logger.info("=" * 60)

        employee_df = self.read_source()

        records_read = employee_df.count()

        employee_df = self.clean_data(employee_df)

        employee_df = self.generate_surrogate_key(employee_df)

        self.validate_dataframe(employee_df)

        records_written = employee_df.count()

        self.write_delta(employee_df)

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

# ============================================================
# Main Execution
# ============================================================

logger = Logger(TARGET_TABLE)

audit = AuditHelper(
    spark=spark,
    audit_table=AUDIT_TABLE,
    log_table=LOG_TABLE
)

dim_employee = DimEmployee(
    catalog_name=CATALOG_NAME,
    silver_schema=SILVER_SCHEMA,
    gold_schema=GOLD_SCHEMA,
    source_table=SOURCE_TABLE,
    target_table=TARGET_TABLE,
    write_mode=WRITE_MODE,
    logger=logger,
    audit=audit
)

dim_employee.execute()

# COMMAND ----------

# display(
#     spark.table(
#         f"{CATALOG_NAME}.{GOLD_SCHEMA}.{TARGET_TABLE}"
#     )
# )

# COMMAND ----------

# %sql
# select * from brickbuilder.audit.pipeline_execution_audit where layer='Gold';

# COMMAND ----------

# %sql
# select * from brickbuilder.audit.pipeline_execution_logs where component='dim_employee' order by log_time asc;