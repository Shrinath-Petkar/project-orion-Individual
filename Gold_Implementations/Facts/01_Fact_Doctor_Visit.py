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
SOURCE_TABLE = f"{CATALOG_NAME}.{SILVER_SCHEMA}.medisphere_doctor_visit"
TARGET_TABLE = f"{CATALOG_NAME}.{GOLD_SCHEMA}.fact_doctor_visit"
WRITE_MODE = "overwrite"

# COMMAND ----------

class FactDoctorVisit:
    """
    Purpose:
    Creates the Gold Fact Doctor Visit table by transforming
    Doctor Visit transactional data and replacing business keys
    with surrogate keys from Gold Dimension tables.
    """

    def __init__(self,audit):
        """
        Initializes the FactDoctorVisit class by configuring
        source and target tables, write mode, logger,
        and required instance variables.
        """

        self.logger = Logger("Fact_Doctor_Visit")
        self.audit = audit

        self.source_table = SOURCE_TABLE
        self.target_table = TARGET_TABLE
        self.write_mode = WRITE_MODE

        self.df = None

        self.logger.info("Fact Doctor Visit Initialization Completed")

    # ============================================================
    # Read Source
    # ============================================================

    def read_source(self):
        """
        Reads the Doctor Visit transactional data from the
        Silver layer, validates that the source table is not
        empty, and stores the DataFrame for further processing.
        """

        try:

            self.logger.info(f"Reading Source Table : {self.source_table}")

            self.df = spark.table(self.source_table)

            Validation.validate_not_empty(
                self.df,
                self.source_table
            )
            self.audit.info(
                event="Read Source",
                message=f"Loaded source table {self.source_table}"
            )
            self.logger.info(
                f"Successfully Read {self.df.count()} Records"
            )

        except Exception as ex:

            self.logger.error(
                f"Error Reading Source Table : {str(ex)}"
            )

            raise

    # ============================================================
    # Read Dimensions
    # ============================================================

    def read_dimensions(self):
        """
            Reads the required Gold Dimension tables including
            Date, Employee, Doctor, and Brand, which are used
            to replace business keys with surrogate keys.
        """
        try:

            self.logger.info("Reading Gold Dimension Tables")

            self.dim_date = spark.table(
                f"{CATALOG_NAME}.{GOLD_SCHEMA}.dim_date"
            )

            self.dim_employee = spark.table(
                f"{CATALOG_NAME}.{GOLD_SCHEMA}.dim_employee"
            )

            self.dim_doctor = spark.table(
                f"{CATALOG_NAME}.{GOLD_SCHEMA}.dim_doctor"
            )

            self.dim_brand = spark.table(
                f"{CATALOG_NAME}.{GOLD_SCHEMA}.dim_brand"
            )

            self.logger.info("Dimension Tables Loaded Successfully")
            self.audit.info(
                event="Read Dimensions",
                message="Dimension tables loaded successfully."
            )
        except Exception as ex:

            self.logger.error(
                f"Error Reading Dimension Tables : {str(ex)}"
            )

            raise

    # ============================================================
    # Lookup Dimension Keys
    # ============================================================

    def lookup_dimension_keys(self):
        """
        Performs lookups against Gold Dimension tables to
        replace business keys with surrogate keys for Date,
        Employee, Doctor, and Brand dimensions.
        """
        try:

            self.logger.info("Looking up Dimension Keys")

            # Prepare Source Columns
            self.df = (
                self.df
                .withColumn("visit_date", F.to_date("visit_date"))
                .withColumn("doctor_id", F.trim(F.col("doctor_id")))
                .withColumn("fso_id", F.trim(F.col("fso_id")))
                .withColumn(
                    "brand_discussed",
                    F.upper(F.trim(F.col("brand_discussed")))
                )
            )

            # Normalize Brand Dimension
            dim_brand = (
                self.dim_brand
                .withColumn(
                    "brand_discussed",
                    F.upper(F.trim(F.col("brand")))
                )
                .select(
                    "brand_discussed",
                    "brand_key"
                )
            )

            # Lookup Keys
            self.df = (

                self.df

                # Date
                .join(
                    F.broadcast(
                        self.dim_date.select(
                            F.col("full_date").alias("visit_date_dim"),
                            "date_key"
                        )
                    ),
                    self.df.visit_date == F.col("visit_date_dim"),
                    "left"
                )
                .drop("visit_date_dim")

                # Employee
                .join(
                    F.broadcast(
                        self.dim_employee.select(
                            F.col("employee_id").alias("fso_id"),
                            "employee_key"
                        )
                    ),
                    "fso_id",
                    "left"
                )

                # Doctor
                .join(
                    F.broadcast(
                        self.dim_doctor.select(
                            "doctor_id",
                            "doctor_key"
                        )
                    ),
                    "doctor_id",
                    "left"
                )

                # Brand
                .join(
                    F.broadcast(dim_brand),
                    "brand_discussed",
                    "left"
                )

            )

            self.logger.info("Dimension Lookup Completed")
            self.audit.info(
                event="Dimension Lookup",
                message="Dimension surrogate keys mapped successfully."
            )
            # Debug (remove later)
            self.df.filter(
                F.col("brand_key").isNull()
            )

        except Exception as ex:

            self.logger.error(
                f"Error Looking up Dimension Keys : {str(ex)}"
            )

            raise

    # ============================================================
    # Transform
    # ============================================================

    def transform(self):
        """
        Applies business transformations, converts data types,
        handles null values, and prepares the final schema
        for the Fact Doctor Visit table.
        """
        try:

            self.logger.info("Transforming Fact Doctor Visit Data")

            self.df = (
                self.df
                .withColumn(
                    "samples_given",
                    F.coalesce(
                        F.col("samples_given").cast("int"),
                        F.lit(0)
                    )
                )
                .withColumn(
                    "call_duration_min",
                    F.coalesce(
                        F.col("call_duration_min").cast("int"),
                        F.lit(0)
                    )
                )
                .select(
                    "visit_id",
                    "visit_date",
                    "date_key",
                    "employee_key",
                    "doctor_key",
                    "brand_key",
                    "samples_given",
                    "call_duration_min",
                    "call_status"
                )
            )

            self.logger.info("Transformation Completed Successfully")
            self.audit.info(
                event="Transformation",
                message="Fact Doctor Visit transformed successfully."
            )
        except Exception as ex:

            self.logger.error(
                f"Error Transforming Data : {str(ex)}"
            )

            raise

    # ============================================================
    # Validation
    # ============================================================

    def validate_dataframe(self):
        """
        Validates the transformed DataFrame by checking for
        empty datasets, null surrogate keys, and duplicate
        business keys before loading into the Gold layer.
        """
        try:

            self.logger.info("Validating Fact Data")

            Validation.validate_not_empty(
                self.df,
                self.target_table
            )

            Validation.validate_nulls(self.df, "date_key")
            Validation.validate_nulls(self.df, "employee_key")
            Validation.validate_nulls(self.df, "doctor_key")
            Validation.validate_nulls(self.df, "brand_key")

            Validation.validate_duplicates(
                self.df,
                "visit_id"
            )

            self.logger.info(
                "Validation Completed Successfully"
            )
            self.audit.info(
                event="Validation",
                message="Fact Doctor Visit validation completed."
            )
        except Exception as ex:

            self.logger.error(
                f"Validation Failed : {str(ex)}"
            )

            raise

    # ============================================================
    # Write Delta
    # ============================================================

    def write_delta(self):
        """
        Writes the validated Fact Doctor Visit DataFrame
        to the Gold Delta table using the configured
        write mode.
        """
        try:

            self.logger.info(
                f"Writing Data to {self.target_table}"
            )

            (
                self.df.write
                .mode(self.write_mode)
                .format("delta")
                .saveAsTable(self.target_table)
            )

            self.logger.info(
                "Fact Table Created Successfully"
            )
            self.audit.info(
                event="Write Gold",
                message="Fact Doctor Visit written successfully."
            )
        except Exception as ex:

            self.logger.error(
                f"Error Writing Fact Table : {str(ex)}"
            )

            raise

    # ============================================================
    # Execute
    # ============================================================

    def process(self):

        self.read_source()

        records_read = self.df.count()

        self.read_dimensions()

        self.lookup_dimension_keys()

        self.transform()

        self.validate_dataframe()

        records_written = self.df.count()

        self.write_delta()

        self.logger.info("=" * 60)
        self.logger.info(
            "Fact Doctor Visit Pipeline Completed"
        )
        self.logger.info("=" * 60)

        return {

            "records_read": records_read,

            "records_written": records_written,

            "records_rejected": 0

        }
    def execute(self):

        self.audit.execute_pipeline(

            component="fact_doctor_visit",

            pipeline_name="fact_doctor_visit",

            layer="Gold",

            source_system="Silver",

            source_path=None,

            source_file="medisphere_doctor_visit",

            source_sheet=None,

            target_catalog=CATALOG_NAME,

            target_schema=GOLD_SCHEMA,

            target_table="fact_doctor_visit",

            pipeline_function=self.process

        )

# COMMAND ----------

audit = AuditHelper(

    spark=spark,

    audit_table=AUDIT_TABLE,

    log_table=LOG_TABLE

)

fact_doctor_visit = FactDoctorVisit(

    audit=audit

)

fact_doctor_visit.execute()

# COMMAND ----------

# display(
#     spark.table(f"{CATALOG_NAME}.{GOLD_SCHEMA}.fact_doctor_visit")
# )

# COMMAND ----------

# %sql
# select * from brickbuilder.audit.pipeline_execution_audit where layer='Gold';

# COMMAND ----------

# %sql
# select * from brickbuilder.audit.pipeline_execution_logs where component='fact_doctor_visit' order by log_time asc;