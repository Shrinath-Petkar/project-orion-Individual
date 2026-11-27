# Databricks notebook source
# MAGIC %md
# MAGIC #01 Primary Sales

# COMMAND ----------

from pyspark.sql import functions as F
import logging

# ===============================================
# Logger Configuration
# ===============================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger("KPI_Primary_Sales")


class KPIPrimarySales:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_sales_df = None
        self.dim_date_df = None
        self.dim_territory_df = None

        self.df_join = None
        self.df_selected = None
        self.df_primary_sales = None

        self.logger = logger


    # ===============================================
    # Read Tables
    # ===============================================

    def read_data(self):

        try:

            self.logger.info("Reading Gold Tables")

            self.fact_sales_df = spark.table(f"{self.catalog}.{self.schema}.fact_sales")

            self.dim_date_df = spark.table(f"{self.catalog}.{self.schema}.dim_date")

            self.dim_territory_df = spark.table(f"{self.catalog}.{self.schema}.dim_territory")

            self.logger.info("Gold Tables Loaded Successfully")

        except Exception as e:

            self.logger.error(f"Read Error : {e}")

            raise


    # ===============================================
    # Join DataFrames
    # ===============================================

    def create_join_dataframe(self):

        try:

            self.logger.info("Joining Fact & Dimension Tables")

            self.df_join = (

                self.fact_sales_df.alias("fs")

                .join(
                    self.dim_territory_df.alias("dt"),
                    "territory_key",
                    "inner"
                )

                .join(
                    self.dim_date_df.alias("dd"),
                    "date_key",
                    "inner"
                )

            )

            self.logger.info("Join Completed")

        except Exception as e:

            self.logger.error(f"Join Error : {e}")

            raise


    # ===============================================
    # Required Columns
    # ===============================================

    def create_selected_dataframe(self):

        try:

            self.logger.info("Selecting Required Columns")

            self.df_selected = (

                self.df_join.select(

                    "territory_key",

                    "territory",

                    "year",

                    "month",

                    "month_name",

                    "primary_sales"

                )

            )

            self.logger.info("Column Selection Completed")

        except Exception as e:

            self.logger.error(f"Selection Error : {e}")

            raise


    # ===============================================
    # KPI Calculation
    # ===============================================

    def calculate_primary_sales(self):

        try:

            self.logger.info("Calculating Primary Sales KPI")

            self.df_primary_sales = (

                self.df_selected

                .groupBy(

                    "territory_key",

                    "territory",

                    "year",

                    "month",

                    "month_name"

                )

                .agg(

                    F.sum("primary_sales").alias("primary_sales")

                )

            )

            self.logger.info("Aggregation Completed")

        except Exception as e:

            self.logger.error(f"Aggregation Error : {e}")

            raise


    # ===============================================
    # Validation
    # ===============================================

    def validate(self):

        try:

            if len(self.df_primary_sales.take(1)) == 0:

                raise Exception("Primary Sales KPI DataFrame is Empty")

            self.logger.info("Validation Successful")

        except Exception as e:

            self.logger.error(f"Validation Error : {e}")

            raise


    # ===============================================
    # Create Temporary View
    # ===============================================

    def write_data(self):

        try:

            self.logger.info("Creating Temporary View")

            self.df_primary_sales.createOrReplaceTempView(
                "kpi_primary_sales"
            )

            self.logger.info("Temporary View Created Successfully")

        except Exception as e:

            self.logger.error(f"View Creation Error : {e}")

            raise


    # ===============================================
    # Execute
    # ===============================================

    def execute(self):

        self.read_data()

        self.create_join_dataframe()

        self.create_selected_dataframe()

        self.calculate_primary_sales()

        self.validate()

        self.write_data()

        self.logger.info("Primary Sales KPI Completed Successfully")


obj = KPIPrimarySales()

obj.execute()

display(obj.df_primary_sales)

# Query the temporary view if needed
# display(spark.sql("SELECT * FROM kpi_primary_sales"))

# COMMAND ----------

# MAGIC %md
# MAGIC #02 Secondary Sales

# COMMAND ----------

# DBTITLE 1,Cell 6
from pyspark.sql import functions as F
import logging

class KPISecondarySales:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_sales_df = None
        self.dim_date_df = None
        self.dim_territory_df = None

        self.df_join = None
        self.df_selected = None
        self.df_secondary_sales = None

        self.logger = logging.getLogger("KPI_Secondary_Sales")




    # ===============================================
    # Read Tables
    # ===============================================

    def read_data(self):

        try:

            self.logger.info("Reading Gold Tables")

            self.fact_sales_df = spark.table(f"{self.catalog}.{self.schema}.fact_sales")

            self.dim_date_df = spark.table(f"{self.catalog}.{self.schema}.dim_date")

            self.dim_territory_df = spark.table(f"{self.catalog}.{self.schema}.dim_territory")

            self.logger.info("Gold Tables Loaded Successfully")

        except Exception as e:

            self.logger.error(f"Read Error : {e}")

            raise


    # ===============================================
    # Join DataFrames
    # ===============================================

    def create_join_dataframe(self):

        try:

            self.logger.info("Joining Fact & Dimension Tables")

            self.df_join = (

                self.fact_sales_df.alias("fs")

                .join(
                    self.dim_territory_df.alias("dt"),
                    "territory_key",
                    "inner"
                )

                .join(
                    self.dim_date_df.alias("dd"),
                    "date_key",
                    "inner"
                )

            )

            self.logger.info("Join Completed Successfully")

        except Exception as e:

            self.logger.error(f"Join Error : {e}")

            raise


    # ===============================================
    # Selected Columns
    # ===============================================

    def create_selected_dataframe(self):

        try:

            self.logger.info("Selecting Required Columns")

            self.df_selected = (

                self.df_join.select(

                    "territory_key",

                    "territory",

                    "year",

                    "month",

                    "month_name",

                    "secondary_sales"

                )

            )

            self.logger.info("Column Selection Completed")

        except Exception as e:

            self.logger.error(f"Selection Error : {e}")

            raise


    # ===============================================
    # KPI Aggregation
    # ===============================================

    def calculate_secondary_sales(self):

        try:

            self.logger.info("Calculating Secondary Sales KPI")

            self.df_secondary_sales = (

                self.df_selected

                .groupBy(

                    "territory_key",

                    "territory",

                    "year",

                    "month",

                    "month_name"

                )

                .agg(

                    F.sum("secondary_sales").alias("secondary_sales")

                )

            )

            self.logger.info("Aggregation Completed")

        except Exception as e:

            self.logger.error(f"Aggregation Error : {e}")

            raise


    # ===============================================
    # Validation
    # ===============================================

    def validate(self):

        try:

            if len(self.df_secondary_sales.take(1)) == 0:

                raise Exception("Secondary Sales KPI DataFrame is Empty")

            self.logger.info("Validation Successful")

        except Exception as e:

            self.logger.error(f"Validation Error : {e}")

            raise


    # ===============================================
# Create Temporary View
# ===============================================

    def write_data(self):

            try:

                self.logger.info("Creating Temporary View")

                self.df_secondary_sales.createOrReplaceTempView(
                    "kpi_secondary_sales"
                )

                self.logger.info("Temporary View Created Successfully")

            except Exception as e:

                self.logger.error(f"View Creation Error : {e}")

                raise


    # ===============================================
    # Execute
    # ===============================================

    def execute(self):

        self.read_data()

        self.create_join_dataframe()

        self.create_selected_dataframe()

        self.calculate_secondary_sales()

        self.validate()

        self.write_data()

        self.logger.info("Secondary Sales KPI Completed Successfully")


obj = KPISecondarySales()

obj.execute()

display(obj.df_secondary_sales)

# COMMAND ----------

# MAGIC %md
# MAGIC #03 Growth %

# COMMAND ----------

from pyspark.sql import functions as F
import logging

# ===============================================
# Logger Configuration
# ===============================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    force=True
)

logger = logging.getLogger("KPI_Growth_Percentage")


class KPIGrowthPercentage:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_sales_df = None
        self.dim_date_df = None
        self.dim_territory_df = None

        self.df_join = None
        self.df_selected = None
        self.df_growth = None

        self.logger = logger


    # ===============================================
    # Read Tables
    # ===============================================

    def read_data(self):

        try:

            self.logger.info("Reading Gold Tables")

            self.fact_sales_df = spark.table(f"{self.catalog}.{self.schema}.fact_sales")

            self.dim_date_df = spark.table(f"{self.catalog}.{self.schema}.dim_date")

            self.dim_territory_df = spark.table(f"{self.catalog}.{self.schema}.dim_territory")

            self.logger.info("Gold Tables Loaded Successfully")

        except Exception as e:

            self.logger.error(f"Read Error : {e}")

            raise


    # ===============================================
    # Join DataFrames
    # ===============================================

    def create_join_dataframe(self):

        try:

            self.logger.info("Joining Fact & Dimension Tables")

            self.df_join = (

                self.fact_sales_df.alias("fs")

                .join(
                    self.dim_territory_df.alias("dt"),
                    "territory_key",
                    "inner"
                )

                .join(
                    self.dim_date_df.alias("dd"),
                    "date_key",
                    "inner"
                )

            )

            self.logger.info("Join Completed Successfully")

        except Exception as e:

            self.logger.error(f"Join Error : {e}")

            raise


    # ===============================================
    # Select Required Columns
    # ===============================================

    def create_selected_dataframe(self):

        try:

            self.logger.info("Selecting Required Columns")

            self.df_selected = (

                self.df_join.select(

                    "territory_key",

                    "territory",

                    "year",

                    "month",

                    "month_name",

                    "growth_pct"

                )

            )

            self.logger.info("Column Selection Completed")

        except Exception as e:

            self.logger.error(f"Selection Error : {e}")

            raise


    # ===============================================
    # KPI Calculation
    # ===============================================

    def calculate_growth_percentage(self):

        try:

            self.logger.info("Calculating Growth Percentage KPI")

            self.df_growth = (

                self.df_selected

                .groupBy(

                    "territory_key",

                    "territory",

                    "year",

                    "month",

                    "month_name"

                )

                .agg(

                    F.round(

                        F.avg("growth_pct"),

                        2

                    ).alias("growth_percentage")

                )

            )

            self.logger.info("Aggregation Completed")

        except Exception as e:

            self.logger.error(f"Aggregation Error : {e}")

            raise


    # ===============================================
    # Validation
    # ===============================================

    def validate(self):

        try:

            if len(self.df_growth.head(1)) == 0:

                raise Exception("Growth Percentage KPI DataFrame is Empty")

            self.logger.info("Validation Successful")

        except Exception as e:

            self.logger.error(f"Validation Error : {e}")

            raise


    # ===============================================
    # Create Temporary View
    # ===============================================

    def write_data(self):

        try:

            self.logger.info("Creating Temporary View")

            self.df_growth.createOrReplaceTempView(
                "kpi_growth_percentage"
            )

            self.logger.info("Temporary View Created Successfully")

        except Exception as e:

            self.logger.error(f"View Creation Error : {e}")

            raise


    # ===============================================
    # Execute
    # ===============================================

    def execute(self):

        self.read_data()

        self.create_join_dataframe()

        self.create_selected_dataframe()

        self.calculate_growth_percentage()

        self.validate()

        self.write_data()

        self.logger.info("Growth Percentage KPI Completed Successfully")


obj = KPIGrowthPercentage()

obj.execute()

display(obj.df_growth)

# Optional:
# display(spark.sql("SELECT * FROM kpi_growth_percentage"))

# COMMAND ----------

# MAGIC %md
# MAGIC #04 Achievement % 

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime


class KPIAchievementPercentage:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_sales_df = None
        self.dim_date_df = None
        self.dim_territory_df = None

        self.df_join = None
        self.df_selected = None
        self.df_achievement = None

    # ===============================================
    # Logger
    # ===============================================

    def log(self, message):

        print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {message}")

    # ===============================================
    # Read Tables
    # ===============================================

    def read_data(self):

        try:

            self.log("Reading Gold Tables...")

            self.fact_sales_df = spark.table(f"{self.catalog}.{self.schema}.fact_sales")

            self.dim_date_df = spark.table(f"{self.catalog}.{self.schema}.dim_date")

            self.dim_territory_df = spark.table(f"{self.catalog}.{self.schema}.dim_territory")

            self.log("Gold Tables Loaded Successfully")

        except Exception as e:

            self.log(f"Read Error : {e}")

            raise

    # ===============================================
    # Join DataFrames
    # ===============================================

    def create_join_dataframe(self):

        try:

            self.log("Joining Fact & Dimension Tables...")

            self.df_join = (

                self.fact_sales_df.alias("fs")

                .join(
                    self.dim_territory_df.alias("dt"),
                    "territory_key",
                    "inner"
                )

                .join(
                    self.dim_date_df.alias("dd"),
                    "date_key",
                    "inner"
                )

            )

            self.log("Join Completed Successfully")

        except Exception as e:

            self.log(f"Join Error : {e}")

            raise

    # ===============================================
    # Select Required Columns
    # ===============================================

    def create_selected_dataframe(self):

        try:

            self.log("Selecting Required Columns...")

            self.df_selected = (

                self.df_join.select(

                    "territory_key",

                    "territory",

                    "year",

                    "month",

                    "month_name",

                    "achievement_pct"

                )

            )

            self.log("Column Selection Completed")

        except Exception as e:

            self.log(f"Selection Error : {e}")

            raise

    # ===============================================
    # KPI Calculation
    # ===============================================

    def calculate_achievement_percentage(self):

        try:

            self.log("Calculating Achievement Percentage KPI...")

            self.df_achievement = (

                self.df_selected

                .groupBy(

                    "territory_key",

                    "territory",

                    "year",

                    "month",

                    "month_name"

                )

                .agg(

                    F.round(

                        F.avg("achievement_pct"),

                        2

                    ).alias("achievement_percentage")

                )

            )

            self.log("Aggregation Completed")

        except Exception as e:

            self.log(f"Aggregation Error : {e}")

            raise

    # ===============================================
    # Validation
    # ===============================================

    def validate(self):

        try:

            if len(self.df_achievement.head(1)) == 0:

                raise Exception("Achievement Percentage KPI DataFrame is Empty")

            self.log("Validation Successful")

        except Exception as e:

            self.log(f"Validation Error : {e}")

            raise

    # ===============================================
    # Create Temporary View
    # ===============================================

    def create_temp_view(self):

        try:

            self.log("Creating Temporary View...")

            self.df_achievement.createOrReplaceTempView(
                "vw_kpi_achievement_percentage"
            )

            self.log("Temporary View Created Successfully")

        except Exception as e:

            self.log(f"Temp View Error : {e}")

            raise

    # ===============================================
    # Execute
    # ===============================================

    def execute(self):

        self.read_data()

        self.create_join_dataframe()

        self.create_selected_dataframe()

        self.calculate_achievement_percentage()

        self.validate()

        self.create_temp_view()

        self.log("Achievement Percentage KPI Completed Successfully")


obj = KPIAchievementPercentage()

obj.execute()

display(obj.df_achievement)

# COMMAND ----------

# MAGIC %md
# MAGIC #05 Doctor Coverage %

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime


class KPIDoctorCoverage:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_fso_df = None
        self.dim_territory_df = None

        self.df_join = None
        self.df_selected = None
        self.df_doctor_coverage = None

    # ===============================================
    # Logger
    # ===============================================

    def log(self, message):

        print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {message}")

    # ===============================================
    # Read Tables
    # ===============================================

    def read_data(self):

        try:

            self.log("Reading Gold Tables...")

            self.fact_fso_df = spark.table(
                f"{self.catalog}.{self.schema}.fact_fso_performance"
            )

            self.dim_territory_df = spark.table(
                f"{self.catalog}.{self.schema}.dim_territory"
            )

            self.log("Gold Tables Loaded Successfully")

        except Exception as e:

            self.log(f"Read Error : {e}")

            raise

    # ===============================================
    # Join DataFrames
    # ===============================================

    def create_join_dataframe(self):

        try:

            self.log("Joining Fact & Dimension Tables...")

            self.df_join = (

                self.fact_fso_df.alias("f")

                .join(

                    self.dim_territory_df.alias("t"),

                    "territory_key",

                    "inner"

                )

            )

            self.log("Join Completed Successfully")

        except Exception as e:

            self.log(f"Join Error : {e}")

            raise

    # ===============================================
    # Select Required Columns
    # ===============================================

    def create_selected_dataframe(self):

        try:

            self.log("Selecting Required Columns...")

            self.df_selected = (

                self.df_join.select(

                    "employee_key",

                    "territory_key",

                    "territory",

                    "coverage_pct"

                )

            )

            self.log("Column Selection Completed")

        except Exception as e:

            self.log(f"Selection Error : {e}")

            raise

    # ===============================================
    # KPI Calculation
    # ===============================================

    def calculate_doctor_coverage(self):

        try:

            self.log("Calculating Doctor Coverage KPI...")

            self.df_doctor_coverage = (

                self.df_selected

                .groupBy(

                    "territory_key",

                    "territory"

                )

                .agg(

                    F.round(

                        F.avg("coverage_pct"),

                        2

                    ).alias("doctor_coverage_pct")

                )

            )

            self.log("Aggregation Completed")

        except Exception as e:

            self.log(f"Aggregation Error : {e}")

            raise

    # ===============================================
    # Validation
    # ===============================================

    def validate(self):

        try:

            if len(self.df_doctor_coverage.head(1)) == 0:

                raise Exception("Doctor Coverage KPI DataFrame is Empty")

            self.log("Validation Successful")

        except Exception as e:

            self.log(f"Validation Error : {e}")

            raise

    # ===============================================
    # Create Temporary View
    # ===============================================

    def create_temp_view(self):

        try:

            self.log("Creating Temporary View...")

            self.df_doctor_coverage.createOrReplaceTempView(
                "vw_kpi_doctor_coverage"
            )

            self.log("Temporary View Created Successfully")

        except Exception as e:

            self.log(f"Temp View Error : {e}")

            raise

    # ===============================================
    # Execute
    # ===============================================

    def execute(self):

        self.read_data()

        self.create_join_dataframe()

        self.create_selected_dataframe()

        self.calculate_doctor_coverage()

        self.validate()

        self.create_temp_view()

        self.log("Doctor Coverage KPI Completed Successfully")


obj = KPIDoctorCoverage()

obj.execute()

display(obj.df_doctor_coverage)

# COMMAND ----------

# MAGIC %md
# MAGIC #06 Compliance %

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime


class KPICompliancePercentage:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_fso_df = None
        self.dim_territory_df = None

        self.df_join = None
        self.df_selected = None
        self.df_compliance = None

    # ===============================================
    # Logger
    # ===============================================

    def log(self, message):

        print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {message}")

    # ===============================================
    # Read Tables
    # ===============================================

    def read_data(self):

        try:

            self.log("Reading Gold Tables...")

            self.fact_fso_df = spark.table(
                f"{self.catalog}.{self.schema}.fact_fso_performance"
            )

            self.dim_territory_df = spark.table(
                f"{self.catalog}.{self.schema}.dim_territory"
            )

            self.log("Gold Tables Loaded Successfully")

        except Exception as e:

            self.log(f"Read Error : {e}")

            raise

    # ===============================================
    # Join DataFrames
    # ===============================================

    def create_join_dataframe(self):

        try:

            self.log("Joining Fact & Dimension Tables...")

            self.df_join = (

                self.fact_fso_df.alias("f")

                .join(

                    self.dim_territory_df.alias("d"),

                    "territory_key",

                    "inner"

                )

            )

            self.log("Join Completed Successfully")

        except Exception as e:

            self.log(f"Join Error : {e}")

            raise

    # ===============================================
    # Select Required Columns
    # ===============================================

    def create_selected_dataframe(self):

        try:

            self.log("Selecting Required Columns...")

            self.df_selected = (

                self.df_join.select(

                    "territory_key",

                    "territory",

                    "employee_key",

                    "compliance_pct"

                )

            )

            self.log("Column Selection Completed")

        except Exception as e:

            self.log(f"Selection Error : {e}")

            raise

    # ===============================================
    # KPI Calculation
    # ===============================================

    def calculate_compliance_percentage(self):

        try:

            self.log("Calculating Compliance Percentage KPI...")

            self.df_compliance = (

                self.df_selected

                .groupBy(

                    "territory_key",

                    "territory"

                )

                .agg(

                    F.round(

                        F.avg("compliance_pct"),

                        2

                    ).alias("compliance_percentage")

                )

            )

            self.log("Aggregation Completed")

        except Exception as e:

            self.log(f"Aggregation Error : {e}")

            raise

    # ===============================================
    # Validation
    # ===============================================

    def validate(self):

        try:

            if len(self.df_compliance.head(1)) == 0:

                raise Exception("Compliance KPI DataFrame is Empty")

            self.log("Validation Successful")

        except Exception as e:

            self.log(f"Validation Error : {e}")

            raise

    # ===============================================
    # Create Temporary View
    # ===============================================

    def create_temp_view(self):

        try:

            self.log("Creating Temporary View...")

            self.df_compliance.createOrReplaceTempView(
                "vw_kpi_compliance_percentage"
            )

            self.log("Temporary View Created Successfully")

        except Exception as e:

            self.log(f"Temp View Error : {e}")

            raise

    # ===============================================
    # Execute
    # ===============================================

    def execute(self):

        self.read_data()

        self.create_join_dataframe()

        self.create_selected_dataframe()

        self.calculate_compliance_percentage()

        self.validate()

        self.create_temp_view()

        self.log("Compliance KPI Completed Successfully")


obj = KPICompliancePercentage()

obj.execute()

display(obj.df_compliance)

# COMMAND ----------

# MAGIC %md
# MAGIC # 07 Training Compliance %

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime


class KPITrainingCompliance:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_training_df = None
        self.dim_employee_df = None
        self.dim_date_df = None

        self.df_join = None
        self.df_selected = None
        self.df_training_compliance = None

    # ===============================================
    # Logger
    # ===============================================

    def log(self, message):

        print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {message}")

    # ===============================================
    # Read Tables
    # ===============================================

    def read_data(self):

        try:

            self.log("Reading Gold Tables...")

            self.fact_training_df = spark.table(
                f"{self.catalog}.{self.schema}.fact_training"
            )

            self.dim_employee_df = spark.table(
                f"{self.catalog}.{self.schema}.dim_employee"
            )

            self.dim_date_df = spark.table(
                f"{self.catalog}.{self.schema}.dim_date"
            )

            self.log("Gold Tables Loaded Successfully")

        except Exception as e:

            self.log(f"Read Error : {e}")

            raise

    # ===============================================
    # Join DataFrames
    # ===============================================

    def create_join_dataframe(self):

        try:

            self.log("Joining Fact & Dimension Tables...")

            self.df_join = (

                self.fact_training_df

                .join(
                    self.dim_employee_df,
                    "employee_key",
                    "inner"
                )

                .join(
                    self.dim_date_df,
                    "date_key",
                    "inner"
                )

            )

            self.log("Join Completed Successfully")

        except Exception as e:

            self.log(f"Join Error : {e}")

            raise

    # ===============================================
    # Select Required Columns
    # ===============================================

    def create_selected_dataframe(self):

        try:

            self.log("Selecting Required Columns...")

            self.df_selected = self.df_join.select(

                "employee_key",

                "employee_id",

                "employee_name",

                "designation",

                "territory",

                "training_name",

                "status",

                "quiz_score",

                "year",

                "month",

                "month_name"

            )

            self.log("Column Selection Completed")

        except Exception as e:

            self.log(f"Selection Error : {e}")

            raise

    # ===============================================
    # KPI Calculation
    # ===============================================

    def calculate_training_compliance(self):

        try:

            self.log("Calculating Training Compliance KPI...")

            self.df_training_compliance = (

                self.df_selected

                .groupBy(

                    "employee_key",

                    "employee_id",

                    "employee_name",

                    "designation",

                    "territory",

                    "year",

                    "month",

                    "month_name"

                )

                .agg(

                    F.count("*").alias("total_training"),

                    F.sum(

                        F.when(

                            F.lower(F.col("status")) == "completed",

                            1

                        ).otherwise(0)

                    ).alias("completed_training")

                )

                .withColumn(

                    "training_compliance_pct",

                    F.round(

                        (F.col("completed_training") * 100.0)

                        / F.col("total_training"),

                        2

                    )

                )

            )

            self.log("Aggregation Completed")

        except Exception as e:

            self.log(f"Aggregation Error : {e}")

            raise

    # ===============================================
    # Validation
    # ===============================================

    def validate(self):

        try:

            if len(self.df_training_compliance.head(1)) == 0:

                raise Exception("Training Compliance KPI DataFrame is Empty")

            self.log("Validation Successful")

        except Exception as e:

            self.log(f"Validation Error : {e}")

            raise

    # ===============================================
    # Create Temporary View
    # ===============================================

    def create_temp_view(self):

        try:

            self.log("Creating Temporary View...")

            self.df_training_compliance.createOrReplaceTempView(
                "vw_kpi_training_compliance"
            )

            self.log("Temporary View Created Successfully")

        except Exception as e:

            self.log(f"Temp View Error : {e}")

            raise

    # ===============================================
    # Execute
    # ===============================================

    def execute(self):

        self.read_data()

        self.create_join_dataframe()

        self.create_selected_dataframe()

        self.calculate_training_compliance()

        self.validate()

        self.create_temp_view()

        self.log("Training Compliance KPI Completed Successfully")


obj = KPITrainingCompliance()

obj.execute()

display(obj.df_training_compliance)

# COMMAND ----------

# MAGIC %md
# MAGIC #08 MTP Adherence %

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime


class KPIMTPAdherence:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_mtp_df = None
        self.dim_employee_df = None
        self.dim_date_df = None

        self.df_join = None
        self.df_selected = None
        self.df_mtp_adherence = None

    # ===============================================
    # Logger
    # ===============================================

    def log(self, message):

        print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {message}")

    # ===============================================
    # Read Tables
    # ===============================================

    def read_data(self):

        try:

            self.log("Reading Gold Tables...")

            self.fact_mtp_df = spark.table(
                f"{self.catalog}.{self.schema}.fact_mtp"
            )

            self.dim_employee_df = spark.table(
                f"{self.catalog}.{self.schema}.dim_employee"
            )

            self.dim_date_df = spark.table(
                f"{self.catalog}.{self.schema}.dim_date"
            )

            self.log("Gold Tables Loaded Successfully")

        except Exception as e:

            self.log(f"Read Error : {e}")

            raise

    # ===============================================
    # Join DataFrames
    # ===============================================

    def create_join_dataframe(self):

        try:

            self.log("Joining Fact & Dimension Tables...")

            self.df_join = (

                self.fact_mtp_df

                .join(
                    self.dim_employee_df,
                    "employee_key",
                    "inner"
                )

                .join(
                    self.dim_date_df,
                    "date_key",
                    "inner"
                )

            )

            self.log("Join Completed Successfully")

        except Exception as e:

            self.log(f"Join Error : {e}")

            raise

    # ===============================================
    # Select Required Columns
    # ===============================================

    def create_selected_dataframe(self):

        try:

            self.log("Selecting Required Columns...")

            self.df_selected = self.df_join.select(

                "employee_key",

                "employee_id",

                "employee_name",

                "designation",

                "territory",

                "year",

                "month",

                "month_name",

                "planned_doctors",

                "actual_doctors"

            )

            self.log("Column Selection Completed")

        except Exception as e:

            self.log(f"Selection Error : {e}")

            raise

    # ===============================================
    # KPI Calculation
    # ===============================================

    def calculate_mtp_adherence(self):

        try:

            self.log("Calculating MTP Adherence KPI...")

            self.df_mtp_adherence = (

                self.df_selected

                .groupBy(

                    "employee_key",

                    "employee_id",

                    "employee_name",

                    "designation",

                    "territory",

                    "year",

                    "month",

                    "month_name"

                )

                .agg(

                    F.sum("planned_doctors").alias("planned_doctors"),

                    F.sum("actual_doctors").alias("actual_doctors")

                )

                .withColumn(

                    "mtp_adherence_pct",

                    F.round(

                        F.when(

                            F.col("planned_doctors") == 0,

                            0

                        ).otherwise(

                            (F.col("actual_doctors") * 100.0)

                            / F.col("planned_doctors")

                        ),

                        2

                    )

                )

            )

            self.log("Aggregation Completed")

        except Exception as e:

            self.log(f"Aggregation Error : {e}")

            raise

    # ===============================================
    # Validation
    # ===============================================

    def validate(self):

        try:

            if len(self.df_mtp_adherence.head(1)) == 0:

                raise Exception("MTP Adherence KPI DataFrame is Empty")

            self.log("Validation Successful")

        except Exception as e:

            self.log(f"Validation Error : {e}")

            raise

    # ===============================================
    # Create Temporary View
    # ===============================================

    def create_temp_view(self):

        try:

            self.log("Creating Temporary View...")

            self.df_mtp_adherence.createOrReplaceTempView(
                "vw_kpi_mtp_adherence"
            )

            self.log("Temporary View Created Successfully")

        except Exception as e:

            self.log(f"Temp View Error : {e}")

            raise

    # ===============================================
    # Execute
    # ===============================================

    def execute(self):

        self.read_data()

        self.create_join_dataframe()

        self.create_selected_dataframe()

        self.calculate_mtp_adherence()

        self.validate()

        self.create_temp_view()

        self.log("MTP Adherence KPI Completed Successfully")


obj = KPIMTPAdherence()

obj.execute()

display(obj.df_mtp_adherence)