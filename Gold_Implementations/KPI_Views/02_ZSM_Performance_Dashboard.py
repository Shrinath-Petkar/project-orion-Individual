# Databricks notebook source
# MAGIC %md
# MAGIC #09 Territory Sales

# COMMAND ----------

from pyspark.sql import functions as F

class KPITerritorySales:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_sales_df = None
        self.dim_territory_df = None
        self.dim_date_df = None

        self.df_join = None
        self.df_selected = None
        self.df_territory_sales = None

    # ======================================================
    # Read Tables
    # ======================================================

    def read_data(self):

        try:

            print("Reading Gold Tables...")

            self.fact_sales_df = spark.table(f"{self.catalog}.{self.schema}.fact_sales")

            self.dim_territory_df = spark.table(f"{self.catalog}.{self.schema}.dim_territory")

            self.dim_date_df = spark.table(f"{self.catalog}.{self.schema}.dim_date")

            print("Tables Loaded Successfully")

        except Exception as e:

            print(f"Read Error : {e}")

            raise


    # ======================================================
    # Join DataFrames
    # ======================================================

    def create_join_dataframe(self):

        try:

            print("Joining Tables...")

            self.df_join = (

                self.fact_sales_df

                .join(
                    self.dim_territory_df,
                    "territory_key",
                    "inner"
                )

                .join(
                    self.dim_date_df,
                    "date_key",
                    "inner"
                )

            )

            print("Join Completed")

        except Exception as e:

            print(f"Join Error : {e}")

            raise


    # ======================================================
    # Select Columns
    # ======================================================

    def create_selected_dataframe(self):

        try:

            print("Selecting Required Columns...")

            self.df_selected = self.df_join.select(

                "territory_key",
                "territory",
                "year",
                "month",
                "month_name",
                "primary_sales",
                "secondary_sales"

            )

            print("Selection Completed")

        except Exception as e:

            print(f"Selection Error : {e}")

            raise


    # ======================================================
    # Territory Sales KPI
    # ======================================================

    def calculate_territory_sales(self):

        try:

            print("Calculating Territory Sales KPI...")

            self.df_territory_sales = (

                self.df_selected

                .groupBy(

                    "territory_key",
                    "territory",
                    "year",
                    "month",
                    "month_name"

                )

                .agg(

                    F.sum("primary_sales").alias("primary_sales"),

                    F.sum("secondary_sales").alias("secondary_sales")

                )

                .withColumn(

                    "territory_sales",

                    F.col("primary_sales") + F.col("secondary_sales")

                )

            )

            print("Aggregation Completed")

        except Exception as e:

            print(f"Aggregation Error : {e}")

            raise


    # ======================================================
    # Validation
    # ======================================================

    def validate(self):

        try:

            if self.df_territory_sales.count() == 0:

                raise Exception("Territory Sales KPI DataFrame is Empty")

            print("Validation Successful")

        except Exception as e:

            print(f"Validation Error : {e}")

            raise


    # ======================================================
    # Write KPI Table
    # ======================================================

    def write_data(self):

        try:

            print("Writing KPI Table...")

            (

                self.df_territory_sales.write

                .format("delta")

                .mode("overwrite")

                .saveAsTable(

                    f"{self.catalog}.{self.schema}.kpi_territory_sales"

                )

            )

            print("KPI Table Created Successfully")

        except Exception as e:

            print(f"Write Error : {e}")

            raise


    # ======================================================
    # Execute
    # ======================================================

    def execute(self):

        self.read_data()

        self.create_join_dataframe()

        self.create_selected_dataframe()

        self.calculate_territory_sales()

        self.validate()

        self.write_data()

        print("Territory Sales KPI Completed Successfully")


obj = KPITerritorySales()

obj.execute()

display(obj.df_territory_sales)

# COMMAND ----------

# MAGIC %md
# MAGIC #10 Doctor Calls

# COMMAND ----------

from pyspark.sql import functions as F

class KPIDoctorCalls:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_doctor_visit_df = None
        self.dim_employee_df = None
        self.dim_date_df = None

        self.df_join = None
        self.df_selected = None
        self.df_doctor_calls = None

    # ======================================================
    # Read Tables
    # ======================================================

    def read_data(self):

        try:

            print("Reading Gold Tables...")

            self.fact_doctor_visit_df = spark.table(f"{self.catalog}.{self.schema}.fact_doctor_visit")
            self.dim_employee_df = spark.table(f"{self.catalog}.{self.schema}.dim_employee")
            self.dim_date_df = spark.table(f"{self.catalog}.{self.schema}.dim_date")

            print("Gold Tables Loaded Successfully")

        except Exception as e:

            print(f"Read Error : {e}")
            raise

    # ======================================================
    # Join DataFrames
    # ======================================================

    def create_join_dataframe(self):

        try:

            print("Joining Fact & Dimension Tables...")

            self.df_join = (

                self.fact_doctor_visit_df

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

            print("Join Completed Successfully")

        except Exception as e:

            print(f"Join Error : {e}")
            raise

    # ======================================================
    # Selected DataFrame
    # ======================================================

    def create_selected_dataframe(self):

        try:

            print("Selecting Required Columns...")

            self.df_selected = self.df_join.select(

                "employee_key",
                "employee_id",
                "employee_name",
                "designation",
                "territory",
                "year",
                "month",
                "month_name"

            )

            print("Column Selection Completed")

        except Exception as e:

            print(f"Selection Error : {e}")
            raise

    # ======================================================
    # KPI Calculation
    # ======================================================

    def calculate_doctor_calls(self):

        try:

            print("Calculating Doctor Calls KPI...")

            self.df_doctor_calls = (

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

                    F.count("*").alias("doctor_calls")

                )

            )

            print("Aggregation Completed")

        except Exception as e:

            print(f"Aggregation Error : {e}")
            raise

    # ======================================================
    # Validation
    # ======================================================

    def validate(self):

        try:

            if self.df_doctor_calls.count() == 0:
                raise Exception("Doctor Calls KPI DataFrame is Empty")

            print("Validation Successful")

        except Exception as e:

            print(f"Validation Error : {e}")
            raise

    # ======================================================
    # Write KPI Table
    # ======================================================

    def write_data(self):

        try:

            print("Writing KPI Table...")

            (
                self.df_doctor_calls.write
                .format("delta")
                .mode("overwrite")
                .saveAsTable(f"{self.catalog}.{self.schema}.kpi_doctor_calls")
            )

            print("KPI Table Created Successfully")

        except Exception as e:

            print(f"Write Error : {e}")
            raise

    # ======================================================
    # Execute
    # ======================================================

    def execute(self):

        self.read_data()
        self.create_join_dataframe()
        self.create_selected_dataframe()
        self.calculate_doctor_calls()
        self.validate()
        self.write_data()

        print("Doctor Calls KPI Completed Successfully")


obj = KPIDoctorCalls()

obj.execute()

display(obj.df_doctor_calls)

# COMMAND ----------

# MAGIC %md
# MAGIC #11 Coverage %

# COMMAND ----------

# DBTITLE 1,Cell 6
from pyspark.sql import functions as F

class KPICoverage:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_doctor_visit_df = None
        self.dim_doctor_df = None
        self.dim_employee_df = None
        self.dim_date_df = None

        self.df_join = None
        self.df_selected = None
        self.df_coverage = None


    # ===============================================
    # Read Tables
    # ===============================================

    def read_data(self):

        try:

            print("Reading Gold Tables...")

            self.fact_doctor_visit_df = spark.table(f"{self.catalog}.{self.schema}.fact_doctor_visit")

            self.dim_doctor_df = spark.table(f"{self.catalog}.{self.schema}.dim_doctor")

            self.dim_employee_df = spark.table(f"{self.catalog}.{self.schema}.dim_employee")

            self.dim_date_df = spark.table(f"{self.catalog}.{self.schema}.dim_date")

            print("Gold Tables Loaded Successfully")

        except Exception as e:

            print(f"Read Error : {e}")

            raise


    # ===============================================
    # Join
    # ===============================================

    def create_join_dataframe(self):

        try:

            print("Joining Tables...")

            self.df_join = (

                self.fact_doctor_visit_df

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

                .join(
                    self.dim_doctor_df,
                    "doctor_key",
                    "inner"
                )

            )

            print("Join Completed")

        except Exception as e:

            print(f"Join Error : {e}")

            raise


    # ===============================================
    # Selected DataFrame
    # ===============================================

    def create_selected_dataframe(self):

        try:

            print("Selecting Required Columns...")

            self.df_selected = self.df_join.select(

                "employee_key",

                "employee_id",

                "employee_name",

                "designation",

                "territory",

                "doctor_key",

                "doctor_id",

                "year",

                "month",

                "month_name"

            )

            print("Column Selection Completed")

        except Exception as e:

            print(f"Selection Error : {e}")

            raise


    # ===============================================
    # KPI Calculation
    # ===============================================

    def calculate_coverage(self):

        try:

            print("Calculating Coverage KPI...")

            total_doctors = self.dim_doctor_df.select("doctor_key").distinct().count()

            self.df_coverage = (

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

                    F.countDistinct("doctor_key").alias("visited_doctors")

                )

                .withColumn(

                    "total_doctors",

                    F.lit(total_doctors)

                )

                .withColumn(

                    "coverage_pct",

                    F.round(

                        (F.col("visited_doctors") * 100.0)

                        / F.col("total_doctors"),

                        2

                    )

                )

            )

            print("Aggregation Completed")

        except Exception as e:

            print(f"Aggregation Error : {e}")

            raise


    # ===============================================
    # Validation
    # ===============================================

    def validate(self):

        try:

            if self.df_coverage.count() == 0:

                raise Exception("Coverage KPI DataFrame is Empty")

            print("Validation Successful")

        except Exception as e:

            print(f"Validation Error : {e}")

            raise


    # ===============================================
    # Write
    # ===============================================

    def write_data(self):

        try:

            print("Writing KPI Table...")

            (

                self.df_coverage.write

                .format("delta")

                .mode("overwrite")

                .saveAsTable(

                    f"{self.catalog}.{self.schema}.kpi_coverage_percentage"

                )

            )

            print("KPI Table Created Successfully")

        except Exception as e:

            print(f"Write Error : {e}")

            raise


    # ===============================================
    # Execute
    # ===============================================

    def execute(self):

        self.read_data()

        self.create_join_dataframe()

        self.create_selected_dataframe()

        self.calculate_coverage()

        self.validate()

        self.write_data()

        print("Coverage KPI Completed Successfully")


obj = KPICoverage()

obj.execute()

display(obj.df_coverage)

# COMMAND ----------

# MAGIC %md
# MAGIC #12 Sample Distribution

# COMMAND ----------

from pyspark.sql import functions as F

class KPISampleDistribution:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_sample_distribution_df = None
        self.dim_doctor_df = None
        self.dim_brand_df = None

        self.df_join = None
        self.df_selected = None
        self.df_sample_distribution = None

    # ======================================================
    # Read Tables
    # ======================================================

    def read_data(self):

        try:

            print("Reading Gold Tables...")

            self.fact_sample_distribution_df = spark.table(f"{self.catalog}.{self.schema}.fact_sample_distribution")

            self.dim_doctor_df = spark.table(f"{self.catalog}.{self.schema}.dim_doctor")

            self.dim_brand_df = spark.table(f"{self.catalog}.{self.schema}.dim_brand")

            print("Gold Tables Loaded Successfully")

        except Exception as e:

            print(f"Read Error : {e}")

            raise

    # ======================================================
    # Join DataFrames
    # ======================================================

    def create_join_dataframe(self):

        try:

            print("Joining Fact & Dimension Tables...")

            self.df_join = (

                self.fact_sample_distribution_df

                .join(
                    self.dim_doctor_df,
                    "doctor_key",
                    "inner"
                )

                .join(
                    self.dim_brand_df,
                    "brand_key",
                    "inner"
                )

            )

            print("Join Completed Successfully")

        except Exception as e:

            print(f"Join Error : {e}")

            raise

    # ======================================================
    # Selected DataFrame
    # ======================================================

    def create_selected_dataframe(self):

        try:

            print("Selecting Required Columns...")

            self.df_selected = self.df_join.select(

                "doctor_key",
                "doctor_id",
                "doctor_name",
                "speciality",
                "brand_key",
                "brand",
                "samples_allocated",
                "samples_distributed",
                "balance"

            )

            print("Column Selection Completed")

        except Exception as e:

            print(f"Selection Error : {e}")

            raise

    # ======================================================
    # KPI Calculation
    # ======================================================

    def calculate_sample_distribution(self):

        try:

            print("Calculating Sample Distribution KPI...")

            self.df_sample_distribution = (

                self.df_selected

                .groupBy(

                    "doctor_key",
                    "doctor_id",
                    "doctor_name",
                    "speciality",
                    "brand_key",
                    "brand"

                )

                .agg(

                    F.sum("samples_allocated").alias("samples_allocated"),

                    F.sum("samples_distributed").alias("samples_distributed"),

                    F.sum("balance").alias("balance")

                )

            )

            print("Aggregation Completed")

        except Exception as e:

            print(f"Aggregation Error : {e}")

            raise

    # ======================================================
    # Validation
    # ======================================================

    def validate(self):

        try:

            if self.df_sample_distribution.count() == 0:

                raise Exception("Sample Distribution KPI DataFrame is Empty")

            print("Validation Successful")

        except Exception as e:

            print(f"Validation Error : {e}")

            raise

    # ======================================================
    # Write Data
    # ======================================================

    def write_data(self):

        try:

            print("Writing KPI Table...")

            (
                self.df_sample_distribution.write
                .format("delta")
                .option("overwriteSchema", "true")
                .mode("overwrite")
                .saveAsTable(
                    f"{self.catalog}.{self.schema}.kpi_sample_distribution"
                )
            )

            print("KPI Table Created Successfully")

        except Exception as e:

            print(f"Write Error : {e}")

            raise

    # ======================================================
    # Execute
    # ======================================================

    def execute(self):

        self.read_data()

        self.create_join_dataframe()

        self.create_selected_dataframe()

        self.calculate_sample_distribution()

        self.validate()

        self.write_data()

        print("Sample Distribution KPI Completed Successfully")


obj = KPISampleDistribution()

obj.execute()

display(obj.df_sample_distribution)

# COMMAND ----------

# MAGIC %md
# MAGIC #13 Prescription Growth %

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

class KPIPrescriptionGrowth:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_prescription_df = None
        self.dim_doctor_df = None
        self.dim_brand_df = None
        self.dim_territory_df = None
        self.dim_date_df = None

        self.df_join = None
        self.df_selected = None
        self.df_prescription_growth = None


    # ==========================================
    # Read Data
    # ==========================================

    def read_data(self):

        try:

            print("Reading Gold Tables...")

            self.fact_prescription_df = spark.table(f"{self.catalog}.{self.schema}.fact_prescription")

            self.dim_doctor_df = spark.table(f"{self.catalog}.{self.schema}.dim_doctor")

            self.dim_brand_df = spark.table(f"{self.catalog}.{self.schema}.dim_brand")

            self.dim_territory_df = spark.table(f"{self.catalog}.{self.schema}.dim_territory")

            self.dim_date_df = spark.table(f"{self.catalog}.{self.schema}.dim_date")

            print("Gold Tables Loaded Successfully")

        except Exception as e:

            print(f"Read Error : {e}")

            raise


    # ==========================================
    # Join
    # ==========================================

    def create_join_dataframe(self):

        try:

            print("Joining Fact & Dimension Tables...")

            self.df_join = (

                self.fact_prescription_df

                .join(
                    self.dim_doctor_df,
                    "doctor_key",
                    "inner"
                )

                .join(
                    self.dim_brand_df,
                    "brand_key",
                    "inner"
                )

                .join(
                    self.dim_territory_df,
                    "territory_key",
                    "inner"
                )

                .join(
                    self.dim_date_df,
                    "date_key",
                    "inner"
                )

            )

            print("Join Completed Successfully")

        except Exception as e:

            print(f"Join Error : {e}")

            raise


    # ==========================================
    # Selected DataFrame
    # ==========================================

    def create_selected_dataframe(self):

        try:

            print("Selecting Required Columns...")

            self.df_selected = self.df_join.select(

                "doctor_key",
                "doctor_id",
                "doctor_name",

                "brand_key",
                "brand",

                "territory_key",
                "territory",

                "year",
                "month",
                "month_name",

                "rx_count"

            )

            print("Column Selection Completed")

        except Exception as e:

            print(f"Selection Error : {e}")

            raise


    # ==========================================
    # KPI Calculation
    # ==========================================

    def calculate_prescription_growth(self):

        try:

            print("Calculating Prescription Growth KPI...")

            monthly_rx = (

                self.df_selected

                .groupBy(

                    "doctor_key",
                    "doctor_id",
                    "doctor_name",

                    "brand_key",
                    "brand",

                    "territory_key",
                    "territory",

                    "year",
                    "month",
                    "month_name"

                )

                .agg(

                    F.sum("rx_count").alias("current_month_rx")

                )

            )

            window_spec = Window.partitionBy(

                "doctor_key",
                "brand_key",
                "territory_key"

            ).orderBy(

                "year",
                "month"

            )

            self.df_prescription_growth = (

                monthly_rx

                .withColumn(

                    "previous_month_rx",

                    F.lag("current_month_rx").over(window_spec)

                )

                .withColumn(

                    "prescription_growth_pct",

                    F.when(

                        (F.col("previous_month_rx").isNull()) |
                        (F.col("previous_month_rx") == 0),

                        None

                    ).otherwise(

                        F.round(

                            (

                                (F.col("current_month_rx") - F.col("previous_month_rx"))

                                * 100.0

                            )

                            / F.col("previous_month_rx"),

                            2

                        )

                    )

                )

            )

            print("Aggregation Completed")

        except Exception as e:

            print(f"Aggregation Error : {e}")

            raise


    # ==========================================
    # Validation
    # ==========================================

    def validate(self):

        try:

            if self.df_prescription_growth.count() == 0:

                raise Exception("Prescription Growth KPI DataFrame is Empty")

            print("Validation Successful")

        except Exception as e:

            print(f"Validation Error : {e}")

            raise


    # ==========================================
    # Write
    # ==========================================

    def write_data(self):

        try:

            print("Writing KPI Table...")

            (

                self.df_prescription_growth

                .write

                .format("delta")

                .option("overwriteSchema","true")

                .mode("overwrite")

                .saveAsTable(

                    f"{self.catalog}.{self.schema}.kpi_prescription_growth"

                )

            )

            print("KPI Table Created Successfully")

        except Exception as e:

            print(f"Write Error : {e}")

            raise


    # ==========================================
    # Execute
    # ==========================================

    def execute(self):

        self.read_data()

        self.create_join_dataframe()

        self.create_selected_dataframe()

        self.calculate_prescription_growth()

        self.validate()

        self.write_data()

        print("Prescription Growth KPI Completed Successfully")


obj = KPIPrescriptionGrowth()

obj.execute()

display(obj.df_prescription_growth)