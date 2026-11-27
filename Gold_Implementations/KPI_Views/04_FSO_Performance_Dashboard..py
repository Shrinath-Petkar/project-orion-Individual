# Databricks notebook source
# MAGIC %md
# MAGIC #21 Calls Completed

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime


class KPICallsCompleted:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_df = None
        self.dim_employee_df = None
        self.dim_date_df = None

        self.df_join = None
        self.df_selected = None
        self.df_calls_completed = None

    # =====================================================
    # Logger
    # =====================================================

    def log(self, message):

        print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {message}")

    # =====================================================
    # Read Tables
    # =====================================================

    def read_data(self):

        try:

            self.log("Reading Gold Tables...")

            self.fact_df = spark.table(
                f"{self.catalog}.{self.schema}.fact_doctor_visit"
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

    # =====================================================
    # Join DataFrames
    # =====================================================

    def create_join_dataframe(self):

        try:

            self.log("Joining Fact & Dimension Tables...")

            self.df_join = (

                self.fact_df.alias("fd")

                .join(
                    self.dim_employee_df.alias("de"),
                    F.col("fd.employee_key") == F.col("de.employee_key"),
                    "inner"
                )

                .join(
                    self.dim_date_df.alias("dd"),
                    F.col("fd.date_key") == F.col("dd.date_key"),
                    "inner"
                )

                .select(

                    F.col("fd.visit_id"),

                    F.col("fd.employee_key"),

                    F.col("de.employee_id"),

                    F.col("de.employee_name"),

                    F.col("de.designation"),

                    F.col("de.region"),

                    F.col("de.territory"),

                    F.col("dd.year"),

                    F.col("dd.month"),

                    F.col("dd.month_name"),

                    F.col("fd.call_status")

                )

            )

            self.log("Join Completed Successfully")

        except Exception as e:

            self.log(f"Join Error : {e}")

            raise

    # =====================================================
    # Select Required Columns
    # =====================================================

    def create_selected_dataframe(self):

        try:

            self.log("Selecting Required Columns...")

            self.df_selected = self.df_join

            self.log("Column Selection Completed")

        except Exception as e:

            self.log(f"Selection Error : {e}")

            raise

    # =====================================================
    # KPI Calculation
    # =====================================================

    def calculate_calls_completed(self):

        try:

            self.log("Calculating Calls Completed KPI...")

            self.df_calls_completed = (

                self.df_selected

                .filter(

                    F.lower(F.col("call_status")) == "completed"

                )

                .groupBy(

                    "employee_key",

                    "employee_id",

                    "employee_name",

                    "designation",

                    "region",

                    "territory",

                    "year",

                    "month",

                    "month_name"

                )

                .agg(

                    F.count("visit_id").alias("calls_completed")

                )

            )

            self.log("Aggregation Completed")

        except Exception as e:

            self.log(f"Calculation Error : {e}")

            raise

    # =====================================================
    # Validation
    # =====================================================

    def validate(self):

        try:

            if len(self.df_calls_completed.head(1)) == 0:

                raise Exception("Calls Completed KPI DataFrame is Empty")

            self.log("Validation Successful")

        except Exception as e:

            self.log(f"Validation Error : {e}")

            raise

    # =====================================================
    # Create Temporary View
    # =====================================================

    def create_temp_view(self):

        try:

            self.log("Creating Temporary View...")

            self.df_calls_completed.createOrReplaceTempView(
                "vw_kpi_calls_completed"
            )

            self.log("Temporary View Created Successfully")

        except Exception as e:

            self.log(f"Temp View Error : {e}")

            raise

    # =====================================================
    # Execute
    # =====================================================

    def execute(self):

        self.read_data()

        self.create_join_dataframe()

        self.create_selected_dataframe()

        self.calculate_calls_completed()

        self.validate()

        self.create_temp_view()

        self.log("Calls Completed KPI Completed Successfully")


obj = KPICallsCompleted()

obj.execute()

display(obj.df_calls_completed)

# COMMAND ----------

# MAGIC %md
# MAGIC #22 Coverage %

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime


class KPIFSOCoverage:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_df = None
        self.employee_df = None
        self.doctor_df = None
        self.date_df = None

        self.df_join = None
        self.df_selected = None
        self.df_fso_coverage = None

    # =====================================================
    # Logger
    # =====================================================

    def log(self, message):

        print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {message}")

    # =====================================================
    # Read Data
    # =====================================================

    def read_data(self):

        try:

            self.log("Reading Gold Tables...")

            self.fact_df = spark.table(
                f"{self.catalog}.{self.schema}.fact_doctor_visit"
            )

            self.employee_df = spark.table(
                f"{self.catalog}.{self.schema}.dim_employee"
            )

            self.doctor_df = spark.table(
                f"{self.catalog}.{self.schema}.dim_doctor"
            )

            self.date_df = spark.table(
                f"{self.catalog}.{self.schema}.dim_date"
            )

            self.log("Gold Tables Loaded Successfully")

        except Exception as e:

            self.log(f"Read Error : {e}")

            raise

    # =====================================================
    # Join DataFrames
    # =====================================================

    def create_join_dataframe(self):

        try:

            self.log("Joining Fact & Dimension Tables...")

            self.df_join = (

                self.fact_df

                .join(
                    self.employee_df,
                    "employee_key",
                    "inner"
                )

                .join(
                    self.doctor_df,
                    "doctor_key",
                    "inner"
                )

                .join(
                    self.date_df,
                    "date_key",
                    "inner"
                )

            )

            self.log("Join Completed Successfully")

        except Exception as e:

            self.log(f"Join Error : {e}")

            raise

    # =====================================================
    # Select Required Columns
    # =====================================================

    def create_selected_dataframe(self):

        try:

            self.log("Selecting Required Columns...")

            self.df_selected = self.df_join.select(

                "employee_key",

                "employee_id",

                "employee_name",

                "designation",

                "region",

                "territory",

                "doctor_id",

                "year",

                "month",

                "month_name"

            )

            self.log("Column Selection Completed")

        except Exception as e:

            self.log(f"Selection Error : {e}")

            raise

    # =====================================================
    # KPI Calculation
    # =====================================================

    def calculate_fso_coverage(self):

        try:

            self.log("Calculating FSO Coverage KPI...")

            total_doctors = self.doctor_df.select(
                "doctor_id"
            ).distinct().count()

            self.df_fso_coverage = (

                self.df_selected

                .groupBy(

                    "employee_key",

                    "employee_id",

                    "employee_name",

                    "designation",

                    "region",

                    "territory",

                    "year",

                    "month",

                    "month_name"

                )

                .agg(

                    F.countDistinct("doctor_id").alias("visited_doctors")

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

            self.log("Aggregation Completed")

        except Exception as e:

            self.log(f"Aggregation Error : {e}")

            raise

    # =====================================================
    # Validation
    # =====================================================

    def validate(self):

        try:

            if len(self.df_fso_coverage.head(1)) == 0:

                raise Exception("FSO Coverage KPI DataFrame is Empty")

            self.log("Validation Successful")

        except Exception as e:

            self.log(f"Validation Error : {e}")

            raise

    # =====================================================
    # Create Temporary View
    # =====================================================

    def create_temp_view(self):

        try:

            self.log("Creating Temporary View...")

            self.df_fso_coverage.createOrReplaceTempView(
                "vw_kpi_fso_coverage"
            )

            self.log("Temporary View Created Successfully")

        except Exception as e:

            self.log(f"Temp View Error : {e}")

            raise

    # =====================================================
    # Execute
    # =====================================================

    def execute(self):

        self.read_data()

        self.create_join_dataframe()

        self.create_selected_dataframe()

        self.calculate_fso_coverage()

        self.validate()

        self.create_temp_view()

        self.log("FSO Coverage KPI Completed Successfully")


obj = KPIFSOCoverage()

obj.execute()

display(obj.df_fso_coverage)

# COMMAND ----------

# MAGIC %md
# MAGIC #22 MTP Adherence %

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime


class KPIFSOMTPAdherence:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_mtp_df = None
        self.dim_employee_df = None
        self.dim_date_df = None

        self.df_join = None
        self.df_selected = None
        self.df_mtp_adherence = None

    # =====================================================
    # Logger
    # =====================================================

    def log(self, message):

        print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {message}")

    # =====================================================
    # Read Tables
    # =====================================================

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

    # =====================================================
    # Join
    # =====================================================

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

    # =====================================================
    # Select Columns
    # =====================================================

    def create_selected_dataframe(self):

        try:

            self.log("Selecting Required Columns...")

            self.df_selected = self.df_join.select(

                "employee_key",

                "employee_id",

                "employee_name",

                "designation",

                "region",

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

    # =====================================================
    # KPI Calculation
    # =====================================================

    def calculate_mtp_adherence(self):

        try:

            self.log("Calculating FSO MTP Adherence KPI...")

            self.df_mtp_adherence = (

                self.df_selected

                .groupBy(

                    "employee_key",

                    "employee_id",

                    "employee_name",

                    "designation",

                    "region",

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

    # =====================================================
    # Validation
    # =====================================================

    def validate(self):

        try:

            if len(self.df_mtp_adherence.head(1)) == 0:

                raise Exception("FSO MTP Adherence KPI DataFrame is Empty")

            self.log("Validation Successful")

        except Exception as e:

            self.log(f"Validation Error : {e}")

            raise

    # =====================================================
    # Create Temporary View
    # =====================================================

    def create_temp_view(self):

        try:

            self.log("Creating Temporary View...")

            self.df_mtp_adherence.createOrReplaceTempView(
                "vw_kpi_fso_mtp_adherence"
            )

            self.log("Temporary View Created Successfully")

        except Exception as e:

            self.log(f"Temp View Error : {e}")

            raise

    # =====================================================
    # Execute
    # =====================================================

    def execute(self):

        self.read_data()

        self.create_join_dataframe()

        self.create_selected_dataframe()

        self.calculate_mtp_adherence()

        self.validate()

        self.create_temp_view()

        self.log("FSO MTP Adherence KPI Completed Successfully")


obj = KPIFSOMTPAdherence()

obj.execute()

display(obj.df_mtp_adherence)

# COMMAND ----------

# MAGIC %md
# MAGIC #23 Prescription Growth %

# COMMAND ----------

spark.table("brickbuilder.gold.fact_prescription").printSchema()

# COMMAND ----------

spark.table("brickbuilder.gold.dim_territory").printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC #24 Samples Distributed

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime


class KPISamplesDistributed:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_df = None
        self.dim_doctor_df = None
        self.dim_brand_df = None

        self.df_join = None
        self.df_samples = None

    # =====================================================
    # Logger
    # =====================================================

    def log(self, message):

        print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {message}")

    # =====================================================
    # Read Tables
    # =====================================================

    def read_data(self):

        try:

            self.log("Reading Gold Tables...")

            self.fact_df = spark.table(
                f"{self.catalog}.{self.schema}.fact_sample_distribution"
            )

            self.dim_doctor_df = spark.table(
                f"{self.catalog}.{self.schema}.dim_doctor"
            )

            self.dim_brand_df = spark.table(
                f"{self.catalog}.{self.schema}.dim_brand"
            )

            self.log("Gold Tables Loaded Successfully")

        except Exception as e:

            self.log(f"Read Error : {e}")

            raise

    # =====================================================
    # Join Tables
    # =====================================================

    def create_join_dataframe(self):

        try:

            self.log("Joining Fact & Dimension Tables...")

            self.df_join = (

                self.fact_df.alias("fs")

                .join(
                    self.dim_doctor_df.alias("dd"),
                    F.col("fs.doctor_key") == F.col("dd.doctor_key"),
                    "inner"
                )

                .join(
                    self.dim_brand_df.alias("db"),
                    F.col("fs.brand_key") == F.col("db.brand_key"),
                    "inner"
                )

                .select(

                    F.col("fs.distribution_id"),

                    F.col("fs.doctor_key"),

                    F.col("dd.doctor_id"),

                    F.col("dd.doctor_name"),

                    F.col("dd.speciality"),

                    F.col("fs.brand_key"),

                    F.col("db.brand"),

                    F.col("fs.samples_allocated"),

                    F.col("fs.samples_distributed"),

                    F.col("fs.balance")

                )

            )

            self.log("Join Completed Successfully")

        except Exception as e:

            self.log(f"Join Error : {e}")

            raise

    # =====================================================
    # KPI Calculation
    # =====================================================

    def calculate_samples_distributed(self):

        try:

            self.log("Calculating Samples Distributed KPI...")

            self.df_samples = (

                self.df_join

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

            self.log("Aggregation Completed")

        except Exception as e:

            self.log(f"Calculation Error : {e}")

            raise

    # =====================================================
    # Validation
    # =====================================================

    def validate(self):

        try:

            if len(self.df_samples.head(1)) == 0:

                raise Exception("Samples Distributed KPI DataFrame is Empty")

            self.log("Validation Successful")

        except Exception as e:

            self.log(f"Validation Error : {e}")

            raise

    # =====================================================
    # Create Temporary View
    # =====================================================

    def create_temp_view(self):

        try:

            self.log("Creating Temporary View...")

            self.df_samples.createOrReplaceTempView(
                "vw_kpi_samples_distributed"
            )

            self.log("Temporary View Created Successfully")

        except Exception as e:

            self.log(f"Temp View Error : {e}")

            raise

    # =====================================================
    # Execute
    # =====================================================

    def execute(self):

        self.read_data()

        self.create_join_dataframe()

        self.calculate_samples_distributed()

        self.validate()

        self.create_temp_view()

        self.log("Samples Distributed KPI Completed Successfully")


obj = KPISamplesDistributed()

obj.execute()

display(obj.df_samples)

# COMMAND ----------

# MAGIC %md
# MAGIC #25 Compliance %

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime


class KPIFSOCompliance:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_df = None
        self.employee_df = None

        self.df_join = None
        self.df_selected = None
        self.df_compliance = None

    # =====================================================
    # Logger
    # =====================================================

    def log(self, message):

        print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {message}")

    # =====================================================
    # Read Tables
    # =====================================================

    def read_data(self):

        try:

            self.log("Reading Gold Tables...")

            self.fact_df = spark.table(
                f"{self.catalog}.{self.schema}.fact_fso_performance"
            )

            self.employee_df = spark.table(
                f"{self.catalog}.{self.schema}.dim_employee"
            )

            self.log("Gold Tables Loaded Successfully")

        except Exception as e:

            self.log(f"Read Error : {e}")

            raise

    # =====================================================
    # Join
    # =====================================================

    def create_join_dataframe(self):

        try:

            self.log("Joining Fact & Dimension Tables...")

            self.df_join = (

                self.fact_df.alias("f")

                .join(

                    self.employee_df.alias("e"),

                    "employee_key",

                    "inner"

                )

            )

            self.log("Join Completed Successfully")

        except Exception as e:

            self.log(f"Join Error : {e}")

            raise

    # =====================================================
    # Select Columns
    # =====================================================

    def create_selected_dataframe(self):

        try:

            self.log("Selecting Required Columns...")

            self.df_selected = (

                self.df_join.select(

                    F.col("f.employee_key").alias("employee_key"),

                    F.col("e.employee_id").alias("employee_id"),

                    F.col("e.employee_name").alias("employee_name"),

                    F.col("e.designation").alias("designation"),

                    F.col("e.region").alias("region"),

                    F.col("e.territory").alias("territory"),

                    F.col("f.compliance_pct").alias("compliance_pct")

                )

            )

            self.log("Column Selection Completed")

        except Exception as e:

            self.log(f"Selection Error : {e}")

            raise

    # =====================================================
    # KPI Calculation
    # =====================================================

    def calculate_compliance(self):

        try:

            self.log("Calculating Compliance KPI...")

            self.df_compliance = (

                self.df_selected

                .groupBy(

                    "employee_key",

                    "employee_id",

                    "employee_name",

                    "designation",

                    "region",

                    "territory"

                )

                .agg(

                    F.round(

                        F.avg("compliance_pct"),

                        2

                    ).alias("compliance_pct")

                )

            )

            self.log("Aggregation Completed")

        except Exception as e:

            self.log(f"Aggregation Error : {e}")

            raise

    # =====================================================
    # Validation
    # =====================================================

    def validate(self):

        try:

            if len(self.df_compliance.head(1)) == 0:

                raise Exception("Compliance KPI DataFrame is Empty")

            self.log("Validation Successful")

        except Exception as e:

            self.log(f"Validation Error : {e}")

            raise

    # =====================================================
    # Create Temporary View
    # =====================================================

    def create_temp_view(self):

        try:

            self.log("Creating Temporary View...")

            self.df_compliance.createOrReplaceTempView(
                "vw_kpi_fso_compliance"
            )

            self.log("Temporary View Created Successfully")

        except Exception as e:

            self.log(f"Temp View Error : {e}")

            raise

    # =====================================================
    # Execute
    # =====================================================

    def execute(self):

        self.read_data()

        self.create_join_dataframe()

        self.create_selected_dataframe()

        self.calculate_compliance()

        self.validate()

        self.create_temp_view()

        self.log("FSO Compliance KPI Completed Successfully")


obj = KPIFSOCompliance()

obj.execute()

display(obj.df_compliance)

# COMMAND ----------

# MAGIC %md
# MAGIC #26 Doctor Visit Trend

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime


class KPIDoctorVisitTrend:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_df = None
        self.dim_employee_df = None
        self.dim_date_df = None

        self.df_doctor_visit_trend = None

    # =====================================================
    # Logger
    # =====================================================

    def log(self, message):

        print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {message}")

    # =====================================================
    # Read Tables
    # =====================================================

    def read_data(self):

        try:

            self.log("Reading Gold Tables...")

            self.fact_df = spark.table(
                f"{self.catalog}.{self.schema}.fact_doctor_visit"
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

    # =====================================================
    # KPI Calculation
    # =====================================================

    def calculate_doctor_visit_trend(self):

        try:

            self.log("Calculating Doctor Visit Trend KPI...")

            self.df_doctor_visit_trend = (

                self.fact_df.alias("fd")

                .join(
                    self.dim_employee_df.alias("emp"),
                    F.col("fd.employee_key") == F.col("emp.employee_key"),
                    "inner"
                )

                .join(
                    self.dim_date_df.alias("dt"),
                    F.col("fd.date_key") == F.col("dt.date_key"),
                    "inner"
                )

                .groupBy(

                    F.col("fd.employee_key"),

                    F.col("emp.employee_id"),

                    F.col("emp.employee_name"),

                    F.col("emp.designation"),

                    F.col("emp.region"),

                    F.col("emp.territory"),

                    F.col("dt.year"),

                    F.col("dt.month"),

                    F.col("dt.month_name")

                )

                .agg(

                    F.count("fd.visit_id").alias("doctor_visits")

                )

                .orderBy(

                    "year",

                    "month"

                )

            )

            self.log("Aggregation Completed")

        except Exception as e:

            self.log(f"Calculation Error : {e}")

            raise

    # =====================================================
    # Validation
    # =====================================================

    def validate(self):

        try:

            if len(self.df_doctor_visit_trend.head(1)) == 0:

                raise Exception("Doctor Visit Trend KPI DataFrame is Empty")

            self.log("Validation Successful")

        except Exception as e:

            self.log(f"Validation Error : {e}")

            raise

    # =====================================================
    # Create Temporary View
    # =====================================================

    def create_temp_view(self):

        try:

            self.log("Creating Temporary View...")

            self.df_doctor_visit_trend.createOrReplaceTempView(
                "vw_kpi_doctor_visit_trend"
            )

            self.log("Temporary View Created Successfully")

        except Exception as e:

            self.log(f"Temp View Error : {e}")

            raise

    # =====================================================
    # Execute
    # =====================================================

    def execute(self):

        self.read_data()

        self.calculate_doctor_visit_trend()

        self.validate()

        self.create_temp_view()

        self.log("Doctor Visit Trend KPI Completed Successfully")


obj = KPIDoctorVisitTrend()

obj.execute()

display(obj.df_doctor_visit_trend)

# COMMAND ----------

# MAGIC %md
# MAGIC #27 Brand-wise Performance

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime


class KPIBrandWisePerformance:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_df = None
        self.dim_brand_df = None

        self.df_join = None
        self.df_brand_performance = None

    # =====================================================
    # Logger
    # =====================================================

    def log(self, message):

        print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {message}")

    # =====================================================
    # Read Tables
    # =====================================================

    def read_data(self):

        try:

            self.log("Reading Gold Tables...")

            self.fact_df = spark.table(
                f"{self.catalog}.{self.schema}.fact_prescription"
            )

            self.dim_brand_df = spark.table(
                f"{self.catalog}.{self.schema}.dim_brand"
            )

            self.log("Gold Tables Loaded Successfully")

        except Exception as e:

            self.log(f"Read Error : {e}")

            raise

    # =====================================================
    # Join Tables
    # =====================================================

    def create_join_dataframe(self):

        try:

            self.log("Joining Fact & Dimension Tables...")

            self.df_join = (

                self.fact_df.alias("fp")

                .join(

                    self.dim_brand_df.alias("db"),

                    F.col("fp.brand_key") == F.col("db.brand_key"),

                    "inner"

                )

                .select(

                    F.col("fp.brand_key"),

                    F.col("db.brand"),

                    F.col("fp.rx_count")

                )

            )

            self.log("Join Completed Successfully")

        except Exception as e:

            self.log(f"Join Error : {e}")

            raise

    # =====================================================
    # KPI Calculation
    # =====================================================

    def calculate_brand_performance(self):

        try:

            self.log("Calculating Brand-wise Performance KPI...")

            self.df_brand_performance = (

                self.df_join

                .groupBy(

                    "brand_key",

                    "brand"

                )

                .agg(

                    F.sum("rx_count").alias("total_prescriptions")

                )

                .orderBy(

                    F.desc("total_prescriptions")

                )

            )

            self.log("Aggregation Completed")

        except Exception as e:

            self.log(f"Calculation Error : {e}")

            raise

    # =====================================================
    # Validation
    # =====================================================

    def validate(self):

        try:

            if len(self.df_brand_performance.head(1)) == 0:

                raise Exception("Brand-wise Performance KPI DataFrame is Empty")

            self.log("Validation Successful")

        except Exception as e:

            self.log(f"Validation Error : {e}")

            raise

    # =====================================================
    # Create Temporary View
    # =====================================================

    def create_temp_view(self):

        try:

            self.log("Creating Temporary View...")

            self.df_brand_performance.createOrReplaceTempView(
                "vw_kpi_brand_wise_performance"
            )

            self.log("Temporary View Created Successfully")

        except Exception as e:

            self.log(f"Temp View Error : {e}")

            raise

    # =====================================================
    # Execute
    # =====================================================

    def execute(self):

        self.read_data()

        self.create_join_dataframe()

        self.calculate_brand_performance()

        self.validate()

        self.create_temp_view()

        self.log("Brand-wise Performance KPI Completed Successfully")


obj = KPIBrandWisePerformance()

obj.execute()

display(obj.df_brand_performance)