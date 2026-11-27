# Databricks notebook source
# MAGIC %md
# MAGIC #14 FSO Performance Score

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC #15 Doctor Coverage %
# MAGIC

# COMMAND ----------

from pyspark.sql import functions as F

class KPIDoctorCoverage:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_df = None
        self.employee_df = None
        self.doctor_df = None
        self.date_df = None

        self.df_join = None
        self.df_selected = None
        self.df_doctor_coverage = None


    # ==========================================
    # Read Data
    # ==========================================

    def read_data(self):

        try:

            print("Reading Gold Tables...")

            self.fact_df = spark.table(f"{self.catalog}.{self.schema}.fact_doctor_visit")

            self.employee_df = spark.table(f"{self.catalog}.{self.schema}.dim_employee")

            self.doctor_df = spark.table(f"{self.catalog}.{self.schema}.dim_doctor")

            self.date_df = spark.table(f"{self.catalog}.{self.schema}.dim_date")

            print("Gold Tables Loaded Successfully")

        except Exception as e:

            print(f"Read Error : {e}")

            raise


    # ==========================================
    # Join
    # ==========================================

    def create_join_dataframe(self):

        try:

            print("Joining Tables...")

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

            print("Join Completed Successfully")

        except Exception as e:

            print(f"Join Error : {e}")

            raise


    # ==========================================
    # Selected DataFrame
    # ==========================================

    def create_selected_dataframe(self):

        try:

            print("Selecting Columns...")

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

            print("Selection Completed")

        except Exception as e:

            print(f"Selection Error : {e}")

            raise


    # ==========================================
    # KPI Calculation
    # ==========================================

    def calculate_doctor_coverage(self):

        try:

            print("Calculating Doctor Coverage KPI...")

            total_doctors = self.doctor_df.select("doctor_id").distinct().count()

            self.df_doctor_coverage = (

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

                    F.countDistinct("doctor_id").alias("visited_doctors")

                )

                .withColumn(

                    "total_doctors",

                    F.lit(total_doctors)

                )

                .withColumn(

                    "doctor_coverage_pct",

                    F.round(

                        (F.col("visited_doctors")*100.0)

                        /

                        F.col("total_doctors"),

                        2

                    )

                )

            )

            print("Calculation Completed")

        except Exception as e:

            print(f"Calculation Error : {e}")

            raise


    # ==========================================
    # Validation
    # ==========================================

    def validate(self):

        try:

            if self.df_doctor_coverage.count() == 0:

                raise Exception("Doctor Coverage KPI Empty")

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

                self.df_doctor_coverage.write

                .format("delta")

                .option("overwriteSchema","true")

                .mode("overwrite")

                .saveAsTable(

                    f"{self.catalog}.{self.schema}.kpi_doctor_coverage"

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

        self.calculate_doctor_coverage()

        self.validate()

        self.write_data()

        print("Doctor Coverage KPI Completed Successfully")


obj = KPIDoctorCoverage()

obj.execute()

display(obj.df_doctor_coverage)

# COMMAND ----------

# MAGIC %md
# MAGIC #15 Compliance %
# MAGIC

# COMMAND ----------

from pyspark.sql import functions as F

class KPICompliance:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_doctor_visit_df = None
        self.fact_mtp_df = None
        self.dim_employee_df = None
        self.dim_doctor_df = None
        self.dim_date_df = None

        self.df_join = None
        self.df_selected = None
        self.df_compliance = None

    # =====================================================
    # Read Data
    # =====================================================

    def read_data(self):

        try:

            print("Reading Gold Tables...")

            self.fact_doctor_visit_df = spark.table(f"{self.catalog}.{self.schema}.fact_doctor_visit")

            self.fact_mtp_df = spark.table(f"{self.catalog}.{self.schema}.fact_mtp")

            self.dim_employee_df = spark.table(f"{self.catalog}.{self.schema}.dim_employee")

            self.dim_doctor_df = spark.table(f"{self.catalog}.{self.schema}.dim_doctor")

            self.dim_date_df = spark.table(f"{self.catalog}.{self.schema}.dim_date")

            print("Gold Tables Loaded Successfully")

        except Exception as e:

            print(f"Read Error : {e}")
            raise

    # =====================================================
    # Join
    # =====================================================

    def create_join_dataframe(self):

        try:

            print("Joining Tables...")

            self.df_join = (

                self.fact_mtp_df.alias("mtp")

                .join(
                    self.dim_employee_df.alias("emp"),
                    "employee_key",
                    "inner"
                )

                .join(
                    self.dim_date_df.alias("dt"),
                    "date_key",
                    "inner"
                )

            )

            print("Join Completed Successfully")

        except Exception as e:

            print(f"Join Error : {e}")
            raise

    # =====================================================
    # Select Columns
    # =====================================================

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
                "month_name",

                "planned_doctors",
                "actual_doctors"

            )

            print("Column Selection Completed")

        except Exception as e:

            print(f"Selection Error : {e}")
            raise

    # =====================================================
    # KPI Calculation
    # =====================================================

    def calculate_compliance(self):

        try:

            print("Calculating Compliance KPI...")

            self.df_compliance = (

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

                    F.sum("planned_doctors").alias("planned_calls"),

                    F.sum("actual_doctors").alias("actual_calls")

                )

                .withColumn(

                    "compliance_pct",

                    F.round(

                        F.when(
                            F.col("planned_calls") == 0,
                            0
                        ).otherwise(
                            (F.col("actual_calls") * 100.0) /
                            F.col("planned_calls")
                        ),

                        2

                    )

                )

            )

            print("Aggregation Completed")

        except Exception as e:

            print(f"Aggregation Error : {e}")
            raise

    # =====================================================
    # Validation
    # =====================================================

    def validate(self):

        try:

            if self.df_compliance.count() == 0:

                raise Exception("Compliance KPI DataFrame is Empty")

            print("Validation Successful")

        except Exception as e:

            print(f"Validation Error : {e}")
            raise

    # =====================================================
    # Write
    # =====================================================

    def write_data(self):

        try:

            print("Writing KPI Table...")

            (

                self.df_compliance.write

                .format("delta")

                .option("overwriteSchema","true")

                .mode("overwrite")

                .saveAsTable(

                    f"{self.catalog}.{self.schema}.kpi_compliance_percentage"

                )

            )

            print("KPI Table Created Successfully")

        except Exception as e:

            print(f"Write Error : {e}")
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

        self.write_data()

        print("Compliance KPI Completed Successfully")


obj = KPICompliance()

obj.execute()

display(obj.df_compliance)

# COMMAND ----------

# MAGIC %md
# MAGIC #16 Route Adherence %
# MAGIC

# COMMAND ----------

from pyspark.sql import functions as F

class KPIRouteAdherence:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_route_df = None
        self.dim_employee_df = None

        self.df_join = None
        self.df_selected = None
        self.df_route_adherence = None

    # ==========================================
    # Read Data
    # ==========================================

    def read_data(self):

        try:

            print("Reading Gold Tables...")

            self.fact_route_df = spark.table(f"{self.catalog}.{self.schema}.fact_route")

            self.dim_employee_df = spark.table(f"{self.catalog}.{self.schema}.dim_employee")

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

                self.fact_route_df

                .join(

                    self.dim_employee_df,

                    "employee_key",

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

                "employee_key",

                "employee_id",

                "employee_name",

                "designation",

                "region",

                "territory",

                "planned_route",

                "actual_route",

                "deviation_km",

                "adherence_pct"

            )

            print("Column Selection Completed")

        except Exception as e:

            print(f"Selection Error : {e}")

            raise

    # ==========================================
    # KPI Calculation
    # ==========================================

    def calculate_route_adherence(self):

        try:

            print("Calculating Route Adherence KPI...")

            self.df_route_adherence = (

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

                    F.avg("adherence_pct").alias("route_adherence_pct"),

                    F.avg("deviation_km").alias("avg_deviation_km")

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

            if self.df_route_adherence.count() == 0:

                raise Exception("Route Adherence KPI DataFrame is Empty")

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

                self.df_route_adherence

                .write

                .format("delta")

                .option("overwriteSchema","true")

                .mode("overwrite")

                .saveAsTable(

                    f"{self.catalog}.{self.schema}.kpi_route_adherence"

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

        self.calculate_route_adherence()

        self.validate()

        self.write_data()

        print("Route Adherence KPI Completed Successfully")


obj = KPIRouteAdherence()

obj.execute()

display(obj.df_route_adherence)

# COMMAND ----------

# MAGIC %md
# MAGIC #18 Geo Validation %

# COMMAND ----------

from pyspark.sql import functions as F

class KPIGeoValidation:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_geo_df = None
        self.dim_employee_df = None

        self.df_join = None
        self.df_geo_validation = None

    # =====================================================
    # Read Data
    # =====================================================

    def read_data(self):

        print("Reading Gold Tables...")

        self.fact_geo_df = spark.table(f"{self.catalog}.{self.schema}.fact_geo_validation")

        self.dim_employee_df = spark.table(f"{self.catalog}.{self.schema}.dim_employee")

        print("Gold Tables Loaded Successfully")

    # =====================================================
    # Join
    # =====================================================

    def create_join_dataframe(self):

        print("Joining Tables...")

        self.df_join = (

            self.fact_geo_df.alias("fg")

            .join(

                self.dim_employee_df.alias("de"),

                F.col("fg.employee_key") == F.col("de.employee_key"),

                "inner"

            )

            .select(

                F.col("fg.visit_id").alias("visit_id"),
                F.col("fg.employee_key").alias("employee_key"),

                F.col("de.employee_id"),
                F.col("de.employee_name"),
                F.col("de.designation"),
                F.col("de.region"),
                F.col("de.territory"),

                F.col("fg.planned_lat"),
                F.col("fg.planned_long"),
                F.col("fg.actual_lat"),
                F.col("fg.actual_long"),
                F.col("fg.geo_status")

            )

        )

        print("Join Completed Successfully")

    # =====================================================
    # KPI Calculation
    # =====================================================

    def calculate_geo_validation(self):

        print("Calculating Geo Validation KPI...")

        self.df_geo_validation = (

            self.df_join

            .groupBy(

                "employee_key",
                "employee_id",
                "employee_name",
                "designation",
                "region",
                "territory"

            )

            .agg(

                F.count("visit_id").alias("total_visits"),

                F.sum(

                    F.when(
                        F.lower(F.col("geo_status")) == "valid",
                        1
                    ).otherwise(0)

                ).alias("valid_geo_visits")

            )

            .withColumn(

                "geo_validation_pct",

                F.round(

                    F.when(
                        F.col("total_visits") == 0,
                        0
                    ).otherwise(
                        (F.col("valid_geo_visits") * 100.0)
                        / F.col("total_visits")
                    ),

                    2

                )

            )

        )

        print("Aggregation Completed")

    # =====================================================
    # Validation
    # =====================================================

    def validate(self):

        if self.df_geo_validation.count() == 0:

            raise Exception("Geo Validation KPI DataFrame is Empty")

        print("Validation Successful")

    # =====================================================
    # Write
    # =====================================================

    def write_data(self):

        print("Writing KPI Table...")

        (

            self.df_geo_validation.write

            .format("delta")

            .option("overwriteSchema", "true")

            .mode("overwrite")

            .saveAsTable(

                f"{self.catalog}.{self.schema}.kpi_geo_validation"

            )

        )

        print("KPI Table Created Successfully")

    # =====================================================
    # Execute
    # =====================================================

    def execute(self):

        self.read_data()

        self.create_join_dataframe()

        self.calculate_geo_validation()

        self.validate()

        self.write_data()

        print("Geo Validation KPI Completed Successfully")


obj = KPIGeoValidation()

obj.execute()

display(obj.df_geo_validation)

# COMMAND ----------

# MAGIC %md
# MAGIC #19 Call Effectiveness Score

# COMMAND ----------

from pyspark.sql import functions as F

class KPICallEffectiveness:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_df = None
        self.dim_employee_df = None
        self.dim_doctor_df = None
        self.dim_date_df = None

        self.df_join = None
        self.df_selected = None
        self.df_call_effectiveness = None


    # =====================================================
    # Read Data
    # =====================================================

    def read_data(self):

        try:

            print("Reading Gold Tables...")

            self.fact_df = spark.table(f"{self.catalog}.{self.schema}.fact_doctor_visit")

            self.dim_employee_df = spark.table(f"{self.catalog}.{self.schema}.dim_employee")

            self.dim_doctor_df = spark.table(f"{self.catalog}.{self.schema}.dim_doctor")

            self.dim_date_df = spark.table(f"{self.catalog}.{self.schema}.dim_date")

            print("Gold Tables Loaded Successfully")

        except Exception as e:

            print(f"Read Error : {e}")

            raise


    # =====================================================
    # Join
    # =====================================================

    def create_join_dataframe(self):

        try:

            print("Joining Tables...")

            self.df_join = (

                self.fact_df.alias("fdv")

                .join(
                    self.dim_employee_df.alias("emp"),
                    F.col("fdv.employee_key") == F.col("emp.employee_key"),
                    "inner"
                )

                .join(
                    self.dim_doctor_df.alias("doc"),
                    F.col("fdv.doctor_key") == F.col("doc.doctor_key"),
                    "inner"
                )

                .join(
                    self.dim_date_df.alias("dt"),
                    F.col("fdv.date_key") == F.col("dt.date_key"),
                    "inner"
                )

                .select(

                    F.col("fdv.employee_key"),

                    F.col("emp.employee_id"),
                    F.col("emp.employee_name"),
                    F.col("emp.designation"),
                    F.col("emp.region"),
                    F.col("emp.territory"),

                    F.col("doc.doctor_id"),
                    F.col("doc.doctor_name"),
                    F.col("doc.speciality"),

                    F.col("dt.year"),
                    F.col("dt.month"),
                    F.col("dt.month_name"),

                    F.col("fdv.call_duration_min"),
                    F.col("fdv.call_status")

                )

            )

            print("Join Completed Successfully")

        except Exception as e:

            print(f"Join Error : {e}")

            raise


    # =====================================================
    # Select
    # =====================================================

    def create_selected_dataframe(self):

        try:

            print("Selecting Required Columns...")

            self.df_selected = self.df_join

            print("Column Selection Completed")

        except Exception as e:

            print(f"Selection Error : {e}")

            raise


    # =====================================================
    # KPI Calculation
    # =====================================================

    def calculate_call_effectiveness(self):

        try:

            print("Calculating Call Effectiveness KPI...")

            self.df_call_effectiveness = (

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

                    F.avg("call_duration_min").alias("avg_call_duration"),

                    F.count("doctor_id").alias("total_calls"),

                    F.sum(

                        F.when(
                            F.lower(F.col("call_status")) == "completed",
                            1
                        ).otherwise(0)

                    ).alias("completed_calls")

                )

            )

            print("Aggregation Completed")

        except Exception as e:

            print(f"Calculation Error : {e}")

            raise


    # =====================================================
    # Validation
    # =====================================================

    def validate(self):

        try:

            if self.df_call_effectiveness.count() == 0:

                raise Exception("Call Effectiveness KPI DataFrame is Empty")

            print("Validation Successful")

        except Exception as e:

            print(f"Validation Error : {e}")

            raise


    # =====================================================
    # Write
    # =====================================================

    def write_data(self):

        try:

            print("Writing KPI Table...")

            (

                self.df_call_effectiveness.write

                .format("delta")

                .option("overwriteSchema","true")

                .mode("overwrite")

                .saveAsTable(

                    f"{self.catalog}.{self.schema}.kpi_call_effectiveness"

                )

            )

            print("KPI Table Created Successfully")

        except Exception as e:

            print(f"Write Error : {e}")

            raise


    # =====================================================
    # Execute
    # =====================================================

    def execute(self):

        self.read_data()

        self.create_join_dataframe()

        self.create_selected_dataframe()

        self.calculate_call_effectiveness()

        self.validate()

        self.write_data()

        print("Call Effectiveness KPI Completed Successfully")


obj = KPICallEffectiveness()

obj.execute()

display(obj.df_call_effectiveness)