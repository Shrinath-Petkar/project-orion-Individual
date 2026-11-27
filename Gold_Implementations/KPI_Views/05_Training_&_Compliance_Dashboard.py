# Databricks notebook source
# MAGIC %md
# MAGIC #28 Training Completion %

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime


class KPITrainingCompletion:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_training_df = None
        self.dim_employee_df = None
        self.dim_date_df = None

        self.df_join = None
        self.df_training_completion = None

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

    # =====================================================
    # Join Tables
    # =====================================================

    def create_join_dataframe(self):

        try:

            self.log("Joining Fact & Dimension Tables...")

            self.df_join = (

                self.fact_training_df.alias("ft")

                .join(

                    self.dim_employee_df.alias("de"),

                    F.col("ft.employee_key") == F.col("de.employee_key"),

                    "inner"

                )

                .join(

                    self.dim_date_df.alias("dd"),

                    F.col("ft.date_key") == F.col("dd.date_key"),

                    "inner"

                )

                .select(

                    F.col("ft.employee_key"),

                    F.col("de.employee_id"),

                    F.col("de.employee_name"),

                    F.col("de.designation"),

                    F.col("de.region"),

                    F.col("de.territory"),

                    F.col("dd.year"),

                    F.col("dd.month"),

                    F.col("dd.month_name"),

                    F.col("ft.training_name"),

                    F.col("ft.status")

                )

            )

            self.log("Join Completed Successfully")

        except Exception as e:

            self.log(f"Join Error : {e}")

            raise

    # =====================================================
    # KPI Calculation
    # =====================================================

    def calculate_training_completion(self):

        try:

            self.log("Calculating Training Completion KPI...")

            self.df_training_completion = (

                self.df_join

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

                    F.count("training_name").alias("total_trainings"),

                    F.sum(

                        F.when(

                            F.lower(F.col("status")) == "completed",

                            1

                        ).otherwise(0)

                    ).alias("completed_trainings")

                )

                .withColumn(

                    "training_completion_pct",

                    F.round(

                        F.when(

                            F.col("total_trainings") == 0,

                            0

                        ).otherwise(

                            (F.col("completed_trainings") * 100.0)

                            / F.col("total_trainings")

                        ),

                        2

                    )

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

            if len(self.df_training_completion.head(1)) == 0:

                raise Exception("Training Completion KPI DataFrame is Empty")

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

            self.df_training_completion.createOrReplaceTempView(
                "vw_kpi_training_completion"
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

        self.calculate_training_completion()

        self.validate()

        self.create_temp_view()

        self.log("Training Completion KPI Completed Successfully")


obj = KPITrainingCompletion()

obj.execute()

display(obj.df_training_completion)

# COMMAND ----------

# MAGIC %md
# MAGIC #29 Quiz Score

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime


class KPIQuizScore:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_training_df = None
        self.dim_employee_df = None
        self.dim_date_df = None

        self.df_join = None
        self.df_quiz_score = None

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

    # =====================================================
    # Join Tables
    # =====================================================

    def create_join_dataframe(self):

        try:

            self.log("Joining Fact & Dimension Tables...")

            self.df_join = (

                self.fact_training_df.alias("ft")

                .join(
                    self.dim_employee_df.alias("de"),
                    F.col("ft.employee_key") == F.col("de.employee_key"),
                    "inner"
                )

                .join(
                    self.dim_date_df.alias("dd"),
                    F.col("ft.date_key") == F.col("dd.date_key"),
                    "inner"
                )

                .select(

                    F.col("ft.employee_key"),

                    F.col("de.employee_id"),

                    F.col("de.employee_name"),

                    F.col("de.designation"),

                    F.col("de.region"),

                    F.col("de.territory"),

                    F.col("dd.year"),

                    F.col("dd.month"),

                    F.col("dd.month_name"),

                    F.col("ft.training_name"),

                    F.col("ft.quiz_score")

                )

            )

            self.log("Join Completed Successfully")

        except Exception as e:

            self.log(f"Join Error : {e}")

            raise

    # =====================================================
    # KPI Calculation
    # =====================================================

    def calculate_quiz_score(self):

        try:

            self.log("Calculating Quiz Score KPI...")

            self.df_quiz_score = (

                self.df_join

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

                    F.round(

                        F.avg("quiz_score"),

                        2

                    ).alias("avg_quiz_score")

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

            if len(self.df_quiz_score.head(1)) == 0:

                raise Exception("Quiz Score KPI DataFrame is Empty")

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

            self.df_quiz_score.createOrReplaceTempView(
                "vw_kpi_quiz_score"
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

        self.calculate_quiz_score()

        self.validate()

        self.create_temp_view()

        self.log("Quiz Score KPI Completed Successfully")


obj = KPIQuizScore()

obj.execute()

display(obj.df_quiz_score)

# COMMAND ----------

# MAGIC %md
# MAGIC #30 Certifications Expiring

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime


class KPICertificationsExpiring:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_certification_df = None
        self.dim_employee_df = None
        self.dim_date_df = None

        self.df_join = None
        self.df_certification_expiring = None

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

            self.fact_certification_df = spark.table(
                f"{self.catalog}.{self.schema}.fact_certification"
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
    # Join Tables
    # =====================================================

    def create_join_dataframe(self):

        try:

            self.log("Joining Fact & Dimension Tables...")

            self.df_join = (

                self.fact_certification_df.alias("fc")

                .join(
                    self.dim_employee_df.alias("de"),
                    F.col("fc.employee_key") == F.col("de.employee_key"),
                    "inner"
                )

                .join(
                    self.dim_date_df.alias("dd"),
                    F.col("fc.expiry_date") == F.col("dd.full_date"),
                    "left"
                )

                .select(

                    F.col("fc.employee_key"),

                    F.col("de.employee_id"),

                    F.col("de.employee_name"),

                    F.col("de.designation"),

                    F.col("de.region"),

                    F.col("de.territory"),

                    F.col("dd.year"),

                    F.col("dd.month"),

                    F.col("dd.month_name"),

                    F.col("fc.certification_name"),

                    F.col("fc.expiry_date"),

                    F.col("fc.status")

                )

            )

            self.log("Join Completed Successfully")

        except Exception as e:

            self.log(f"Join Error : {e}")

            raise

    # =====================================================
    # KPI Calculation
    # =====================================================

    def calculate_certifications_expiring(self):

        try:

            self.log("Calculating Certifications Expiring KPI...")

            self.df_certification_expiring = (

                self.df_join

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

                    F.count(

                        F.when(

                            F.col("expiry_date") <= F.date_add(F.current_date(), 30),

                            F.col("certification_name")

                        )

                    ).alias("certifications_expiring")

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

            if len(self.df_certification_expiring.head(1)) == 0:

                raise Exception("Certifications Expiring KPI DataFrame is Empty")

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

            self.df_certification_expiring.createOrReplaceTempView(
                "vw_kpi_certifications_expiring"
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

        self.calculate_certifications_expiring()

        self.validate()

        self.create_temp_view()

        self.log("Certifications Expiring KPI Completed Successfully")


obj = KPICertificationsExpiring()

obj.execute()

display(obj.df_certification_expiring)

# COMMAND ----------

# MAGIC %md
# MAGIC # 31 Attendance Rate

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime


class KPIAttendanceRate:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_training_df = None
        self.dim_employee_df = None
        self.dim_date_df = None

        self.df_join = None
        self.df_attendance = None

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

    # =====================================================
    # Join Tables
    # =====================================================

    def create_join_dataframe(self):

        try:

            self.log("Joining Fact & Dimension Tables...")

            self.df_join = (

                self.fact_training_df.alias("ft")

                .join(
                    self.dim_employee_df.alias("de"),
                    F.col("ft.employee_key") == F.col("de.employee_key"),
                    "inner"
                )

                .join(
                    self.dim_date_df.alias("dd"),
                    F.col("ft.date_key") == F.col("dd.date_key"),
                    "inner"
                )

                .select(

                    F.col("ft.employee_key"),

                    F.col("de.employee_id"),

                    F.col("de.employee_name"),

                    F.col("de.designation"),

                    F.col("de.region"),

                    F.col("de.territory"),

                    F.col("dd.year"),

                    F.col("dd.month"),

                    F.col("dd.month_name"),

                    F.col("ft.training_name"),

                    F.col("ft.status")

                )

            )

            self.log("Join Completed Successfully")

        except Exception as e:

            self.log(f"Join Error : {e}")

            raise

    # =====================================================
    # KPI Calculation
    # =====================================================

    def calculate_attendance_rate(self):

        try:

            self.log("Calculating Attendance Rate KPI...")

            self.df_attendance = (

                self.df_join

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

                    F.count("training_name").alias("total_trainings"),

                    F.sum(

                        F.when(

                            F.lower(F.col("status")) == "completed",

                            1

                        ).otherwise(0)

                    ).alias("completed_trainings")

                )

                .withColumn(

                    "attendance_rate_pct",

                    F.round(

                        F.when(

                            F.col("total_trainings") == 0,

                            0

                        ).otherwise(

                            (F.col("completed_trainings") * 100.0)

                            / F.col("total_trainings")

                        ),

                        2

                    )

                )

            )

            self.log("Attendance Rate Calculated Successfully")

        except Exception as e:

            self.log(f"Calculation Error : {e}")

            raise

    # =====================================================
    # Validation
    # =====================================================

    def validate(self):

        try:

            if len(self.df_attendance.head(1)) == 0:

                raise Exception("Attendance Rate KPI DataFrame is Empty")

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

            self.df_attendance.createOrReplaceTempView(
                "vw_kpi_attendance_rate"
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

        self.calculate_attendance_rate()

        self.validate()

        self.create_temp_view()

        self.log("Attendance Rate KPI Completed Successfully")


obj = KPIAttendanceRate()

obj.execute()

display(obj.df_attendance)

# COMMAND ----------

# MAGIC %md
# MAGIC #32 Skill Matrix Score

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime


class KPISkillMatrixScore:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_training_df = None
        self.dim_employee_df = None
        self.dim_date_df = None

        self.df_join = None
        self.df_skill_matrix = None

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

    # =====================================================
    # Join Tables
    # =====================================================

    def create_join_dataframe(self):

        try:

            self.log("Joining Fact & Dimension Tables...")

            self.df_join = (

                self.fact_training_df.alias("ft")

                .join(
                    self.dim_employee_df.alias("de"),
                    F.col("ft.employee_key") == F.col("de.employee_key"),
                    "inner"
                )

                .join(
                    self.dim_date_df.alias("dd"),
                    F.col("ft.date_key") == F.col("dd.date_key"),
                    "inner"
                )

                .select(

                    F.col("ft.employee_key"),

                    F.col("de.employee_id"),

                    F.col("de.employee_name"),

                    F.col("de.designation"),

                    F.col("de.region"),

                    F.col("de.territory"),

                    F.col("dd.year"),

                    F.col("dd.month"),

                    F.col("dd.month_name"),

                    F.col("ft.quiz_score")

                )

            )

            self.log("Join Completed Successfully")

        except Exception as e:

            self.log(f"Join Error : {e}")

            raise

    # =====================================================
    # KPI Calculation
    # =====================================================

    def calculate_skill_matrix(self):

        try:

            self.log("Calculating Skill Matrix Score KPI...")

            self.df_skill_matrix = (

                self.df_join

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

                    F.round(

                        F.avg("quiz_score"),

                        2

                    ).alias("skill_matrix_score")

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

            if len(self.df_skill_matrix.head(1)) == 0:

                raise Exception("Skill Matrix Score KPI DataFrame is Empty")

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

            self.df_skill_matrix.createOrReplaceTempView(
                "vw_kpi_skill_matrix_score"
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

        self.calculate_skill_matrix()

        self.validate()

        self.create_temp_view()

        self.log("Skill Matrix Score KPI Completed Successfully")


obj = KPISkillMatrixScore()

obj.execute()

display(obj.df_skill_matrix)

# COMMAND ----------

# MAGIC %md
# MAGIC #31 Training-wise Completion

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime


class KPITrainingWiseCompletion:

    def __init__(self):

        self.catalog = "brickbuilder"
        self.schema = "gold"

        self.fact_training_df = None
        self.dim_employee_df = None
        self.dim_date_df = None

        self.df_join = None
        self.df_training_completion = None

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

    # =====================================================
    # Join Tables
    # =====================================================

    def create_join_dataframe(self):

        try:

            self.log("Joining Fact & Dimension Tables...")

            self.df_join = (

                self.fact_training_df.alias("ft")

                .join(
                    self.dim_employee_df.alias("de"),
                    F.col("ft.employee_key") == F.col("de.employee_key"),
                    "inner"
                )

                .join(
                    self.dim_date_df.alias("dd"),
                    F.col("ft.date_key") == F.col("dd.date_key"),
                    "inner"
                )

                .select(

                    F.col("ft.training_name"),

                    F.col("ft.status"),

                    F.col("de.employee_key"),

                    F.col("de.employee_id"),

                    F.col("de.employee_name"),

                    F.col("dd.year"),

                    F.col("dd.month"),

                    F.col("dd.month_name")

                )

            )

            self.log("Join Completed Successfully")

        except Exception as e:

            self.log(f"Join Error : {e}")

            raise

    # =====================================================
    # KPI Calculation
    # =====================================================

    def calculate_training_completion(self):

        try:

            self.log("Calculating Training-wise Completion KPI...")

            self.df_training_completion = (

                self.df_join

                .groupBy(

                    "training_name",

                    "year",

                    "month",

                    "month_name"

                )

                .agg(

                    F.countDistinct("employee_id").alias("total_employees"),

                    F.countDistinct(

                        F.when(

                            F.lower(F.col("status")) == "completed",

                            F.col("employee_id")

                        )

                    ).alias("completed_employees")

                )

                .withColumn(

                    "training_completion_pct",

                    F.round(

                        F.when(

                            F.col("total_employees") == 0,

                            0

                        ).otherwise(

                            (F.col("completed_employees") * 100.0)

                            / F.col("total_employees")

                        ),

                        2

                    )

                )

                .orderBy(

                    "training_name",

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

            if len(self.df_training_completion.head(1)) == 0:

                raise Exception("Training-wise Completion KPI DataFrame is Empty")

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

            self.df_training_completion.createOrReplaceTempView(
                "vw_kpi_training_wise_completion"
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

        self.calculate_training_completion()

        self.validate()

        self.create_temp_view()

        self.log("Training-wise Completion KPI Completed Successfully")


obj = KPITrainingWiseCompletion()

obj.execute()

display(obj.df_training_completion)