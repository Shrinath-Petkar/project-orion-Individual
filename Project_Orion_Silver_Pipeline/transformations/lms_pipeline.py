# import dlt
# from pyspark.sql import functions as F
# from pyspark.sql.window import Window
# from pyspark.sql.types import IntegerType, DoubleType


# class SilverConfig:
#     CATALOG = "brickbuilder"
#     BRONZE_SCHEMA = "bronze"
#     SILVER_SCHEMA = "silver"

#     @classmethod
#     def bronze_table(cls, table_name: str) -> str:
#         return f"{cls.CATALOG}.{cls.BRONZE_SCHEMA}.{table_name}"


# class QuizAssessmentRules:
#     DROP_RULES = {
#         "valid_quiz_id": "quiz_id IS NOT NULL",
#         "valid_employee_id": "employee_id IS NOT NULL",
#         "valid_score_pct_range": "score_pct BETWEEN 0 AND 100",
#         "correct_not_exceed_total": "correct_answers <= total_questions",
#     }


# # ---- STAGE 1: incremental streaming read + type cast + DQ ----
# @dlt.table(
#     name="lms_quiz_assessment_raw",
#     comment="Silver staging: incremental cast + DQ-flagged rows from Bronze (no drops)",
#     table_properties={"quality": "silver_raw"},
# )
# @dlt.expect_all(QuizAssessmentRules.DROP_RULES)   # changed from expect_all_or_drop
# def lms_quiz_assessment_raw():
#     bronze_df = dlt.read_stream(SilverConfig.bronze_table("lms_quiz_assessment"))

#     typed_df = (
#         bronze_df
#         .withColumn("total_questions", F.col("total_questions").cast(IntegerType()))
#         .withColumn("correct_answers", F.col("correct_answers").cast(IntegerType()))
#         .withColumn("score_pct", F.col("score_pct").cast(DoubleType()))
#     )

#     # Manually evaluate the same rules as plain columns, since expect_all
#     # tracks metrics internally but doesn't expose a queryable status column —
#     # we need our own for downstream routing to Silver vs quarantine.
#     rule_checks = [
#         F.when(~F.expr(rule_sql), F.lit(rule_name)).otherwise(F.lit(None))
#         for rule_name, rule_sql in QuizAssessmentRules.DROP_RULES.items()
#     ]

#     return (
#         typed_df
#         .withColumn("_failed_rules_array", F.array_except(F.array(*rule_checks), F.array(F.lit(None))))
#         .withColumn(
#             "_dq_status",
#             F.when(F.size(F.col("_failed_rules_array")) == 0, F.lit("PASS")).otherwise(F.lit("FAIL"))
#         )
#         .withColumn("_dq_rules_failed", F.concat_ws(",", F.col("_failed_rules_array")))
#         .drop("_failed_rules_array")
#     )


# # ---- STAGE 2: batch dedup over the small staging table ----
# @dlt.table(
#     name="lms_quiz_assessment",
#     comment="Silver layer: deduplicated, validated LMS quiz assessment records",
#     table_properties={"quality": "silver"},
# )
# def lms_quiz_assessment():
#     staged_df = dlt.read(f"{SilverConfig.CATALOG}.{SilverConfig.SILVER_SCHEMA}.lms_quiz_assessment_raw")
#     passed_df = staged_df.filter(F.col("_dq_status") == "PASS")

#     dedup_window = Window.partitionBy("quiz_id", "employee_id") \
#         .orderBy(F.col("_ingested_at").desc())

#     deduped_df = (
#         passed_df
#         .withColumn("_dedup_rank", F.row_number().over(dedup_window))
#         .filter(F.col("_dedup_rank") == 1)
#     )

#     return (
#         deduped_df
#         .select(
#             "quiz_id", "employee_id", "module",
#             "total_questions", "correct_answers", "score_pct",
#             "modified_date", "_source_file",
#         )
#         .withColumn("_silver_processed_at", F.current_timestamp())
#         .withColumn("_silver_run_id", F.expr("uuid()"))
#     )


# @dlt.table(
#     name="lms_quiz_assessment_quarantine",
#     comment="Rows from lms_quiz_assessment that failed one or more DQ rules",
#     table_properties={"quality": "quarantine"},
# )
# def lms_quiz_assessment_quarantine():
#     staged_df = dlt.read(f"{SilverConfig.CATALOG}.{SilverConfig.SILVER_SCHEMA}.lms_quiz_assessment_raw")
#     return (
#         staged_df
#         .filter(F.col("_dq_status") == "FAIL")
#         .select(
#             "quiz_id", "employee_id", "module",
#             "total_questions", "correct_answers", "score_pct",
#             "modified_date",
#             "_dq_status", "_dq_rules_failed",
#             "_source_file", "_sheet_name", "_run_id", "_ingested_at",
#         )
#         .withColumn("_quarantined_at", F.current_timestamp())
#     )

# # For second table lms_certification_tracker
# class CertificationTrackerRules:
#     DROP_RULES = {
#         "valid_employee_id": "employee_id IS NOT NULL",
#         "cert003_name_not_blank": "certification_name IS NOT NULL AND trim(certification_name) != ''",
#         "cert001_expiry_after_issue": "expiry_date_parsed > issue_date_parsed",
#         "cert002_status_matches_expiry": """
#             (expiry_date_parsed < current_date() AND status = 'Expired')
#             OR (expiry_date_parsed >= current_date() AND status != 'Expired')
#         """,
#     }


# @dlt.table(
#     name="lms_certification_tracker_raw",
#     comment="Silver staging: incremental cast + DQ-flagged rows from Bronze (no drops)",
#     table_properties={"quality": "silver_raw"},
# )
# @dlt.expect_all(CertificationTrackerRules.DROP_RULES)
# def lms_certification_tracker_raw():
#     bronze_df = dlt.read_stream(SilverConfig.bronze_table("lms_certification_tracker"))

#     typed_df = (
#         bronze_df
#         .withColumn("issue_date_parsed", F.to_date(F.col("issue_date"), "d-MMM-yy"))
#         .withColumn("expiry_date_parsed", F.to_date(F.col("expiry_date"), "d-MMM-yy"))
#     )

#     rule_checks = [
#         F.when(~F.expr(rule_sql), F.lit(rule_name)).otherwise(F.lit(None))
#         for rule_name, rule_sql in CertificationTrackerRules.DROP_RULES.items()
#     ]

#     return (
#         typed_df
#         .withColumn("_failed_rules_array", F.array_except(F.array(*rule_checks), F.array(F.lit(None))))
#         .withColumn(
#             "_dq_status",
#             F.when(F.size(F.col("_failed_rules_array")) == 0, F.lit("PASS")).otherwise(F.lit("FAIL"))
#         )
#         .withColumn("_dq_rules_failed", F.concat_ws(",", F.col("_failed_rules_array")))
#         .drop("_failed_rules_array")
#     )


# @dlt.table(
#     name="lms_certification_tracker",
#     comment="Silver layer: validated LMS certification tracker records",
#     table_properties={"quality": "silver"},
# )
# def lms_certification_tracker():
#     staged_df = dlt.read(f"{SilverConfig.CATALOG}.{SilverConfig.SILVER_SCHEMA}.lms_certification_tracker_raw")
#     passed_df = staged_df.filter(F.col("_dq_status") == "PASS")

#     return (
#         passed_df
#         .select(
#             "employee_id", "certification_name",
#             "issue_date_parsed", "expiry_date_parsed", "status",
#             "modified_date", "_source_file",
#         )
#         .withColumnRenamed("issue_date_parsed", "issue_date")
#         .withColumnRenamed("expiry_date_parsed", "expiry_date")
#         .withColumn("_silver_processed_at", F.current_timestamp())
#         .withColumn("_silver_run_id", F.expr("uuid()"))
#     )


# @dlt.table(
#     name="lms_certification_tracker_quarantine",
#     comment="Rows from lms_certification_tracker that failed one or more DQ rules",
#     table_properties={"quality": "quarantine"},
# )
# def lms_certification_tracker_quarantine():
#     staged_df = dlt.read(f"{SilverConfig.CATALOG}.{SilverConfig.SILVER_SCHEMA}.lms_certification_tracker_raw")
#     return (
#         staged_df
#         .filter(F.col("_dq_status") == "FAIL")
#         .select(
#             "employee_id", "certification_name",
#             "issue_date_parsed", "expiry_date_parsed", "status",
#             "modified_date",
#             "_dq_status", "_dq_rules_failed",
#             "_source_file", "_sheet_name", "_run_id", "_ingested_at",
#         )
#         .withColumnRenamed("issue_date_parsed", "issue_date")
#         .withColumnRenamed("expiry_date_parsed", "expiry_date")
#         .withColumn("_quarantined_at", F.current_timestamp())
#     )

# # For Third table lms_learning_attendance

# class LearningAttendanceRules:
#     DROP_RULES = {
#         "valid_session_id": "session_id IS NOT NULL",
#         "valid_employee_id": "employee_id IS NOT NULL",
#         "valid_attendance_status": "attendance_status IN ('Present', 'Absent')",
#         "valid_session_duration": "session_duration_min > 0",
#     }


# @dlt.table(
#     name="lms_learning_attendance_raw",
#     comment="Silver staging: incremental cast + DQ-flagged rows from Bronze (no drops)",
#     table_properties={"quality": "silver_raw"},
# )
# @dlt.expect_all(LearningAttendanceRules.DROP_RULES)
# def lms_learning_attendance_raw():
#     bronze_df = dlt.read_stream(SilverConfig.bronze_table("lms_learning_attendance"))

#     typed_df = bronze_df.withColumn(
#         "session_duration_min", F.col("session_duration_min").cast(IntegerType())
#     )

#     rule_checks = [
#         F.when(~F.expr(rule_sql), F.lit(rule_name)).otherwise(F.lit(None))
#         for rule_name, rule_sql in LearningAttendanceRules.DROP_RULES.items()
#     ]

#     return (
#         typed_df
#         .withColumn("_failed_rules_array", F.array_except(F.array(*rule_checks), F.array(F.lit(None))))
#         .withColumn(
#             "_dq_status",
#             F.when(F.size(F.col("_failed_rules_array")) == 0, F.lit("PASS")).otherwise(F.lit("FAIL"))
#         )
#         .withColumn("_dq_rules_failed", F.concat_ws(",", F.col("_failed_rules_array")))
#         .drop("_failed_rules_array")
#     )


# @dlt.table(
#     name="lms_learning_attendance",
#     comment="Silver layer: deduplicated, validated LMS learning attendance records",
#     table_properties={"quality": "silver"},
# )
# def lms_learning_attendance():
#     staged_df = dlt.read(f"{SilverConfig.CATALOG}.{SilverConfig.SILVER_SCHEMA}.lms_learning_attendance_raw")
#     passed_df = staged_df.filter(F.col("_dq_status") == "PASS")

#     dedup_window = Window.partitionBy("session_id", "employee_id") \
#         .orderBy(F.col("_ingested_at").desc())

#     deduped_df = (
#         passed_df
#         .withColumn("_dedup_rank", F.row_number().over(dedup_window))
#         .filter(F.col("_dedup_rank") == 1)
#     )

#     return (
#         deduped_df
#         .select(
#             "session_id", "training_topic", "employee_id",
#             "attendance_status", "session_duration_min",
#             "modified_date", "_source_file",
#         )
#         .withColumn("_silver_processed_at", F.current_timestamp())
#         .withColumn("_silver_run_id", F.expr("uuid()"))
#     )


# @dlt.table(
#     name="lms_learning_attendance_quarantine",
#     comment="Rows from lms_learning_attendance that failed one or more DQ rules",
#     table_properties={"quality": "quarantine"},
# )
# def lms_learning_attendance_quarantine():
#     staged_df = dlt.read(f"{SilverConfig.CATALOG}.{SilverConfig.SILVER_SCHEMA}.lms_learning_attendance_raw")
#     return (
#         staged_df
#         .filter(F.col("_dq_status") == "FAIL")
#         .select(
#             "session_id", "training_topic", "employee_id",
#             "attendance_status", "session_duration_min",
#             "modified_date",
#             "_dq_status", "_dq_rules_failed",
#             "_source_file", "_sheet_name", "_run_id", "_ingested_at",
#         )
#         .withColumn("_quarantined_at", F.current_timestamp())
#     )

# # For Fourth table lms_coaching_effectiveness

# class CoachingEffectivenessRules:
#     DROP_RULES = {
#         "valid_coach_id": "coach_id IS NOT NULL",
#         "valid_employee_id": "employee_id IS NOT NULL",
#         "valid_coaching_score_range": "coaching_score BETWEEN 1 AND 10",
#     }


# @dlt.table(
#     name="lms_coaching_effectiveness_raw",
#     comment="Silver staging: incremental cast + DQ-flagged rows from Bronze (no drops)",
#     table_properties={"quality": "silver_raw"},
# )
# @dlt.expect_all(CoachingEffectivenessRules.DROP_RULES)
# def lms_coaching_effectiveness_raw():
#     bronze_df = dlt.read_stream(SilverConfig.bronze_table("lms_coaching_effectiveness"))

#     typed_df = bronze_df.withColumn(
#         "coaching_score", F.col("coaching_score").cast(IntegerType())
#     )

#     rule_checks = [
#         F.when(~F.expr(rule_sql), F.lit(rule_name)).otherwise(F.lit(None))
#         for rule_name, rule_sql in CoachingEffectivenessRules.DROP_RULES.items()
#     ]

#     return (
#         typed_df
#         .withColumn("_failed_rules_array", F.array_except(F.array(*rule_checks), F.array(F.lit(None))))
#         .withColumn(
#             "_dq_status",
#             F.when(F.size(F.col("_failed_rules_array")) == 0, F.lit("PASS")).otherwise(F.lit("FAIL"))
#         )
#         .withColumn("_dq_rules_failed", F.concat_ws(",", F.col("_failed_rules_array")))
#         .drop("_failed_rules_array")
#     )


# @dlt.table(
#     name="lms_coaching_effectiveness",
#     comment="Silver layer: validated LMS coaching effectiveness records",
#     table_properties={"quality": "silver"},
# )
# def lms_coaching_effectiveness():
#     staged_df = dlt.read(f"{SilverConfig.CATALOG}.{SilverConfig.SILVER_SCHEMA}.lms_coaching_effectiveness_raw")
#     passed_df = staged_df.filter(F.col("_dq_status") == "PASS")

#     return (
#         passed_df
#         .select(
#             "coach_id", "employee_id", "coaching_topic",
#             "coaching_score", "remarks",
#             "modified_date", "_source_file",
#         )
#         .withColumn("_silver_processed_at", F.current_timestamp())
#         .withColumn("_silver_run_id", F.expr("uuid()"))
#     )


# @dlt.table(
#     name="lms_coaching_effectiveness_quarantine",
#     comment="Rows from lms_coaching_effectiveness that failed one or more DQ rules",
#     table_properties={"quality": "quarantine"},
# )
# def lms_coaching_effectiveness_quarantine():
#     staged_df = dlt.read(f"{SilverConfig.CATALOG}.{SilverConfig.SILVER_SCHEMA}.lms_coaching_effectiveness_raw")
#     return (
#         staged_df
#         .filter(F.col("_dq_status") == "FAIL")
#         .select(
#             "coach_id", "employee_id", "coaching_topic",
#             "coaching_score", "remarks",
#             "modified_date",
#             "_dq_status", "_dq_rules_failed",
#             "_source_file", "_sheet_name", "_run_id", "_ingested_at",
#         )
#         .withColumn("_quarantined_at", F.current_timestamp())
#     )

# # For Fifth table lms_login_activity

# class LoginActivityRules:
#     DROP_RULES = {
#         "valid_user_id": "user_id IS NOT NULL",
#         "valid_session_duration": "session_duration_min > 0",
#         "valid_device_type": "device_type IN ('Mobile', 'Laptop', 'Tablet', 'PC')",
#     }


# @dlt.table(
#     name="lms_login_activity_raw",
#     comment="Silver staging: incremental cast + DQ-flagged rows from Bronze (no drops)",
#     table_properties={"quality": "silver_raw"},
# )
# @dlt.expect_all(LoginActivityRules.DROP_RULES)
# def lms_login_activity_raw():
#     bronze_df = dlt.read_stream(SilverConfig.bronze_table("lms_login_activity"))

#     typed_df = (
#         bronze_df
#         .withColumn("session_duration_min", F.col("session_duration_min").cast(IntegerType()))
#         .withColumn("login_time_parsed", F.to_timestamp(F.col("login_time"), "M/d/yy H:mm"))
#     )

#     rule_checks = [
#         F.when(~F.expr(rule_sql), F.lit(rule_name)).otherwise(F.lit(None))
#         for rule_name, rule_sql in LoginActivityRules.DROP_RULES.items()
#     ]

#     return (
#         typed_df
#         .withColumn("_failed_rules_array", F.array_except(F.array(*rule_checks), F.array(F.lit(None))))
#         .withColumn(
#             "_dq_status",
#             F.when(F.size(F.col("_failed_rules_array")) == 0, F.lit("PASS")).otherwise(F.lit("FAIL"))
#         )
#         .withColumn("_dq_rules_failed", F.concat_ws(",", F.col("_failed_rules_array")))
#         .drop("_failed_rules_array")
#     )


# @dlt.table(
#     name="lms_login_activity",
#     comment="Silver layer: validated LMS login activity records",
#     table_properties={"quality": "silver"},
# )
# def lms_login_activity():
#     staged_df = dlt.read(f"{SilverConfig.CATALOG}.{SilverConfig.SILVER_SCHEMA}.lms_login_activity_raw")
#     passed_df = staged_df.filter(F.col("_dq_status") == "PASS")

#     return (
#         passed_df
#         .select(
#             "user_id", "login_time_parsed", "device_type",
#             "session_duration_min", "location",
#             "modified_date", "_source_file",
#         )
#         .withColumnRenamed("login_time_parsed", "login_time")
#         .withColumn("_silver_processed_at", F.current_timestamp())
#         .withColumn("_silver_run_id", F.expr("uuid()"))
#     )


# @dlt.table(
#     name="lms_login_activity_quarantine",
#     comment="Rows from lms_login_activity that failed one or more DQ rules",
#     table_properties={"quality": "quarantine"},
# )
# def lms_login_activity_quarantine():
#     staged_df = dlt.read(f"{SilverConfig.CATALOG}.{SilverConfig.SILVER_SCHEMA}.lms_login_activity_raw")
#     return (
#         staged_df
#         .filter(F.col("_dq_status") == "FAIL")
#         .select(
#             "user_id", "login_time_parsed", "device_type",
#             "session_duration_min", "location",
#             "modified_date",
#             "_dq_status", "_dq_rules_failed",
#             "_source_file", "_sheet_name", "_run_id", "_ingested_at",
#         )
#         .withColumnRenamed("login_time_parsed", "login_time")
#         .withColumn("_quarantined_at", F.current_timestamp())
#     )