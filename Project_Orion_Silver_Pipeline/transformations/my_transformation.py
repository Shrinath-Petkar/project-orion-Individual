# ============================================================
# Project Orion — Silver Layer (Fully Generic, MongoDB-Driven)
# Silver tables    → brickbuilder.silver
# Quarantine tables → brickbuilder.silver_quarantine
# ============================================================


import dlt
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StringType, IntegerType, DoubleType, TimestampType, DateType
from pymongo import MongoClient


class SilverConfig:
    CATALOG = "brickbuilder"
    BRONZE_SCHEMA = "bronze"
    SILVER_SCHEMA = "silver"
    STAGING_SCHEMA = "silver_staging"
    QUARANTINE_SCHEMA = "silver_quarantine"

    @classmethod
    def bronze_table(cls, table_name: str) -> str:
        return f"{cls.CATALOG}.{cls.BRONZE_SCHEMA}.{table_name}"

    @classmethod
    def silver_raw_table(cls, table_name: str) -> str:
        # staging tables live alongside silver, suffixed _raw
        return f"{cls.CATALOG}.{cls.STAGING_SCHEMA}.{table_name}_raw"   # points to new schema now

    @classmethod
    def silver_table(cls, table_name: str) -> str:
        return f"{cls.CATALOG}.{cls.SILVER_SCHEMA}.{table_name}"

    @classmethod
    def quarantine_table(cls, table_name: str) -> str:
        return f"{cls.CATALOG}.{cls.QUARANTINE_SCHEMA}.{table_name}_quarantine"


class MongoConfigLoader:
    """Reads Silver config from the same collections the DQ framework uses."""

    def __init__(self, connection_string, db_name="project_orion"):
        self.client = MongoClient(connection_string)
        self.db = self.client[db_name]

    def get_schema_docs(self):
        return list(self.db["schema_master"].find({"active_flag": "Y"}))

    def get_dq_checks_docs(self, table_name):
        return list(self.db["dq_checks"].find({"table_name": table_name}))


class DQRuleBuilder:
    """
    Maps dq_checks.check_type -> SQL boolean expression.
    Extensible: add a method + registry entry for any new check_type
    that shows up in Mongo later, with zero other code changes.
    """

    def __init__(self):
        self._builders = {
            "not_null": self._build_not_null,
            "range": self._build_range,
            "not_null_unless": self._build_not_null_unless,   # NEW
        }
        # "unique" excluded — it's a cross-row concept, handled as a
        # dedup key downstream, not a per-row expectation.

    def build(self, check_type: str, column: str, parameters: dict):
        builder = self._builders.get(check_type)
        return builder(column, parameters or {}) if builder else None

    def _build_not_null(self, column, params):
        return f"{column} IS NOT NULL"

    def _build_range(self, column, params):
        return f"{column} BETWEEN {params['min_value']} AND {params['max_value']}"
    
    def _build_not_null_unless(self, column, params):
        skip_col = params["skip_column"]
        skip_values = ", ".join(f"'{v}'" for v in params["skip_values"])
        return f"({skip_col} IN ({skip_values})) OR ({column} IS NOT NULL)"


class SilverConfigBuilder:
    def __init__(self, mongo_loader: MongoConfigLoader, rule_builder: DQRuleBuilder):
        self.mongo = mongo_loader
        self.rules = rule_builder

    def build_all(self):
        return [self._build_one(doc["table_name"], doc) for doc in self.mongo.get_schema_docs()]

    def _build_one(self, table_name, schema_doc):
        columns = [
            {"name": c["source_column"], "datatype": c["expected_datatype"]}
            for c in schema_doc["schema"] if c.get("active_flag") == "Y"
        ]

        dq_rules, dedup_keys = {}, []
        for dq_doc in self.mongo.get_dq_checks_docs(table_name):
            column = dq_doc["column_name"]
            for check in dq_doc.get("dq_checks", []):
                if not check.get("is_active"):
                    continue
                if check["check_type"] == "unique":
                    dedup_keys.append(column)
                    continue
                expr = self.rules.build(check["check_type"], column, check.get("parameters"))
                if expr:
                    dq_rules[f"{table_name}_{column}_{check['check_type']}"] = expr

        return {
            "table_name": table_name,
            "source_table": SilverConfig.bronze_table(table_name),
            "columns": columns,
            "dq_rules": dq_rules,
            "dedup_keys": dedup_keys,
        }


# Only auto-cast types where a blind cast is safe.
# DATE/TIMESTAMP intentionally excluded — source formats vary per table
# (e.g. "12-Apr-20", "4/18/25 9:12") and a blind cast silently nulls
# the value, which then fails every not_null rule. Left as raw string
# for now; proper per-table date parsing is a follow-up.
DATATYPE_MAP = {
    "STRING": StringType(),
    "INTEGER": IntegerType(),
    "INT": IntegerType(),
    "DOUBLE": DoubleType(),
    "FLOAT": DoubleType(),
}

def _safe_numeric_cast(df, column_name, spark_type):
    # Strips thousands-separator commas (e.g. "1,190,000") before casting,
    # so currency-formatted numbers don't silently become null.
    return df.withColumn(
        column_name,
        F.regexp_replace(F.col(column_name).cast(StringType()), ",", "").cast(spark_type)
    )

def _parse_date_generic(df, column):
    formats = [
        'dd/MM/yyyy', 'd/M/yyyy', 'yyyy-MM-dd', 'MM/dd/yy', 'M/d/yy',
        'dd-MMM-yy', 'd-MMM-yy', 'yy-MMM', 'MMM-yy',
    ]
    return df.withColumn(
        column,
        F.coalesce(*[F.expr(f"try_to_date({column}, '{fmt}')") for fmt in formats])
    )

def _parse_timestamp_generic(df, column):
    # Time-only formats come last: bronze stores time-of-day columns
    # (login_time, logout_time, ...) as "HH:mm:ss" strings, because
    # Delta Lake cannot persist the TIME type. try_to_timestamp maps
    # them to the epoch-date timestamp (1970-01-01 09:42:00) instead
    # of silently nulling the value and failing every not_null rule.
    formats = [
        'M/d/yy H:mm', 'M/d/yy HH:mm', 'MM/dd/yy HH:mm', 'dd/MM/yyyy HH:mm',
        'd/M/yy HH:mm', 'yyyy-MM-dd HH:mm:ss',
        'HH:mm:ss', 'H:mm:ss', 'HH:mm', 'H:mm',
    ]
    return df.withColumn(
        column,
        F.coalesce(*[F.expr(f"try_to_timestamp({column}, '{fmt}')") for fmt in formats])
    )

def generate_silver_tables(cfg: dict):
    table_name = cfg["table_name"]
    business_cols = [c["name"] for c in cfg["columns"]]

    @dlt.table(
        name=SilverConfig.silver_raw_table(table_name),
        comment=f"Silver staging (generic): {table_name}",
        table_properties={"quality": "silver_raw"},
    )
    @dlt.expect_all(cfg["dq_rules"] if cfg["dq_rules"] else {"always_true": "1=1"})
    def _raw():
        df = dlt.read_stream(cfg["source_table"])

        for col_cfg in cfg["columns"]:
            dtype = col_cfg["datatype"].upper()
            if dtype in ("INTEGER", "INT", "DOUBLE", "FLOAT"):
                df = _safe_numeric_cast(df, col_cfg["name"], DATATYPE_MAP[dtype])
            elif dtype == "DATE":
                df = _parse_date_generic(df, col_cfg["name"])
            elif dtype == "TIMESTAMP":
                df = _parse_timestamp_generic(df, col_cfg["name"])
            # STRING columns: left as-is, already correct type

        if not cfg["dq_rules"]:
            return df.withColumn("_dq_status", F.lit("PASS")).withColumn("_dq_rules_failed", F.lit(None).cast("string"))

        rule_checks = [
            F.when(~F.expr(sql), F.lit(name)).otherwise(F.lit(None))
            for name, sql in cfg["dq_rules"].items()
        ]
        return (
            df.withColumn("_failed_rules_array", F.array_except(F.array(*rule_checks), F.array(F.lit(None))))
              .withColumn("_dq_status", F.when(F.size("_failed_rules_array") == 0, F.lit("PASS")).otherwise(F.lit("FAIL")))
              .withColumn("_dq_rules_failed", F.concat_ws(",", F.col("_failed_rules_array")))
              .drop("_failed_rules_array")
        )

    @dlt.table(
        name=SilverConfig.silver_table(table_name),
        comment=f"Silver (generic): {table_name}",
        table_properties={"quality": "silver"},
    )
    def _silver():
        df = dlt.read(SilverConfig.silver_raw_table(table_name)).filter(F.col("_dq_status") == "PASS")

        if cfg["dedup_keys"]:
            window = Window.partitionBy(*cfg["dedup_keys"]).orderBy(F.col("_ingested_at").desc())
            df = df.withColumn("_rank", F.row_number().over(window)).filter(F.col("_rank") == 1).drop("_rank")

        select_cols = business_cols + (["modified_date"] if "modified_date" not in business_cols else []) + ["_source_file"]
        return (
            df.select(*select_cols)
              .withColumn("_silver_processed_at", F.current_timestamp())
              .withColumn("_silver_run_id", F.expr("uuid()"))
        )

    @dlt.table(
        name=SilverConfig.quarantine_table(table_name),
        comment=f"Quarantine (generic): {table_name}",
        table_properties={"quality": "quarantine"},
    )
    def _quarantine():
        df = dlt.read(SilverConfig.silver_raw_table(table_name)).filter(F.col("_dq_status") == "FAIL")
        select_cols = business_cols + (["modified_date"] if "modified_date" not in business_cols else []) + \
            ["_dq_status", "_dq_rules_failed", "_source_file", "_sheet_name", "_run_id", "_ingested_at"]
        return df.select(*select_cols).withColumn("_quarantined_at", F.current_timestamp())


# ============================================================
# Driver — builds config from Mongo, generates all 25 table sets
# ============================================================

mongo_loader = MongoConfigLoader(
    connection_string=dbutils.secrets.get(scope="project_orion", key="mongo_connection_string")
)
rule_builder = DQRuleBuilder()
config_builder = SilverConfigBuilder(mongo_loader, rule_builder)

all_configs = config_builder.build_all()
print(f"Loaded {len(all_configs)} table configs from MongoDB")

for cfg in all_configs:
    generate_silver_tables(cfg)