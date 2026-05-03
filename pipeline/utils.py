from __future__ import annotations

import json
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterable, Optional

import yaml
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T


DEFAULT_CONFIG_PATH = "/data/config/pipeline_config.yaml"
FALLBACK_CONFIG_PATH = "/app/config/pipeline_config.yaml"

DEFAULT_PARTITIONS = 4
SPARK_LOCAL_DIR = "/data/output/_spark_tmp"

DQ_CODES = [
    "ORPHANED_ACCOUNT",
    "DUPLICATE_DEDUPED",
    "TYPE_MISMATCH",
    "DATE_FORMAT",
    "CURRENCY_VARIANT",
    "NULL_REQUIRED",
]


def load_config() -> Dict:
    config_path = os.environ.get("PIPELINE_CONFIG", DEFAULT_CONFIG_PATH)

    if not os.path.exists(config_path):
        config_path = FALLBACK_CONFIG_PATH

    with open(config_path, "r", encoding="utf-8") as handle:
        return yaml.safe_load(handle) or {}


def load_yaml(path: str) -> Dict:
    if not os.path.exists(path):
        return {}

    with open(path, "r", encoding="utf-8") as handle:
        return yaml.safe_load(handle) or {}


def get_spark(config: Dict, stage_name: str) -> SparkSession:
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("SPARK_LOCAL_HOSTNAME", "localhost")
    os.environ.setdefault("HOSTNAME", "localhost")
    os.environ.setdefault("PYSPARK_PYTHON", "python")
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", "python")

    Path(SPARK_LOCAL_DIR).mkdir(parents=True, exist_ok=True)

    spark_config = config.get("spark", {}) or {}

    master = spark_config.get("master", "local[2]")
    app_name = f"{spark_config.get('app_name', 'nedbank-de-pipeline')}-{stage_name}"
    shuffle_partitions = int(spark_config.get("shuffle_partitions", DEFAULT_PARTITIONS))

    spark = (
        SparkSession.builder
        .master(master)
        .appName(app_name)
        .config("spark.local.dir", SPARK_LOCAL_DIR)
        .config("spark.executor.memory", "1g")
        .config("spark.driver.memory", "512m")
        .config("spark.executor.cores", "2")
        .config("spark.cores.max", "2")
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
.config("spark.default.parallelism", str(shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.local.ip", "127.0.0.1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.debug.maxToStringFields", "100")
        .config("spark.io.compression.codec", "lz4")
        .config("spark.sql.parquet.compression.codec", "uncompressed")
        .config("spark.hadoop.parquet.compression", "UNCOMPRESSED")
        .config("spark.sql.parquet.enableVectorizedReader", "false")
        .config("spark.driver.extraJavaOptions", "-Djava.io.tmpdir=/tmp")
        .config("spark.executor.extraJavaOptions", "-Djava.io.tmpdir=/tmp")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    return spark


def reset_path(path: str) -> None:
    if path.startswith("/data/output") or path.startswith("/tmp"):
        shutil.rmtree(path, ignore_errors=True)


def write_delta(df: DataFrame, path: str, mode: str = "overwrite") -> None:
    Path(path).parent.mkdir(parents=True, exist_ok=True)

    (
        df
        .coalesce(2)  # minimal partitions, no shuffle
        .write
        .format("parquet")
        .mode(mode)
        .option("compression", "uncompressed")
        .option("maxRecordsPerFile", 500000)  # 🔥 KEY FIX
        .save(path)
    )


def read_delta(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.format("parquet").load(path)


def stable_bigint_key(*cols: str) -> F.Column:
    prepared = [F.coalesce(F.col(c).cast("string"), F.lit("")) for c in cols]

    return F.pmod(
        F.xxhash64(*prepared),
        F.lit(9223372036854775807),
    ).cast(T.LongType())


def parse_flexible_date(col_name: str) -> F.Column:
    c = F.trim(F.col(col_name).cast("string"))

    epoch_seconds = (
        F.when(c.rlike(r"^[0-9]{13}$"), (c.cast("double") / F.lit(1000)).cast("long"))
        .when(c.rlike(r"^[0-9]{10}$"), c.cast("long"))
    )

    return F.coalesce(
        F.to_date(c, "yyyy-MM-dd"),
        F.to_date(c, "dd/MM/yyyy"),
        F.to_date(F.from_unixtime(epoch_seconds)),
    )


def parse_timestamp(date_col: str, time_col: str) -> F.Column:
    parsed_date = F.date_format(parse_flexible_date(date_col), "yyyy-MM-dd")
    parsed_time = F.coalesce(F.trim(F.col(time_col).cast("string")), F.lit("00:00:00"))

    return F.to_timestamp(
        F.concat_ws(" ", parsed_date, parsed_time),
        "yyyy-MM-dd HH:mm:ss",
    )


def standardise_currency(col_name: str) -> F.Column:
    c = F.upper(F.trim(F.col(col_name).cast("string")))

    return (
        F.when(c.isin("ZAR", "R", "RAND", "RANDS", "710"), F.lit("ZAR"))
        .otherwise(c)
    )


def dedupe_latest(
    df: DataFrame,
    key_col: str,
    order_cols: Optional[Iterable[F.Column]] = None,
) -> DataFrame:
    if order_cols is None:
        order_cols = [F.col("ingestion_timestamp").desc_nulls_last()]

    w = Window.partitionBy(key_col).orderBy(*order_cols)

    return (
        df
        .where(
            F.col(key_col).isNotNull()
            & (F.trim(F.col(key_col).cast("string")) != "")
        )
        .withColumn("_rn", F.row_number().over(w))
        .where(F.col("_rn") == 1)
        .drop("_rn")
    )


def add_missing_columns(df: DataFrame, required: Dict[str, T.DataType]) -> DataFrame:
    for name, dtype in required.items():
        if name not in df.columns:
            df = df.withColumn(name, F.lit(None).cast(dtype))

    return df


def coerce_to_schema(df: DataFrame, schema: T.StructType) -> DataFrame:
    for field in schema.fields:
        if field.name not in df.columns:
            df = df.withColumn(field.name, F.lit(None).cast(field.dataType))

    return df.select(
        [
            F.col(field.name).cast(field.dataType).alias(field.name)
            for field in schema.fields
        ]
    )


def write_dq_report(
    path: str,
    counts: Optional[Dict[str, int]] = None,
    *,
    stage: str = "2",
    run_timestamp: Optional[str] = None,
    source_record_counts: Optional[Dict[str, int]] = None,
    gold_layer_record_counts: Optional[Dict[str, int]] = None,
    execution_duration_seconds: Optional[float] = None,
    dq_rules: Optional[Dict] = None,
) -> None:
    counts = _normalise_dq_counts(counts or {})
    dq_rules = dq_rules or {}
    run_timestamp = run_timestamp or datetime.now(timezone.utc).isoformat()

    dq_issues = []

    for code in DQ_CODES:
        records_affected = int(counts.get(code, 0))

        if records_affected <= 0:
            continue

        rule = _rule_for_code(dq_rules, code)

        dq_issues.append(
            {
                "issue_code": code,
                "records_affected": records_affected,
                "handling_action": _handling_action_for(code, rule),
                "detection": _detection_for(code, rule),
            }
        )

    report = {
        "$schema": "nedbank-de-challenge/dq-report/v1",
        "run_timestamp": run_timestamp,
        "stage": str(stage),
        "source_record_counts": source_record_counts or {},
        "dq_issues": dq_issues,
        "gold_layer_record_counts": gold_layer_record_counts or {},
        "execution_duration_seconds": execution_duration_seconds,
        "summary": {
            "total_flagged_records": int(sum(counts.get(code, 0) for code in DQ_CODES)),
            "issue_count": {code: int(counts.get(code, 0)) for code in DQ_CODES},
        },
    }

    Path(path).parent.mkdir(parents=True, exist_ok=True)

    with open(path, "w", encoding="utf-8") as handle:
        json.dump(report, handle, indent=2)


def _normalise_dq_counts(counts: Dict[str, int]) -> Dict[str, int]:
    aliases = {
        "duplicate_transactions": "DUPLICATE_DEDUPED",
        "orphaned_transactions": "ORPHANED_ACCOUNT",
        "amount_type_mismatch": "TYPE_MISMATCH",
        "date_format_inconsistency": "DATE_FORMAT",
        "currency_variants": "CURRENCY_VARIANT",
        "null_account_id": "NULL_REQUIRED",
    }

    normalised = {}

    for key, value in counts.items():
        canonical_key = aliases.get(str(key), str(key).upper())
        normalised[canonical_key] = int(value)

    return normalised


def _rule_for_code(dq_rules: Dict, code: str) -> Dict:
    if not dq_rules:
        return {}

    if code in dq_rules:
        return dq_rules.get(code) or {}

    rules = dq_rules.get("rules")

    if isinstance(rules, dict):
        return rules.get(code) or {}

    if isinstance(rules, list):
        for rule in rules:
            if str(rule.get("issue_code", "")).upper() == code:
                return rule or {}

    return {}


def _handling_action_for(code: str, rule: Optional[Dict] = None) -> str:
    rule = rule or {}

    configured_action = (
        rule.get("handling_action")
        or rule.get("action")
        or rule.get("handling")
    )

    if configured_action:
        return str(configured_action)

    return {
        "ORPHANED_ACCOUNT": "quarantine_from_gold_fact_and_report",
        "DUPLICATE_DEDUPED": "deduplicate_keep_latest_and_report",
        "TYPE_MISMATCH": "cast_to_expected_type_and_report_if_uncastable",
        "DATE_FORMAT": "parse_supported_formats_and_report_if_unparseable",
        "CURRENCY_VARIANT": "standardise_to_ZAR",
        "NULL_REQUIRED": "reject_from_silver_and_report",
    }.get(code, "report")


def _detection_for(code: str, rule: Optional[Dict] = None) -> str:
    rule = rule or {}

    configured_detection = (
        rule.get("detection")
        or rule.get("detection_approach")
        or rule.get("description")
    )

    if configured_detection:
        return str(configured_detection)

    return {
        "ORPHANED_ACCOUNT": "transaction_account_id_missing_from_accounts",
        "DUPLICATE_DEDUPED": "duplicate_transaction_id",
        "TYPE_MISMATCH": "amount_cast_from_string_or_invalid_numeric",
        "DATE_FORMAT": "mixed_supported_date_formats",
        "CURRENCY_VARIANT": "currency_not_standard_ZAR_before_normalisation",
        "NULL_REQUIRED": "required_primary_key_is_null",
    }.get(code, "reported")