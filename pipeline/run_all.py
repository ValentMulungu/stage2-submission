"""Pipeline entry point for Nedbank DE Challenge."""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path

import yaml

from pipeline.ingest import run_ingestion
from pipeline.provision import run_provisioning
from pipeline.transform import run_transformation


def load_yaml(path: str) -> dict:
    with open(path, "r", encoding="utf-8") as handle:
        return yaml.safe_load(handle) or {}


def pick_existing_path(paths: list[str]) -> str:
    for path in paths:
        if Path(path).exists():
            return path
    raise FileNotFoundError(f"None of these paths exist: {paths}")


def get_rule(dq_rules: dict, issue_code: str) -> dict:
    if "dq_rules" in dq_rules:
        dq_rules = dq_rules["dq_rules"]

    return dq_rules.get(issue_code, {})


def main() -> None:
    start_time = time.time()
    run_timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    print("[1/3] Bronze ingestion starting...")
    run_ingestion()
    print("[1/3] Bronze ingestion completed.")

    print("[2/3] Silver transformation starting...")
    run_transformation()
    print("[2/3] Silver transformation completed.")

    print("[3/3] Gold provisioning starting...")
    run_provisioning()
    print("[3/3] Gold provisioning completed.")

    transform_metrics_path = "/data/output/transform_metrics_stage2.json"
    gold_metrics_path = "/data/output/gold_metrics_stage2.json"
    dq_rules_path = pick_existing_path(
        ["/data/config/dq_rules.yaml", "/app/config/dq_rules.yaml"]
    )

    transform_metrics = load_yaml(transform_metrics_path)
    gold_metrics = load_yaml(gold_metrics_path)
    dq_rules = load_yaml(dq_rules_path)

    source_counts = transform_metrics["source_record_counts"]
    dq_metrics = transform_metrics["dq_metrics"]
    gold_counts = gold_metrics["gold_layer_record_counts"]

    issue_map = [
        (
            "DUPLICATE_DEDUPED",
            "transactions_duplicate_deduped_count",
        ),
        (
            "ORPHANED_ACCOUNT",
            "transactions_orphaned_account_count",
        ),
        (
            "TYPE_MISMATCH",
            "transactions_type_mismatch_count",
        ),
        (
            "CURRENCY_VARIANT",
            "transactions_currency_variant_count",
        ),
        (
            "NULL_REQUIRED",
            "accounts_null_required_count",
        ),
    ]

    dq_issues = []

    for issue_code, metric_key in issue_map:
        count = int(dq_metrics.get(metric_key, 0))

        if count <= 0:
            continue

        rule = get_rule(dq_rules, issue_code)

        dq_issues.append(
            {
                "issue_code": issue_code,
                "records_affected": count,
                "handling_action": rule.get("handling_action", ""),
                "detection": (
                    rule.get("detection")
                    or rule.get("detection_approach")
                    or rule.get("description")
                    or ""
                ),
            }
        )

    date_count = (
        int(dq_metrics.get("customers_date_format_count", 0))
        + int(dq_metrics.get("accounts_date_format_count", 0))
        + int(dq_metrics.get("transactions_date_format_count", 0))
    )

    if date_count > 0:
        rule = get_rule(dq_rules, "DATE_FORMAT")

        dq_issues.append(
            {
                "issue_code": "DATE_FORMAT",
                "records_affected": date_count,
                "handling_action": rule.get("handling_action", ""),
                "detection": (
                    rule.get("detection")
                    or rule.get("detection_approach")
                    or rule.get("description")
                    or ""
                ),
            }
        )

    dq_report = {
        "$schema": "nedbank-de-challenge/dq-report/v1",
        "run_timestamp": run_timestamp,
        "stage": "2",
        "source_record_counts": {
            "accounts_raw": int(source_counts["accounts_raw"]),
            "transactions_raw": int(source_counts["transactions_raw"]),
            "customers_raw": int(source_counts["customers_raw"]),
        },
        "dq_issues": dq_issues,
        "gold_layer_record_counts": {
            "fact_transactions": int(gold_counts["fact_transactions"]),
            "dim_accounts": int(gold_counts["dim_accounts"]),
            "dim_customers": int(gold_counts["dim_customers"]),
        },
        "execution_duration_seconds": int(round(time.time() - start_time)),
    }

    Path("/data/output").mkdir(parents=True, exist_ok=True)

    with open("/data/output/dq_report.json", "w", encoding="utf-8") as handle:
        json.dump(dq_report, handle, indent=2)

    print("[DONE] dq_report.json written.")


if __name__ == "__main__":
    main()