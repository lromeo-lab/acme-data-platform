"""[ACME-CERTIFIED-MODULE] Data Quality utilities for Acme Quality Gates."""

from datetime import datetime
from pyspark.sql import DataFrame


def acme_validate_nulls(df: DataFrame, entity_name: str, columns: list) -> dict:
    """[ACME-DQ-FUNC] Validates no nulls in critical columns for an entity."""
    details = {}
    for col in columns:
        null_count = df.filter(f"`{col}` IS NULL").count()
        details[col] = {
            "acme_gate_status": "ACME_PASS" if null_count == 0 else "ACME_FAIL",
            "null_count": null_count
        }

    overall = "ACME_PASS" if all(
        r["acme_gate_status"] == "ACME_PASS" for r in details.values()
    ) else "ACME_FAIL"

    severity = "ACME_CRITICAL" if overall == "ACME_FAIL" else "ACME_INFO"
    ts = datetime.now().isoformat()
    print(f">>> ACME DQ GATE | {entity_name} | {overall} | {ts} <<<")

    return {
        "acme_gate_entity": entity_name,
        "acme_gate_status": overall,
        "acme_gate_ts": ts,
        "acme_gate_severity": severity,
        "details": details
    }


def acme_validate_freshness(spark, table_name: str, max_hours: int = 24) -> dict:
    """[ACME-DQ-FUNC] Validates data freshness against Acme SLA thresholds."""
    from pyspark.sql import functions as F

    latest = spark.table(table_name).select(F.max("acme_processed_at")).collect()[0][0]
    hours_old = (datetime.now() - latest).total_seconds() / 3600

    status = "ACME_PASS" if hours_old <= max_hours else "ACME_FAIL"
    if hours_old > max_hours * 2:
        severity = "ACME_CRITICAL"
    elif hours_old > max_hours:
        severity = "ACME_WARNING"
    else:
        severity = "ACME_INFO"

    ts = datetime.now().isoformat()
    print(f">>> ACME DQ GATE | {table_name} | {status} | {ts} <<<")

    return {
        "acme_gate_entity": table_name,
        "acme_gate_status": status,
        "acme_gate_ts": ts,
        "acme_gate_severity": severity,
        "hours_old": round(hours_old, 1)
    }