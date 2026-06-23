"""[ACME-CERTIFIED-MODULE] Pipeline utilities for Acme Data Factory."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def acme_enrich_metadata(df: DataFrame, pipeline_name: str) -> DataFrame:
    """[ACME-FUNC] Adds Acme standard metadata columns to any DataFrame."""
    return (
        df
        .withColumn("acme_lineage_id", F.expr("uuid()"))
        .withColumn("acme_processed_by", F.lit("AcmeDataFactory"))
        .withColumn("acme_pipeline_name", F.lit(pipeline_name))
        .withColumn("acme_processed_at", F.current_timestamp())
    )


def acme_filter_rescued(df: DataFrame) -> DataFrame:
    """[ACME-FUNC] ACME-RULE-001: Reject malformed records from bronze."""
    # ACME-RULE-001: Reject malformed records
    return df.filter(F.col("_rescued_data").isNull())


def acme_write_silver(df: DataFrame, entity_name: str, domain: str, catalog: str, schema: str) -> str:
    """[ACME-FUNC] Writes to silver layer following Acme naming: acme_silver_{domain}_{entity}_tbl."""
    table_name = f"{catalog}.{schema}.acme_silver_{domain}_{entity_name}_tbl"
    # [ACME-WRITE-OP]
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name)
    )
    print(f"[ACME-PIPELINE-COMPLETE] Written to: {table_name}")
    return table_name