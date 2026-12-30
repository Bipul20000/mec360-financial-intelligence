"""Spark-based normalization of typed source records into Silver Parquet."""

from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq

from mec360.models import Snapshot
from mec360.observability import Evidence
from mec360.reconcile import QualityError

KEYS = {
    "orders": "order_id",
    "obligations": "obligation_id",
    "invoices": "invoice_id",
    "ledger": "posting_id",
}


def read_silver(directory: Path) -> Snapshot:
    return Snapshot.model_validate(
        {source: pq.read_table(directory / source).to_pylist() for source in KEYS}
    )


def transform_silver(raw: Path, destination: Path, *, evidence: Evidence | None = None) -> Snapshot:
    original = Snapshot.model_validate_json(raw.read_bytes())
    if not destination.exists():
        from pyspark.sql import SparkSession
        from pyspark.sql import functions as F

        destination.parent.mkdir(parents=True, exist_ok=True)
        spark = (
            SparkSession.builder.master("local[2]")
            .appName("MEC360 Silver")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        try:
            if evidence:
                evidence.emit(
                    "silver",
                    "spark_application",
                    "OBSERVED",
                    details={"spark_application_id": spark.sparkContext.applicationId},
                )
            # Explicit schemas preserve strings, integer paise, nullable IRN and booleans.
            schemas = {
                "orders": "order_id STRING, status STRING",
                "obligations": "obligation_id STRING, order_id STRING, kind STRING, "
                "expected_paise LONG, currency STRING, irn_required BOOLEAN",
                "invoices": "invoice_id STRING, obligation_id STRING, amount_paise LONG, "
                "currency STRING, irn STRING",
                "ledger": "posting_id STRING, obligation_id STRING, invoice_id STRING, "
                "amount_paise LONG, currency STRING",
            }
            # DDL struct fields use name:type syntax in Spark.
            schema = ", ".join(
                f"{name} ARRAY<STRUCT<"
                + ", ".join(field.replace(" ", ":", 1) for field in fields.split(", "))
                + ">>"
                for name, fields in schemas.items()
            )
            frame = (
                spark.read.schema(schema)
                .option("multiLine", True)
                .option("mode", "FAILFAST")
                .json(str(raw))
            )
            with TemporaryDirectory(dir=destination.parent) as temporary:
                stage = Path(temporary) / "silver"
                for source, key in KEYS.items():
                    normalized = frame.select(F.explode(F.col(source)).alias("row")).select("row.*")
                    normalized.orderBy(key).coalesce(1).write.mode("error").parquet(
                        str(stage / source)
                    )
                _verify(original, read_silver(stage))
                stage.rename(destination)
        finally:
            spark.stop()
    elif evidence:
        evidence.emit("silver", "reuse_immutable_artifact", "OBSERVED")
    silver = read_silver(destination)
    _verify(original, silver)
    return silver


def _verify(original: Snapshot, silver: Snapshot) -> None:
    for source, key in KEYS.items():
        before = sorted(getattr(original, source), key=lambda item: getattr(item, key))
        after = sorted(getattr(silver, source), key=lambda item: getattr(item, key))
        if before != after:
            raise QualityError(f"Silver transformation lost or changed records in {source}")
