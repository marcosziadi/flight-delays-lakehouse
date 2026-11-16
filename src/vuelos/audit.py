from datetime import datetime, timezone

def log_event(spark, catalog, batch_id, source, object_name, status, rows=None, message=None):
    """Una fila en bronze.ingestion_log. status: OK | FAILED | SKIPPED."""
    schema = ("batch_id string, source string, object_name string, status string, "
              "rows long, message string, logged_at timestamp")
    row = (batch_id, source, object_name, status, rows, message, datetime.now(timezone.utc))
    (spark.createDataFrame([row], schema).write.mode("append")
          .saveAsTable(f"{catalog}.bronze.ingestion_log"))

def write_rejects(spark, catalog, batch_id, source, df, reason):
    """df debe tener una columna 'record' con la fila cruda. Reemplaza lo del mismo lote."""
    from pyspark.sql import functions as F
    out = (df.select(F.col("record"))
             .withColumn("_batch_id", F.lit(batch_id)).withColumn("source", F.lit(source))
             .withColumn("reason", F.lit(reason)).withColumn("_ingested_at", F.current_timestamp()))
    (out.write.mode("overwrite").option("replaceWhere", f"_batch_id = '{batch_id}' AND source = '{source}'")
        .saveAsTable(f"{catalog}.bronze.rejected_records"))