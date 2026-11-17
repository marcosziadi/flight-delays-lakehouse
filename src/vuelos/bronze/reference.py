from pyspark.sql import functions as F
from vuelos import audit

def _ingest(spark, p, name):
    path = f"{p.raw_path}/reference/{name}.csv"
    df = (spark.read.option("header", "true").option("inferSchema", "false").csv(path)
          .select("*", F.col("_metadata.file_path").alias("_source_file"))
          .withColumn("_ingested_at", F.current_timestamp())
          .withColumn("_batch_id", F.lit(p.batch_id)))
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{p.catalog}.bronze.{name}_raw")
    n = spark.table(f"{p.catalog}.bronze.{name}_raw").count()
    audit.log_event(spark, p.catalog, p.batch_id, "kaggle", f"{name}.csv", "OK", n)

def run(spark, p):
    for name in ("airlines", "airports"):
        _ingest(spark, p, name)