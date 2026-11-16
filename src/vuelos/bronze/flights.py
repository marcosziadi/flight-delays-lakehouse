from pyspark.sql import functions as F, types as T
from vuelos import audit

FLIGHT_COLS = ["YEAR", "MONTH", "DAY", "DAY_OF_WEEK", "AIRLINE", "FLIGHT_NUMBER", "TAIL_NUMBER",
    "ORIGIN_AIRPORT", "DESTINATION_AIRPORT", "SCHEDULED_DEPARTURE", "DEPARTURE_TIME", "DEPARTURE_DELAY",
    "TAXI_OUT", "WHEELS_OFF", "SCHEDULED_TIME", "ELAPSED_TIME", "AIR_TIME", "DISTANCE", "WHEELS_ON",
    "TAXI_IN", "SCHEDULED_ARRIVAL", "ARRIVAL_TIME", "ARRIVAL_DELAY", "DIVERTED", "CANCELLED",
    "CANCELLATION_REASON", "AIR_SYSTEM_DELAY", "SECURITY_DELAY", "AIRLINE_DELAY",
    "LATE_AIRCRAFT_DELAY", "WEATHER_DELAY"]

def run(spark, p):
    path = f"{p.raw_path}/flights/flights.csv"
    schema = T.StructType([T.StructField(c, T.StringType()) for c in FLIGHT_COLS]
                          + [T.StructField("_corrupt_record", T.StringType())])
    raw = (spark.read.schema(schema).option("header", "true").option("mode", "PERMISSIVE")
           .option("columnNameOfCorruptRecord", "_corrupt_record").csv(path)
           .select("*", F.col("_metadata.file_path").alias("_source_file"))
           .withColumn("_year_month", F.concat_ws("-", F.col("YEAR"), F.lpad(F.col("MONTH"), 2, "0")))
           .withColumn("_ingested_at", F.current_timestamp())
           .withColumn("_batch_id", F.lit(p.batch_id)))
    ym_a, ym_b = p.start_date[:7], p.end_date[:7]          # Bronze se ingesta por mes completo
    rng = raw.where((F.col("_year_month") >= ym_a) & (F.col("_year_month") <= ym_b))

    bad = rng.where(F.col("_corrupt_record").isNotNull()).select(F.col("_corrupt_record").alias("record"))
    good = rng.where(F.col("_corrupt_record").isNull()).drop("_corrupt_record")

    audit.write_rejects(spark, p.catalog, p.batch_id, "flights.csv", bad, "fila_csv_malformada")
    (good.write.mode("overwrite").partitionBy("_year_month")
         .option("replaceWhere", f"_year_month >= '{ym_a}' AND _year_month <= '{ym_b}'")
         .saveAsTable(f"{p.catalog}.bronze.flights_raw"))
    n = (spark.table(f"{p.catalog}.bronze.flights_raw")
              .where((F.col("_year_month") >= ym_a) & (F.col("_year_month") <= ym_b)).count())
    audit.log_event(spark, p.catalog, p.batch_id, "kaggle", "flights.csv", "OK", n,
                    f"rango {ym_a}..{ym_b}")