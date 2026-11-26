from pyspark.sql import functions as F

def hourly_schema(variables):
    arrays = ", ".join(f"{v}: ARRAY<DOUBLE>" for v in variables)
    return f"utc_offset_seconds INT, timezone STRING, hourly STRUCT<time: ARRAY<STRING>, {arrays}>"

def explode_weather(raw, variables):
    """raw: filas de bronze.weather_raw. Devuelve una fila por aeropuerto y hora."""
    parsed = raw.select(F.col("iata_code").alias("airport_code"),
                        F.from_json("raw_json", hourly_schema(variables)).alias("j"))
    zipped = F.arrays_zip(*[F.col(f"j.hourly.{v}").alias(v) for v in ["time"] + list(variables)])
    ex = parsed.select("airport_code", F.col("j.timezone").alias("timezone"),
                       F.col("j.utc_offset_seconds").alias("utc_offset_seconds"),
                       F.explode(zipped).alias("h"))
    cols = [F.to_timestamp(F.col("h.time")).alias("observed_at_local")] + \
           [F.col(f"h.{v}").cast("double").alias(v) for v in variables]
    return (ex.select("airport_code", "timezone", "utc_offset_seconds", *cols)
              .withColumn("observed_date", F.to_date("observed_at_local")))

def run(spark, p):
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    raw = spark.table(f"{p.catalog}.bronze.weather_raw").where(
        (F.col("http_status") == 200) & (F.col("start_date") == p.start_date) & (F.col("end_date") == p.end_date))
    out = explode_weather(raw, p.conf["weather"]["variables"])
    (out.write.mode("overwrite")
        .option("replaceWhere", f"observed_date BETWEEN '{p.start_date}' AND '{p.end_date}'")
        .saveAsTable(f"{p.catalog}.silver.weather_hourly"))