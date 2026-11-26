# src/vuelos/silver/holidays.py
from pyspark.sql import functions as F

HOLIDAY_SCHEMA = ("ARRAY<STRUCT<date: STRING, localName: STRING, name: STRING, countryCode: STRING, "
                  "fixed: BOOLEAN, `global`: BOOLEAN, counties: ARRAY<STRING>, launchYear: INT, "
                  "types: ARRAY<STRING>>>")

def explode_holidays(raw):
    parsed = raw.select("country_code", F.explode(F.from_json("raw_json", HOLIDAY_SCHEMA)).alias("h"))
    return (parsed.select(F.to_date("h.date").alias("holiday_date"),
                          F.col("h.name").alias("holiday_name"),
                          F.col("h.localName").alias("local_name"),
                          F.col("h.`global`").alias("is_federal"),
                          "country_code")
                  .dropDuplicates(["holiday_date", "holiday_name"]))

def run(spark, p):
    years = list(range(int(p.start_date[:4]), int(p.end_date[:4]) + 1))
    raw = spark.table(f"{p.catalog}.bronze.holidays_raw").where(
        (F.col("http_status") == 200) & F.col("year").isin(years))
    (explode_holidays(raw).write.mode("overwrite").option("overwriteSchema", "true")
        .saveAsTable(f"{p.catalog}.silver.holidays"))