from pyspark.sql import functions as F

def run(spark, p):
    airlines = (spark.table(f"{p.catalog}.bronze.airlines_raw")
        .select(F.upper(F.trim("IATA_CODE")).alias("airline_code"), F.trim("AIRLINE").alias("airline_name"))
        .dropDuplicates(["airline_code"]))
    airports = (spark.table(f"{p.catalog}.bronze.airports_raw")
        .select(F.upper(F.trim("IATA_CODE")).alias("airport_code"), F.trim("AIRPORT").alias("airport_name"),
                F.trim("CITY").alias("city"), F.trim("STATE").alias("state"), F.trim("COUNTRY").alias("country"),
                F.col("LATITUDE").cast("double").alias("latitude"), F.col("LONGITUDE").cast("double").alias("longitude"))
        .withColumn("has_coordinates", F.col("latitude").isNotNull() & F.col("longitude").isNotNull())
        .dropDuplicates(["airport_code"]))
    airlines.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{p.catalog}.silver.airlines")
    airports.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{p.catalog}.silver.airports")