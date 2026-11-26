from pyspark.sql import functions as F
from vuelos.utils.timeparse import hhmm_to_minutes

def _i(name):
    return F.col(name).cast("int")

def transform_flights(raw):
    """Función pura: recibe el DataFrame de Bronze y devuelve el de Silver (se prueba sin tablas)."""
    c = F.col
    flight_date = F.to_date(F.concat_ws("-", c("YEAR"), F.lpad(c("MONTH"), 2, "0"), F.lpad(c("DAY"), 2, "0")))
    df = raw.select(
        flight_date.alias("flight_date"),
        _i("DAY_OF_WEEK").alias("day_of_week"),
        F.upper(F.trim(c("AIRLINE"))).alias("airline_code"),
        _i("FLIGHT_NUMBER").alias("flight_number"),
        F.trim(c("TAIL_NUMBER")).alias("tail_number"),
        F.upper(F.trim(c("ORIGIN_AIRPORT"))).alias("origin_airport"),
        F.upper(F.trim(c("DESTINATION_AIRPORT"))).alias("destination_airport"),
        hhmm_to_minutes(c("SCHEDULED_DEPARTURE")).alias("scheduled_departure_min"),
        hhmm_to_minutes(c("SCHEDULED_ARRIVAL")).alias("scheduled_arrival_min"),
        _i("SCHEDULED_TIME").alias("scheduled_time_min"),
        _i("DISTANCE").alias("distance_miles"),
        _i("DEPARTURE_DELAY").alias("departure_delay_min"),
        _i("ARRIVAL_DELAY").alias("arrival_delay_min"),
        _i("TAXI_OUT").alias("taxi_out_min"),
        _i("AIR_TIME").alias("air_time_min"),
        (c("CANCELLED") == "1").alias("is_cancelled"),
        (c("DIVERTED") == "1").alias("is_diverted"),
        c("CANCELLATION_REASON").alias("cancellation_reason"),
        _i("AIR_SYSTEM_DELAY").alias("air_system_delay_min"),
        _i("SECURITY_DELAY").alias("security_delay_min"),
        _i("AIRLINE_DELAY").alias("airline_delay_min"),
        _i("LATE_AIRCRAFT_DELAY").alias("late_aircraft_delay_min"),
        _i("WEATHER_DELAY").alias("weather_delay_min"),
        c("_batch_id"), c("_source_file"), c("_ingested_at"),
    )
    return (df
        .withColumn("scheduled_departure_local", F.expr(
            "CAST(flight_date AS TIMESTAMP) + make_interval(0,0,0,0,0,scheduled_departure_min,0)"))
        .withColumn("origin_is_iata", F.col("origin_airport").rlike("^[A-Z]{3}$"))
        .withColumn("destination_is_iata", F.col("destination_airport").rlike("^[A-Z]{3}$"))
        .withColumn("flight_id", F.xxhash64("flight_date", "airline_code", "flight_number",
                                            "origin_airport", "destination_airport", "scheduled_departure_min")))

def run(spark, p):
    spark.conf.set("spark.sql.session.timeZone", "UTC")   # "hora local" = hora de pared, sin conversión
    a, b = p.start_date, p.end_date
    raw = spark.table(f"{p.catalog}.bronze.flights_raw").where(
        F.col("_year_month").between(a[:7], b[:7]))
    out = transform_flights(raw).where(F.col("flight_date").between(a, b))
    (out.write.mode("overwrite").option("replaceWhere", f"flight_date BETWEEN '{a}' AND '{b}'")
        .saveAsTable(f"{p.catalog}.silver.flights"))