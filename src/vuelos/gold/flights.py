
from pyspark.sql import functions as F


def build_fact_flights(flights, dim_weather):
    """Construye la tabla de hechos con una fila por vuelo programado."""

    # 1. Generacion de claves dimensionales
    fact = (
        flights
        .withColumn(
            "date_key",
            F.date_format("flight_date", "yyyyMMdd").cast("int")
        )
        .withColumn(
            "airline_key",
            F.col("airline_code")
        )
        .withColumn(
            "origin_airport_key",
            F.when(
                F.col("origin_airport").isNull()
                | (F.trim(F.col("origin_airport")) == ""),
                "__UNKNOWN__"
            ).otherwise(F.col("origin_airport"))
        )
        .withColumn(
            "destination_airport_key",
            F.when(
                F.col("destination_airport").isNull()
                | (F.trim(F.col("destination_airport")) == ""),
                "__UNKNOWN__"
            ).otherwise(F.col("destination_airport"))
        )
    )

    # 2. Generacion de la clave climatica candidata
    fact = fact.withColumn(
        "_weather_candidate",
        F.concat(
            F.col("origin_airport_key"),
            F.lit("|"),
            F.date_format(
                F.date_trunc("hour", "scheduled_departure_local"),
                "yyyyMMddHHmmss"
            )
        )
    )

    # 3. Vinculacion con la dimension clima
    weather_keys = (
        dim_weather
        .where(F.col("weather_key") != "__UNKNOWN__")
        .select("weather_key")
    )

    fact = (
        fact.join(
            weather_keys,
            fact["_weather_candidate"] == weather_keys["weather_key"],
            how="left"
        )
        .withColumn(
            "weather_key",
            F.coalesce(F.col("weather_key"), F.lit("__UNKNOWN__"))
        )
    )

    # 4. Medidas e indicadores de puntualidad
    fact = (
        fact
        .withColumn("flight_count", F.lit(1))
        .withColumn(
            "is_arrival_delayed_15",
            F.when(
                (F.col("is_cancelled") == False)
                & (F.col("is_diverted") == False)
                & F.col("arrival_delay_min").isNotNull(),
                F.col("arrival_delay_min") >= 15
            ).otherwise(F.lit(None).cast("boolean"))
        )
    )

    # 5. Seleccion de las columnas finales
    return fact.select(
        "flight_id",
        "date_key",
        "airline_key",
        "origin_airport_key",
        "destination_airport_key",
        "weather_key",
        "flight_date",
        "flight_number",
        "tail_number",
        "scheduled_departure_local",
        "scheduled_departure_min",
        "scheduled_arrival_min",
        "flight_count",
        "distance_miles",
        "scheduled_time_min",
        "air_time_min",
        "taxi_out_min",
        "departure_delay_min",
        "arrival_delay_min",
        "is_cancelled",
        "is_diverted",
        "is_arrival_delayed_15",
        "cancellation_reason",
        "air_system_delay_min",
        "security_delay_min",
        "airline_delay_min",
        "late_aircraft_delay_min",
        "weather_delay_min",
        "_batch_id",
        "_source_file",
        "_ingested_at"
    )


def run(spark, p):
    """Lee Silver y Gold y publica la tabla de hechos."""

    spark.conf.set("spark.sql.session.timeZone", "UTC")

    a, b = p.start_date, p.end_date

    flights = (
        spark.table(f"{p.catalog}.silver.flights")
        .where(F.col("flight_date").between(a, b))
    )

    dim_weather = spark.table(
        f"{p.catalog}.gold.dim_weather"
    )

    fact_flights = build_fact_flights(flights, dim_weather)

    (
        fact_flights.write
        .format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"flight_date BETWEEN '{a}' AND '{b}'")
        .saveAsTable(f"{p.catalog}.gold.fact_flights")
    )
