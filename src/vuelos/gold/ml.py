import datetime as dt

from pyspark.sql import functions as F, Window

WEATHER_COLS = ["temperature_2m", "precipitation", "snowfall",
                "wind_speed_10m", "wind_gusts_10m", "cloud_cover"]

HISTORY_KEYS = {
    "origin": ["origin_airport"],
    "airline": ["airline_code"],
    "route": ["origin_airport", "destination_airport"],
}

# Columnas de F1 que describen la operacion real, el estado final o las causas.
LEAKY_COLUMNS = [
    "departure_delay_min", "arrival_delay_min", "taxi_out_min", "air_time_min",
    "is_cancelled", "is_diverted", "cancellation_reason",
    "air_system_delay_min", "security_delay_min", "airline_delay_min",
    "late_aircraft_delay_min", "weather_delay_min",
]


def completed_flights(flights):
    """Vuelos completados con retraso de llegada conocido."""
    return flights.where(
        ~F.col("is_cancelled")
        & ~F.col("is_diverted")
        & F.col("arrival_delay_min").isNotNull()
    )


def add_history_features(flights, window_days):
    """Tasa de atraso y cantidad de vuelos de los `window_days` dias ANTERIORES.

    La ventana termina el dia previo (-1), por lo que nunca usa informacion
    del dia del vuelo ni posterior.
    """
    out = flights
    for name, keys in HISTORY_KEYS.items():
        daily = (
            flights.groupBy(*keys, "flight_date")
            .agg(F.count("*").alias("_n"),
                 F.sum("target_arrival_delayed_15").alias("_d"))
            .withColumn("_day", F.datediff("flight_date", F.lit("1970-01-01").cast("date")))
        )
        w = Window.partitionBy(*keys).orderBy("_day").rangeBetween(-window_days, -1)
        daily = (
            daily.withColumn("_nw", F.sum("_n").over(w))
            .withColumn("_dw", F.sum("_d").over(w))
            .select(
                *keys, "flight_date",
                F.col("_nw").alias(f"{name}_flights_{window_days}d"),
                (F.col("_dw") / F.col("_nw")).alias(f"{name}_delay_rate_{window_days}d"),
            )
        )
        out = out.join(daily, keys + ["flight_date"], "left")
    return out


def build_training(flights, weather, holidays, ml_conf, country, start_date, end_date):
    """Una fila por vuelo completado con clima en el origen."""
    window_days = ml_conf["history_window_days"]
    threshold = ml_conf["delay_threshold_min"]

    base = (
        completed_flights(flights)
        .withColumn("target_arrival_delayed_15",
                    (F.col("arrival_delay_min") >= threshold).cast("int"))
    )
    base = add_history_features(base, window_days)
    base = base.where(F.col("flight_date").between(start_date, end_date))

    # Clima en el origen en la hora de la salida programada (pronostico perfecto).
    wx = weather.select(
        F.col("airport_code").alias("origin_airport"),
        F.col("observed_at_local").alias("_hour"),
        *WEATHER_COLS,
    )
    base = (
        base.withColumn("_hour", F.date_trunc("hour", "scheduled_departure_local"))
        .join(wx, ["origin_airport", "_hour"], "inner")
    )

    # Feriados federales (calendario conocido de antemano).
    hol = (
        holidays.where((F.col("country_code") == country) & F.col("is_federal"))
        .select(F.col("holiday_date").alias("flight_date"), F.lit(True).alias("is_holiday"))
        .distinct()
    )
    base = (
        base.join(F.broadcast(hol), "flight_date", "left")
        .withColumn("is_holiday", F.coalesce(F.col("is_holiday"), F.lit(False)))
    )

    split = (
        F.when(F.col("flight_date") <= F.lit(ml_conf["train_end"]), "train")
        .when(F.col("flight_date") <= F.lit(ml_conf["valid_end"]), "validation")
        .otherwise("test")
    )

    history_cols = [f"{n}_{m}_{window_days}d" for n in HISTORY_KEYS
                    for m in ("flights", "delay_rate")]
    return base.select(
        "flight_id",
        "flight_date",
        split.alias("split"),
        "target_arrival_delayed_15",
        F.month("flight_date").alias("month"),
        "day_of_week",
        F.col("day_of_week").isin(6, 7).alias("is_weekend"),
        "is_holiday",
        F.hour("scheduled_departure_local").alias("departure_hour"),
        "airline_code",
        "origin_airport",
        "destination_airport",
        "distance_miles",
        "scheduled_time_min",
        "scheduled_departure_min",
        "scheduled_arrival_min",
        *WEATHER_COLS,
        *history_cols,
    )


def row_accounting(flights_in_range, final_rows):
    """Cuantas filas entran, cuantas se excluyen y por que (cascada)."""
    c, d, a = F.col("is_cancelled"), F.col("is_diverted"), F.col("arrival_delay_min")
    r = flights_in_range.agg(
        F.count("*").alias("total"),
        F.sum(c.cast("int")).alias("cancelled"),
        F.sum((~c & d).cast("int")).alias("diverted"),
        F.sum((~c & ~d & a.isNull()).cast("int")).alias("no_arrival_delay"),
    ).first()
    total, cancelled = int(r["total"]), int(r["cancelled"] or 0)
    diverted, no_delay = int(r["diverted"] or 0), int(r["no_arrival_delay"] or 0)
    completed = total - cancelled - diverted - no_delay
    return [
        (1, "vuelos programados en Silver", total, "entran"),
        (2, "excluidos: cancelados", cancelled, "estado final desconocido antes de la salida"),
        (3, "excluidos: desviados", diverted, "sin llegada comparable"),
        (4, "excluidos: sin retraso de llegada", no_delay, "objetivo no definido"),
        (5, "excluidos: sin clima en el origen", completed - final_rows, "origen fuera de los 50 aeropuertos o sin observacion"),
        (6, "filas en ml_flight_delay_training", final_rows, "resultado"),
    ]


def run(spark, p):
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    a, b = p.start_date, p.end_date
    ml = p.conf["ml"]
    lookback = (dt.date.fromisoformat(a) - dt.timedelta(days=ml["history_window_days"])).isoformat()

    flights = spark.table(f"{p.catalog}.silver.flights").where(
        F.col("flight_date").between(lookback, b))
    weather = spark.table(f"{p.catalog}.silver.weather_hourly")
    holidays = spark.table(f"{p.catalog}.silver.holidays")

    train = build_training(flights, weather, holidays, ml,
                           p.conf["holidays"]["country"], a, b)
    (train.write.format("delta").mode("overwrite")
        .option("replaceWhere", f"flight_date BETWEEN '{a}' AND '{b}'")
        .saveAsTable(f"{p.catalog}.gold.ml_flight_delay_training"))

    final_rows = (spark.table(f"{p.catalog}.gold.ml_flight_delay_training")
                  .where(F.col("flight_date").between(a, b)).count())
    steps = row_accounting(flights.where(F.col("flight_date").between(a, b)), final_rows)
    acc = spark.createDataFrame(
        [(p.batch_id, a, b, *s) for s in steps],
        "batch_id string, start_date string, end_date string, "
        "step_order int, step string, `rows` long, note string",
    )
    (acc.write.format("delta").mode("overwrite")
        .option("replaceWhere", f"start_date = '{a}' AND end_date = '{b}'")
        .saveAsTable(f"{p.catalog}.gold.ml_row_accounting"))