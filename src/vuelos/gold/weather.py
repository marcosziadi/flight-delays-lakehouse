
from pyspark.sql import functions as F


def build_dim_weather(weather):
    """Construye la dimension clima con una fila por aeropuerto y hora."""

    precipitation = F.col("precipitation")
    wind = F.col("wind_speed_10m")

    dim_weather = (
        weather
        .where(
            F.col("airport_code").isNotNull()
            & (F.trim(F.col("airport_code")) != "")
            & F.col("observed_at_local").isNotNull()
        )
        .withColumn(
            "weather_key",
            F.concat(
                F.col("airport_code"),
                F.lit("|"),
                F.date_format(
                    "observed_at_local",
                    "yyyyMMddHHmmss"
                )
            )
        )
        .withColumn(
            "precipitation_category",
            F.when(
                precipitation.isNull()
                | F.isnan(precipitation)
                | (precipitation < 0),
                "unknown"
            )
            .when(precipitation == 0, "none")
            .when(precipitation < 2.5, "light")
            .when(precipitation < 7.5, "moderate")
            .otherwise("heavy")
        )
        .withColumn(
            "wind_category",
            F.when(
                wind.isNull()
                | F.isnan(wind)
                | (wind < 0),
                "unknown"
            )
            .when(wind < 20, "light")
            .when(wind < 40, "moderate")
            .otherwise("strong")
        )
        .select(
            "weather_key",
            "airport_code",
            "observed_at_local",
            "observed_date",
            "timezone",
            "utc_offset_seconds",
            "temperature_2m",
            "precipitation",
            "snowfall",
            "wind_speed_10m",
            "wind_gusts_10m",
            "cloud_cover",
            "precipitation_category",
            "wind_category"
        )
    )

    # Registro especial para vuelos sin clima disponible
    unknown = weather.sparkSession.range(1).select(
        F.lit("__UNKNOWN__").alias("weather_key"),
        F.lit("unknown").alias("precipitation_category"),
        F.lit("unknown").alias("wind_category")
    )

    return dim_weather.unionByName(
        unknown,
        allowMissingColumns=True
    )


def run(spark, p):
    """Lee el clima de Silver y publica la dimension en Gold."""

    spark.conf.set("spark.sql.session.timeZone", "UTC")

    weather = spark.table(
        f"{p.catalog}.silver.weather_hourly"
    )

    dim_weather = build_dim_weather(weather)

    (
        dim_weather.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(f"{p.catalog}.gold.dim_weather")
    )
