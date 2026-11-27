
from datetime import date

from pyspark.sql import functions as F


def build_dim_date(spark, holidays, start_date, end_date, country_code="US"):
    """Construye la dimension fecha con una fila por dia calendario."""

    start = date.fromisoformat(start_date)
    end = date.fromisoformat(end_date)

    if start > end:
        raise ValueError("start_date no puede ser posterior a end_date")

    num_days = (end - start).days + 1

    # Generacion del calendario
    calendar = spark.range(num_days).select(
        F.date_add(
            F.lit(start),
            F.col("id").cast("int")
        ).alias("date")
    )

    # Atributos temporales
    calendar = (
        calendar
        .withColumn(
            "date_key",
            F.date_format("date", "yyyyMMdd").cast("int")
        )
        .withColumn("year", F.year("date"))
        .withColumn("quarter", F.quarter("date"))
        .withColumn("month", F.month("date"))
        .withColumn("month_name", F.date_format("date", "MMMM"))
        .withColumn("day", F.dayofmonth("date"))
        .withColumn(
            "day_of_week",
            F.pmod(F.dayofweek("date") + 5, F.lit(7)) + 1
        )
        .withColumn("day_name", F.date_format("date", "EEEE"))
        .withColumn("is_weekend", F.col("day_of_week").isin(6, 7))
    )

    # Feriados federales del pais seleccionado
    federal_holidays = (
        holidays
        .where(
            (F.col("country_code") == country_code)
            & (F.col("is_federal") == True)
        )
        .groupBy("holiday_date")
        .agg(
            F.concat_ws(
                " | ",
                F.sort_array(F.collect_set("holiday_name"))
            ).alias("holiday_name")
        )
        .withColumn("is_holiday", F.lit(True))
    )

    # Integracion del calendario con los feriados
    result = (
        calendar
        .join(
            federal_holidays,
            calendar["date"] == federal_holidays["holiday_date"],
            "left"
        )
        .withColumn(
            "is_holiday",
            F.coalesce(F.col("is_holiday"), F.lit(False))
        )
    )

    return result.select(
        "date_key",
        "date",
        "year",
        "quarter",
        "month",
        "month_name",
        "day",
        "day_of_week",
        "day_name",
        "is_weekend",
        "is_holiday",
        "holiday_name"
    )


def run_date(spark, p):
    """Lee Silver y publica la dimension fecha en Gold."""

    holidays = spark.table(f"{p.catalog}.silver.holidays")

    dim_date = build_dim_date(
        spark,
        holidays,
        p.start_date,
        p.end_date,
        p.conf["holidays"]["country"]
    )

    (
        dim_date.write
        .format("delta")
        .mode("overwrite")
        .option(
            "replaceWhere",
            f"date BETWEEN '{p.start_date}' AND '{p.end_date}'"
        )
        .saveAsTable(f"{p.catalog}.gold.dim_date")
    )



def build_dim_airline(airlines):
    """Construye la dimension aerolinea con una fila por aerolinea."""

    return airlines.select(
        F.col("airline_code").alias("airline_key"),
        F.col("airline_name")
    )


def run_airline(spark, p):
    """Lee Silver y publica la dimension aerolinea en Gold."""

    airlines = spark.table(f"{p.catalog}.silver.airlines")

    dim_airline = build_dim_airline(airlines)

    (
        dim_airline.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(f"{p.catalog}.gold.dim_airline")
    )
