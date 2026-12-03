
from pyspark.sql import functions as F


DIMENSIONS = [
    ("dim_date", "date_key"),
    ("dim_airline", "airline_key"),
    ("dim_airport", "airport_key"),
    ("dim_weather", "weather_key"),
]


def run(spark, p):
    """Ejecuta los controles de calidad del modelo estrella Gold A."""

    spark.conf.set("spark.sql.session.timeZone", "UTC")

    c = p.catalog
    a, b = p.start_date, p.end_date
    rows = []

    def add(name, table, severity, total, failed):
        total = int(total or 0)
        failed = int(failed or 0)

        rows.append((
            p.batch_id,
            name,
            table,
            severity,
            total,
            failed,
            failed == 0,
            a,
            b
        ))

    # 1. Controles de las dimensiones
    for table, key in DIMENSIONS:
        extra = ""

        if table in ("dim_airport", "dim_weather"):
            extra += f"""
                , COUNT_IF({key} = '__UNKNOWN__') AS unknown_rows
            """

        if table == "dim_weather":
            extra += """
                , COUNT_IF(
                    weather_key <> '__UNKNOWN__'
                    AND (
                        precipitation_category IS NULL
                        OR precipitation_category = 'unknown'
                        OR wind_category IS NULL
                        OR wind_category = 'unknown'
                    )
                ) AS unknown_categories
            """

        r = spark.sql(f"""
            SELECT
                COUNT(*) AS total,
                COUNT({key}) - COUNT(DISTINCT {key}) AS duplicates,
                COUNT_IF({key} IS NULL) AS null_keys
                {extra}
            FROM {c}.gold.{table}
        """).first()

        add(f"{table}_no_vacia", table, "critical",
            r["total"], int(r["total"] == 0))

        add(f"{table}_pk_unica", table, "critical",
            r["total"], r["duplicates"])

        add(f"{table}_pk_no_nula", table, "critical",
            r["total"], r["null_keys"])

        if table in ("dim_airport", "dim_weather"):
            add(f"{table}_unknown_unico", table, "critical",
                r["total"], abs(r["unknown_rows"] - 1))

        if table == "dim_weather":
            add("clima_categorias_desconocidas", table, "warning",
                r["total"] - r["unknown_rows"],
                r["unknown_categories"])

    # 2. Controles de fact_flights e integridad referencial
    r = spark.sql(f"""
        SELECT
            COUNT(*) AS total,
            COUNT(f.flight_id)
                - COUNT(DISTINCT f.flight_id) AS duplicates,

            COUNT_IF(f.flight_id IS NULL) AS null_ids,

            COUNT_IF(
                f.date_key IS NULL
                OR f.airline_key IS NULL
                OR f.origin_airport_key IS NULL
                OR f.destination_airport_key IS NULL
                OR f.weather_key IS NULL
            ) AS null_fks,

            COUNT_IF(d.date_key IS NULL) AS missing_date,
            COUNT_IF(al.airline_key IS NULL) AS missing_airline,
            COUNT_IF(o.airport_key IS NULL) AS missing_origin,
            COUNT_IF(de.airport_key IS NULL) AS missing_destination,
            COUNT_IF(w.weather_key IS NULL) AS missing_weather,

            COUNT_IF(
                NOT (f.flight_count <=> 1)
            ) AS invalid_flight_count,

            COUNT_IF(
                NOT (
                    f.is_arrival_delayed_15 <=>
                    CASE
                        WHEN f.is_cancelled = false
                         AND f.is_diverted = false
                         AND f.arrival_delay_min IS NOT NULL
                        THEN f.arrival_delay_min >= 15
                        ELSE CAST(NULL AS BOOLEAN)
                    END
                )
            ) AS invalid_delay_flag,

            COUNT_IF(
                f.weather_key = '__UNKNOWN__'
            ) AS unknown_weather

        FROM {c}.gold.fact_flights f

        LEFT JOIN (
            SELECT DISTINCT date_key
            FROM {c}.gold.dim_date
        ) d ON f.date_key = d.date_key

        LEFT JOIN (
            SELECT DISTINCT airline_key
            FROM {c}.gold.dim_airline
        ) al ON f.airline_key = al.airline_key

        LEFT JOIN (
            SELECT DISTINCT airport_key
            FROM {c}.gold.dim_airport
        ) o ON f.origin_airport_key = o.airport_key

        LEFT JOIN (
            SELECT DISTINCT airport_key
            FROM {c}.gold.dim_airport
        ) de ON f.destination_airport_key = de.airport_key

        LEFT JOIN (
            SELECT DISTINCT weather_key
            FROM {c}.gold.dim_weather
        ) w ON f.weather_key = w.weather_key

        WHERE f.flight_date BETWEEN '{a}' AND '{b}'
    """).first()

    total = r["total"]

    add("vuelos_no_vacio", "fact_flights", "critical",
        total, int(total == 0))

    fact_checks = [
        ("vuelos_pk_unica", "duplicates"),
        ("vuelos_pk_no_nula", "null_ids"),
        ("vuelos_fk_no_nulas", "null_fks"),
        ("vuelos_fecha_en_dim", "missing_date"),
        ("vuelos_aerolinea_en_dim", "missing_airline"),
        ("vuelos_origen_en_dim", "missing_origin"),
        ("vuelos_destino_en_dim", "missing_destination"),
        ("vuelos_clima_en_dim", "missing_weather"),
        ("vuelos_conteo_valido", "invalid_flight_count"),
        ("vuelos_indicador_puntualidad", "invalid_delay_flag"),
    ]

    for name, column in fact_checks:
        add(name, "fact_flights", "critical", total, r[column])

    add("vuelos_sin_clima", "fact_flights", "warning",
        total, r["unknown_weather"])

    # 3. Conciliacion entre Silver y Gold
    r = spark.sql(f"""
        WITH s AS (
            SELECT flight_id, is_cancelled, is_diverted
            FROM {c}.silver.flights
            WHERE flight_date BETWEEN '{a}' AND '{b}'
        ),
        g AS (
            SELECT flight_id, is_cancelled, is_diverted
            FROM {c}.gold.fact_flights
            WHERE flight_date BETWEEN '{a}' AND '{b}'
        )
        SELECT
            COUNT(*) AS total,

            COUNT_IF(
                s.flight_id IS NOT NULL
                AND g.flight_id IS NULL
            ) AS missing_flights,

            COUNT_IF(
                s.flight_id IS NULL
                AND g.flight_id IS NOT NULL
            ) AS extra_flights,

            COUNT_IF(
                s.flight_id IS NOT NULL
                AND g.flight_id IS NOT NULL
                AND NOT (s.is_cancelled <=> g.is_cancelled)
            ) AS cancellation_mismatch,

            COUNT_IF(
                s.flight_id IS NOT NULL
                AND g.flight_id IS NOT NULL
                AND NOT (s.is_diverted <=> g.is_diverted)
            ) AS diversion_mismatch

        FROM s
        FULL OUTER JOIN g ON s.flight_id = g.flight_id
    """).first()

    reconciliation_checks = [
        ("vuelos_no_perdidos", "missing_flights"),
        ("vuelos_no_agregados", "extra_flights"),
        ("vuelos_cancelaciones_conservadas", "cancellation_mismatch"),
        ("vuelos_desvios_conservados", "diversion_mismatch"),
    ]

    for name, column in reconciliation_checks:
        add(name, "fact_flights", "critical",
            r["total"], r[column])

    # 4. Almacenamiento de los resultados de calidad
    schema = (
        "batch_id string, check_name string, table_name string, "
        "severity string, total_rows long, failed_rows long, "
        "passed boolean, start_date string, end_date string"
    )

    res = (
        spark.createDataFrame(rows, schema)
        .withColumn("checked_at", F.current_timestamp())
    )

    (
        res.write
        .format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"batch_id = '{p.batch_id}'")
        .saveAsTable(f"{c}.gold.dq_results")
    )

    res.show(n=len(rows), truncate=False)

    # 5. Evaluacion de los controles criticos
    critical = [
        r for r in rows
        if r[3] == "critical" and not r[6]
    ]

    if critical:
        raise RuntimeError(
            f"Controles criticos fallidos: {[r[1] for r in critical]}"
        )
