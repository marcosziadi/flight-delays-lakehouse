from pyspark.sql import functions as F

TABLE = "ml_flight_delay_training"


def run(spark, p):
    """Controles de calidad de Gold B; se suman a gold.dq_results."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    c, a, b = p.catalog, p.start_date, p.end_date
    ml = p.conf["ml"]
    thr = ml["delay_threshold_min"]
    rows = []

    def add(name, severity, total, failed):
        total, failed = int(total or 0), int(failed or 0)
        rows.append((p.batch_id, name, TABLE, severity, total, failed,
                     failed == 0, a, b))

    rates = ["origin", "airline", "route"]
    bad_rate = " OR ".join(
        f"m.{n}_delay_rate_30d < 0 OR m.{n}_delay_rate_30d > 1" for n in rates)

    r = spark.sql(f"""
        SELECT
            COUNT(*) AS total,
            COUNT(m.flight_id) - COUNT(DISTINCT m.flight_id) AS duplicates,
            COUNT_IF(m.target_arrival_delayed_15 IS NULL
                     OR m.target_arrival_delayed_15 NOT IN (0, 1)) AS bad_target,
            COUNT_IF(m.split IS NULL
                     OR m.split NOT IN ('train', 'validation', 'test')) AS bad_split,
            COUNT_IF(NOT (m.split <=> CASE
                WHEN m.flight_date <= DATE'{ml["train_end"]}' THEN 'train'
                WHEN m.flight_date <= DATE'{ml["valid_end"]}' THEN 'validation'
                ELSE 'test' END)) AS split_mismatch,
            COUNT_IF(s.flight_id IS NULL) AS not_in_silver,
            COUNT_IF(s.is_cancelled OR s.is_diverted
                     OR s.arrival_delay_min IS NULL) AS not_completed,
            COUNT_IF(NOT (m.target_arrival_delayed_15
                     <=> CAST(s.arrival_delay_min >= {thr} AS INT))) AS target_mismatch,
            COUNT_IF(m.temperature_2m IS NULL OR m.precipitation IS NULL
                     OR m.snowfall IS NULL OR m.wind_speed_10m IS NULL
                     OR m.wind_gusts_10m IS NULL
                     OR m.cloud_cover IS NULL) AS null_weather,
            COUNT_IF({bad_rate}) AS bad_rate
        FROM {c}.gold.{TABLE} AS m
        LEFT JOIN {c}.silver.flights AS s
            ON m.flight_id = s.flight_id
           AND s.flight_date BETWEEN '{a}' AND '{b}'
        WHERE m.flight_date BETWEEN '{a}' AND '{b}'
    """).first()

    t = r["total"]
    add("ml_no_vacia", "critical", t, int(t == 0))
    add("ml_pk_unica", "critical", t, r["duplicates"])
    add("ml_objetivo_valido", "critical", t, r["bad_target"])
    add("ml_particion_valida", "critical", t, r["bad_split"])
    add("ml_particion_segun_fecha", "critical", t, r["split_mismatch"])
    add("ml_vuelo_existe_en_silver", "critical", t, r["not_in_silver"])
    add("ml_solo_vuelos_completados", "critical", t, r["not_completed"])
    add("ml_objetivo_coincide_con_silver", "critical", t, r["target_mismatch"])
    add("ml_tasas_historicas_en_rango", "critical", t, r["bad_rate"])
    add("ml_clima_con_nulos", "warning", t, r["null_weather"])

    acc = spark.sql(f"""
        SELECT step_order, `rows` FROM {c}.gold.ml_row_accounting
        WHERE start_date = '{a}' AND end_date = '{b}'
    """).collect()
    final = {x["step_order"]: x["rows"] for x in acc}.get(6)
    add("ml_registro_de_filas_cierra", "critical", t, int(final != t))

    schema = ("batch_id string, check_name string, table_name string, "
              "severity string, total_rows long, failed_rows long, "
              "passed boolean, start_date string, end_date string")
    res = (spark.createDataFrame(rows, schema)
           .withColumn("checked_at", F.current_timestamp()))
    (res.write.format("delta").mode("overwrite")
        .option("replaceWhere", f"batch_id = '{p.batch_id}' AND table_name = '{TABLE}'")
        .saveAsTable(f"{c}.gold.dq_results"))
    res.show(n=len(rows), truncate=False)

    critical = [x for x in rows if x[3] == "critical" and not x[6]]
    if critical:
        raise RuntimeError(f"Controles criticos de Gold B fallidos: {[x[1] for x in critical]}")