from pyspark.sql import functions as F

CHECKS = [
  ("vuelos_no_vacio", "flights", "critical",
   "SELECT COUNT(*) AS total, IF(COUNT(*) = 0, 1, 0) AS failed FROM {c}.silver.flights WHERE flight_date BETWEEN '{a}' AND '{b}'"),
  ("vuelos_pk_unica", "flights", "critical",
   "SELECT COUNT(*) AS total, COUNT(*) - COUNT(DISTINCT flight_id) AS failed FROM {c}.silver.flights WHERE flight_date BETWEEN '{a}' AND '{b}'"),
  ("vuelos_fecha_no_nula", "flights", "critical",
   "SELECT COUNT(*) AS total, SUM(IF(flight_date IS NULL OR scheduled_departure_local IS NULL, 1, 0)) AS failed FROM {c}.silver.flights WHERE flight_date BETWEEN '{a}' AND '{b}'"),
  ("vuelos_aerolinea_en_dim", "flights", "critical",
   "SELECT COUNT(*) AS total, SUM(IF(al.airline_code IS NULL, 1, 0)) AS failed FROM {c}.silver.flights f LEFT JOIN {c}.silver.airlines al ON f.airline_code = al.airline_code WHERE f.flight_date BETWEEN '{a}' AND '{b}'"),
  ("vuelos_distancia_positiva", "flights", "critical",
   "SELECT COUNT(*) AS total, SUM(IF(distance_miles IS NULL OR distance_miles <= 0, 1, 0)) AS failed FROM {c}.silver.flights WHERE flight_date BETWEEN '{a}' AND '{b}'"),
  ("vuelos_origen_iata_valido", "flights", "warning",
   "SELECT COUNT(*) AS total, SUM(IF(origin_is_iata, 0, 1)) AS failed FROM {c}.silver.flights WHERE flight_date BETWEEN '{a}' AND '{b}'"),
  ("vuelos_cancelado_sin_retraso", "flights", "warning",
   "SELECT COUNT(*) AS total, SUM(IF(is_cancelled AND arrival_delay_min IS NOT NULL, 1, 0)) AS failed FROM {c}.silver.flights WHERE flight_date BETWEEN '{a}' AND '{b}'"),
  ("clima_pk_unica", "weather_hourly", "critical",
   "SELECT COUNT(*) AS total, COUNT(*) - COUNT(DISTINCT airport_code, observed_at_local) AS failed FROM {c}.silver.weather_hourly WHERE observed_date BETWEEN '{a}' AND '{b}'"),
  ("clima_24h_por_dia", "weather_hourly", "critical",
   "SELECT COUNT(DISTINCT airport_code) AS total, SUM(IF(n < 24 * (DATEDIFF('{b}', '{a}') + 1), 1, 0)) AS failed FROM (SELECT airport_code, COUNT(*) AS n FROM {c}.silver.weather_hourly WHERE observed_date BETWEEN '{a}' AND '{b}' GROUP BY 1)"),
  ("clima_temperatura_plausible", "weather_hourly", "warning",
   "SELECT COUNT(*) AS total, SUM(IF(temperature_2m NOT BETWEEN -60 AND 60 OR temperature_2m IS NULL, 1, 0)) AS failed FROM {c}.silver.weather_hourly WHERE observed_date BETWEEN '{a}' AND '{b}'"),
  ("aeropuertos_sin_coordenadas", "airports", "warning",
   "SELECT COUNT(*) AS total, SUM(IF(has_coordinates, 0, 1)) AS failed FROM {c}.silver.airports"),
]

def run(spark, p):
    rows = []
    for name, table, severity, sql in CHECKS:
        r = spark.sql(sql.format(c=p.catalog, a=p.start_date, b=p.end_date)).first()
        total, failed = int(r["total"] or 0), int(r["failed"] or 0)
        rows.append((p.batch_id, name, table, severity, total, failed, failed == 0, p.start_date, p.end_date))
    schema = ("batch_id string, check_name string, table_name string, severity string, total_rows long, "
              "failed_rows long, passed boolean, start_date string, end_date string")
    res = spark.createDataFrame(rows, schema).withColumn("checked_at", F.current_timestamp())
    (res.write.mode("overwrite").option("replaceWhere", f"batch_id = '{p.batch_id}'")
        .saveAsTable(f"{p.catalog}.silver.dq_results"))
    res.show(truncate=False)
    critical = [r for r in rows if r[3] == "critical" and not r[6]]
    if critical:
        raise RuntimeError(f"Controles criticos fallidos: {[r[1] for r in critical]}")