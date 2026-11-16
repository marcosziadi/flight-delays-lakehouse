import json, time
from datetime import date, datetime, timezone
import requests
from pyspark.sql import functions as F
from vuelos import audit

SCHEMA = ("iata_code string, latitude double, longitude double, start_date string, end_date string, "
          "http_status int, raw_json string, _source_url string, _batch_id string, _ingested_at timestamp")

def estimate_weight(n_loc: int, start: str, end: str, n_vars: int) -> float:
    days = (date.fromisoformat(end) - date.fromisoformat(start)).days + 1
    return n_loc * days / 14 * n_vars / 10

def top_origin_airports(spark, catalog, ym_a, ym_b, n):
    return spark.sql(f"""
        SELECT a.IATA_CODE AS iata, CAST(a.LATITUDE AS DOUBLE) AS lat, CAST(a.LONGITUDE AS DOUBLE) AS lon
        FROM (SELECT ORIGIN_AIRPORT AS code, COUNT(*) AS n FROM {catalog}.bronze.flights_raw
              WHERE _year_month BETWEEN '{ym_a}' AND '{ym_b}' GROUP BY 1) t
        JOIN {catalog}.bronze.airports_raw a ON a.IATA_CODE = t.code
        WHERE a.LATITUDE IS NOT NULL AND a.LONGITUDE IS NOT NULL
        ORDER BY t.n DESC LIMIT {n}""").collect()

def fetch_chunk(cfg, chunk, start, end):
    params = {"latitude": ",".join(str(r.lat) for r in chunk),
              "longitude": ",".join(str(r.lon) for r in chunk),
              "start_date": start, "end_date": end,
              "hourly": ",".join(cfg["variables"]), "timezone": "auto"}
    resp = None
    for attempt in range(cfg["max_retries"]):
        resp = requests.get(cfg["api_url"], params=params, timeout=120)
        if resp.status_code == 200:
            return 200, resp.json(), resp.url
        if resp.status_code in (429, 500, 502, 503, 504):
            time.sleep(min(10 * 2 ** attempt, 300))      # espera exponencial
            continue
        break
    return resp.status_code, resp.text[:500], resp.url

def run(spark, p):
    cfg = p.conf["weather"]
    ym_a, ym_b = p.start_date[:7], p.end_date[:7]
    airports = top_origin_airports(spark, p.catalog, ym_a, ym_b, cfg["top_n_airports"])
    weight = estimate_weight(len(airports), p.start_date, p.end_date, len(cfg["variables"]))
    print(f"{len(airports)} aeropuertos, peso estimado {weight:.0f} de 10000/dia")
    if weight > cfg.get("max_daily_weight", 5000):
        raise RuntimeError(f"Consulta demasiado cara: peso {weight:.0f}")

    table = f"{p.catalog}.bronze.weather_raw"
    done = set()
    if spark.catalog.tableExists(table):                       # idempotencia: no repetir lo ya cargado
        done = {r.iata_code for r in spark.table(table).where(
            (F.col("start_date") == p.start_date) & (F.col("end_date") == p.end_date)
            & (F.col("http_status") == 200)).select("iata_code").collect()}
    pending = [a for a in airports if a.iata not in done]

    failed, step = [], cfg["airports_per_call"]
    for i in range(0, len(pending), step):
        chunk = pending[i:i + step]
        status, payload, url = fetch_chunk(cfg, chunk, p.start_date, p.end_date)
        if status != 200:
            failed += [a.iata for a in chunk]
            audit.log_event(spark, p.catalog, p.batch_id, "open-meteo", ",".join(a.iata for a in chunk),
                            "FAILED", None, f"HTTP {status}: {payload}")
            continue
        items = payload if isinstance(payload, list) else [payload]   # 1 ubicacion = objeto, varias = lista
        now = datetime.now(timezone.utc)
        rows = [(a.iata, a.lat, a.lon, p.start_date, p.end_date, 200, json.dumps(it), url, p.batch_id, now)
                for a, it in zip(chunk, items)]
        if spark.catalog.tableExists(table):
            codes = ",".join(f"'{a.iata}'" for a in chunk)
            spark.sql(f"DELETE FROM {table} WHERE start_date = '{p.start_date}' "
                      f"AND end_date = '{p.end_date}' AND iata_code IN ({codes})")
        spark.createDataFrame(rows, SCHEMA).write.mode("append").saveAsTable(table)
        audit.log_event(spark, p.catalog, p.batch_id, "open-meteo", ",".join(a.iata for a in chunk), "OK", len(rows))
        time.sleep(cfg["pause_seconds"])

    if failed:
        raise RuntimeError(f"Sin clima para {len(failed)} aeropuertos: {failed}. Reintentar.")