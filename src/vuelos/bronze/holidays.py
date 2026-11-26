import json, time
from datetime import datetime, timezone
import requests
from vuelos import audit

SCHEMA = ("country_code string, year int, http_status int, raw_json string, "
          "_source_url string, _batch_id string, _ingested_at timestamp")

def fetch_year(cfg, year):
    url = f"{cfg['api_url']}/{year}/{cfg['country']}"
    resp = None
    for attempt in range(cfg["max_retries"]):
        resp = requests.get(url, timeout=60)
        if resp.status_code == 200:
            return 200, resp.text, url
        if resp.status_code in (429, 500, 502, 503, 504):
            time.sleep(min(5 * 2 ** attempt, 120))      # espera exponencial
            continue
        break
    return resp.status_code, resp.text[:500], url

def run(spark, p):
    cfg = p.conf["holidays"]
    country = cfg["country"]
    table = f"{p.catalog}.bronze.holidays_raw"
    failed = []
    for year in range(int(p.start_date[:4]), int(p.end_date[:4]) + 1):
        status, payload, url = fetch_year(cfg, year)
        if status != 200:
            failed.append(year)
            audit.log_event(spark, p.catalog, p.batch_id, "nager-date", str(year), "FAILED", None,
                            f"HTTP {status}: {payload}")
            continue
        row = [(country, year, 200, payload, url, p.batch_id, datetime.now(timezone.utc))]
        if spark.catalog.tableExists(table):               # idempotencia: reemplaza ese año
            spark.sql(f"DELETE FROM {table} WHERE year = {year} AND country_code = '{country}'")
        spark.createDataFrame(row, SCHEMA).write.mode("append").saveAsTable(table)
        audit.log_event(spark, p.catalog, p.batch_id, "nager-date", str(year), "OK", len(json.loads(payload)))
    if failed:
        raise RuntimeError(f"Sin feriados para los años {failed}. Reintentar.")