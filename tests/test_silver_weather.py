import json
from vuelos.silver.weather import explode_weather

VARS = ["temperature_2m", "precipitation"]


def _fila(iata, horas, temps, precs):
    payload = {"utc_offset_seconds": -18000, "timezone": "America/New_York",
               "hourly": {"time": horas, "temperature_2m": temps, "precipitation": precs}}
    return (iata, json.dumps(payload))


def test_una_fila_por_aeropuerto_y_hora(spark):
    raw = spark.createDataFrame([
        _fila("ATL", ["2015-01-01T00:00", "2015-01-01T01:00"], [1.5, 2.0], [0.0, 0.4]),
        _fila("ORD", ["2015-01-01T00:00"], [-3.0], [0.0]),
    ], "iata_code string, raw_json string")
    out = explode_weather(raw, VARS).selectExpr(
        "airport_code", "date_format(observed_at_local, 'HH') AS hora",
        "CAST(observed_date AS STRING) AS fecha", "timezone", "temperature_2m", "precipitation")
    assert out.count() == 3
    atl = {r.hora: r for r in out.where("airport_code = 'ATL'").collect()}
    assert atl["01"].temperature_2m == 2.0 and atl["01"].precipitation == 0.4
    assert atl["00"].fecha == "2015-01-01"
    assert atl["00"].timezone == "America/New_York"


def test_valores_faltantes_quedan_nulos(spark):
    raw = spark.createDataFrame([_fila("ATL", ["2015-01-01T00:00"], [None], [0.0])],
                                "iata_code string, raw_json string")
    r = explode_weather(raw, VARS).first()
    assert r.temperature_2m is None and r.precipitation == 0.0