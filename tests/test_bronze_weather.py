from types import SimpleNamespace as NS
from unittest.mock import MagicMock, patch
import pytest
from vuelos.bronze import weather

CFG = {"api_url": "https://api.test/archive", "variables": ["temperature_2m", "precipitation"],
       "max_retries": 3, "top_n_airports": 2, "airports_per_call": 1, "pause_seconds": 0,
       "max_daily_weight": 5000}
CHUNK = [NS(iata="ATL", lat=33.6, lon=-84.4), NS(iata="ORD", lat=41.9, lon=-87.9)]


def _resp(status, body=None, text=""):
    return NS(status_code=status, json=lambda: body, text=text, url="https://api.test/archive?x=1")


def _p():
    return NS(conf={"weather": dict(CFG)}, catalog="cat", batch_id="b",
              start_date="2015-01-01", end_date="2015-01-31")


def test_estimate_weight_del_anio_completo_cabe_en_el_limite():
    w = weather.estimate_weight(50, "2015-01-01", "2015-12-31", 6)
    assert w == pytest.approx(50 * 365 / 14 * 6 / 10) and w < 5000


def test_estimate_weight_crece_con_los_dias():
    assert weather.estimate_weight(10, "2015-01-01", "2015-12-31", 6) > \
           weather.estimate_weight(10, "2015-01-01", "2015-01-31", 6)


def test_fetch_chunk_arma_los_parametros_y_devuelve_el_json():
    with patch("vuelos.bronze.weather.requests.get", return_value=_resp(200, [{"a": 1}])) as get:
        status, payload, _ = weather.fetch_chunk(CFG, CHUNK, "2015-01-01", "2015-01-31")
    params = get.call_args.kwargs["params"]
    assert params["latitude"] == "33.6,41.9" and params["longitude"] == "-84.4,-87.9"
    assert params["hourly"] == "temperature_2m,precipitation"
    assert (params["start_date"], params["end_date"]) == ("2015-01-01", "2015-01-31")
    assert status == 200 and payload == [{"a": 1}]


def test_fetch_chunk_reintenta_ante_429():
    with patch("vuelos.bronze.weather.requests.get", side_effect=[_resp(429), _resp(200, {})]) as get, \
         patch("vuelos.bronze.weather.time.sleep") as sleep:
        status, _, _ = weather.fetch_chunk(CFG, CHUNK, "2015-01-01", "2015-01-31")
    assert status == 200 and get.call_count == 2 and sleep.call_count == 1


def test_fetch_chunk_no_reintenta_ante_400():
    with patch("vuelos.bronze.weather.requests.get", return_value=_resp(400, text="mal pedido")) as get, \
         patch("vuelos.bronze.weather.time.sleep"):
        status, payload, _ = weather.fetch_chunk(CFG, CHUNK, "2015-01-01", "2015-01-31")
    assert status == 400 and payload == "mal pedido" and get.call_count == 1


def test_run_corta_si_la_consulta_es_demasiado_cara():
    p = _p()
    p.conf["weather"]["max_daily_weight"] = 0.001
    with patch("vuelos.bronze.weather.top_origin_airports", return_value=CHUNK), \
         patch("vuelos.bronze.weather.audit"):
        with pytest.raises(RuntimeError, match="demasiado cara"):
            weather.run(MagicMock(), p)


def test_run_falla_si_algun_aeropuerto_no_se_pudo_bajar():
    spark = MagicMock()
    spark.catalog.tableExists.return_value = False
    with patch("vuelos.bronze.weather.top_origin_airports", return_value=CHUNK), \
         patch("vuelos.bronze.weather.fetch_chunk", return_value=(500, "error", "u")), \
         patch("vuelos.bronze.weather.time.sleep"), patch("vuelos.bronze.weather.audit"):
        with pytest.raises(RuntimeError, match="Sin clima para 2"):
            weather.run(spark, _p())


def test_run_no_vuelve_a_pedir_lo_ya_cargado(spark):      # `spark` real solo para que F.col funcione
    fake = MagicMock()
    fake.catalog.tableExists.return_value = True
    fake.table.return_value.where.return_value.select.return_value.collect.return_value = [
        NS(iata_code="ATL"), NS(iata_code="ORD")]
    with patch("vuelos.bronze.weather.top_origin_airports", return_value=CHUNK), \
         patch("vuelos.bronze.weather.fetch_chunk") as fetch, patch("vuelos.bronze.weather.audit"):
        weather.run(fake, _p())
    fetch.assert_not_called()


def test_run_pide_solo_los_pendientes(spark):
    fake = MagicMock()
    fake.catalog.tableExists.return_value = True
    fake.table.return_value.where.return_value.select.return_value.collect.return_value = [NS(iata_code="ATL")]
    with patch("vuelos.bronze.weather.top_origin_airports", return_value=CHUNK), \
         patch("vuelos.bronze.weather.fetch_chunk", return_value=(200, [{"hourly": {}}], "u")) as fetch, \
         patch("vuelos.bronze.weather.time.sleep"), patch("vuelos.bronze.weather.audit"):
        weather.run(fake, _p())
    assert fetch.call_count == 1
    assert [a.iata for a in fetch.call_args.args[1]] == ["ORD"]