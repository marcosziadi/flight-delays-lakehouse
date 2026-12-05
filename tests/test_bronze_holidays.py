import json
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
import pytest
from vuelos.bronze import holidays

CFG = {"api_url": "https://api.test/holidays", "country": "US", "max_retries": 3}


def _resp(status, text="[]"):
    return SimpleNamespace(status_code=status, text=text)


def _params(start="2015-01-01", end="2015-12-31"):
    return SimpleNamespace(conf={"holidays": CFG}, catalog="cat", batch_id="b1", start_date=start, end_date=end)


def test_fetch_year_ok_a_la_primera():
    with patch("vuelos.bronze.holidays.requests.get", return_value=_resp(200, "[1]")) as get, \
         patch("vuelos.bronze.holidays.time.sleep") as sleep:
        status, payload, url = holidays.fetch_year(CFG, 2015)
    assert (status, payload) == (200, "[1]")
    assert url == "https://api.test/holidays/2015/US"
    assert get.call_count == 1 and sleep.call_count == 0


def test_fetch_year_reintenta_ante_503():
    with patch("vuelos.bronze.holidays.requests.get", side_effect=[_resp(503), _resp(200)]) as get, \
         patch("vuelos.bronze.holidays.time.sleep") as sleep:
        status, _, _ = holidays.fetch_year(CFG, 2015)
    assert status == 200 and get.call_count == 2 and sleep.call_count == 1


def test_fetch_year_no_reintenta_ante_404():
    with patch("vuelos.bronze.holidays.requests.get", return_value=_resp(404, "no existe")) as get, \
         patch("vuelos.bronze.holidays.time.sleep") as sleep:
        status, _, _ = holidays.fetch_year(CFG, 2015)
    assert status == 404 and get.call_count == 1 and sleep.call_count == 0


def test_fetch_year_agota_los_reintentos():
    with patch("vuelos.bronze.holidays.requests.get", return_value=_resp(500)) as get, \
         patch("vuelos.bronze.holidays.time.sleep"):
        status, _, _ = holidays.fetch_year(CFG, 2015)
    assert status == 500 and get.call_count == CFG["max_retries"]


def test_run_falla_si_un_anio_no_se_pudo_bajar():
    with patch("vuelos.bronze.holidays.fetch_year", return_value=(500, "error", "u")), \
         patch("vuelos.bronze.holidays.audit") as audit:
        with pytest.raises(RuntimeError, match="2015"):
            holidays.run(MagicMock(), _params())
    assert audit.log_event.call_args.args[5] == "FAILED"


def test_run_ok_registra_un_evento_por_anio():
    spark = MagicMock()
    spark.catalog.tableExists.return_value = False
    with patch("vuelos.bronze.holidays.fetch_year", return_value=(200, json.dumps([{"date": "2015-01-01"}]), "u")), \
         patch("vuelos.bronze.holidays.audit") as audit:
        holidays.run(spark, _params("2015-01-01", "2016-12-31"))
    assert audit.log_event.call_count == 2
    assert all(c.args[5] == "OK" for c in audit.log_event.call_args_list)


def test_run_es_idempotente_borra_el_anio_antes_de_insertar():
    spark = MagicMock()
    spark.catalog.tableExists.return_value = True
    with patch("vuelos.bronze.holidays.fetch_year", return_value=(200, "[]", "u")), \
         patch("vuelos.bronze.holidays.audit"):
        holidays.run(spark, _params("2015-01-01", "2015-12-31"))
    assert "DELETE FROM cat.bronze.holidays_raw WHERE year = 2015" in spark.sql.call_args.args[0]