import json
from datetime import date
from vuelos.silver.holidays import explode_holidays


def _feriado(fecha, nombre, es_global=True):
    return {"date": fecha, "localName": nombre, "name": nombre, "countryCode": "US", "fixed": True,
            "global": es_global, "counties": None, "launchYear": None, "types": ["Public"]}


def _raw(spark, feriados):
    return spark.createDataFrame([("US", json.dumps(feriados))], "country_code string, raw_json string")


def test_explota_y_marca_federal(spark):
    out = {r.holiday_name: r for r in explode_holidays(
        _raw(spark, [_feriado("2015-01-01", "New Year's Day"), _feriado("2015-02-14", "Valentine", False)])).collect()}
    assert out["New Year's Day"].is_federal is True
    assert out["Valentine"].is_federal is False
    assert out["New Year's Day"].holiday_date == date(2015, 1, 1)


def test_duplicados_se_eliminan(spark):
    assert explode_holidays(_raw(spark, [_feriado("2015-01-01", "New Year's Day")] * 2)).count() == 1