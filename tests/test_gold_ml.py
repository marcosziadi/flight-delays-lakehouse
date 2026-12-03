from datetime import date, datetime

import pytest
from pyspark.sql import SparkSession

from vuelos.gold.ml import LEAKY_COLUMNS, build_training

ML = {"delay_threshold_min": 15, "history_window_days": 30,
      "train_end": "2015-01-02", "valid_end": "2015-01-03"}

FLIGHTS = """flight_id long, flight_date date, day_of_week int, airline_code string,
    origin_airport string, destination_airport string, scheduled_departure_local timestamp,
    scheduled_departure_min long, scheduled_arrival_min long, scheduled_time_min int,
    distance_miles int, arrival_delay_min int, is_cancelled boolean, is_diverted boolean"""
WEATHER = """airport_code string, observed_at_local timestamp, temperature_2m double,
    precipitation double, snowfall double, wind_speed_10m double,
    wind_gusts_10m double, cloud_cover double"""
HOLIDAYS = "holiday_date date, country_code string, is_federal boolean"


@pytest.fixture(scope="module")
def spark():
    return (SparkSession.builder.master("local[1]")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "1").getOrCreate())


def _flight(i, d, hour, origin="ATL", delay=0, cancelled=False, diverted=False):
    return (i, date(2015, 1, d), 4, "AA", origin, "JFK",
            datetime(2015, 1, d, hour, 0), hour * 60, hour * 60 + 150, 150, 760,
            None if (cancelled or diverted) else delay, cancelled, diverted)


@pytest.fixture(scope="module")
def result(spark):
    flights = spark.createDataFrame([
        _flight(1, 1, 8, delay=30),
        _flight(2, 1, 9, delay=0),
        _flight(3, 2, 8, delay=20),
        _flight(4, 2, 9, cancelled=True),
        _flight(5, 2, 10, diverted=True),
        _flight(6, 2, 11, origin="XXX", delay=5),   # sin clima
        _flight(7, 4, 8, delay=10),
    ], FLIGHTS)
    weather = spark.createDataFrame(
        [("ATL", datetime(2015, 1, d, h), 5.0, 0.0, 0.0, 10.0, 20.0, 50.0)
         for d, h in [(1, 8), (1, 9), (2, 8), (4, 8)]], WEATHER)
    holidays = spark.createDataFrame([(date(2015, 1, 1), "US", True)], HOLIDAYS)
    out = build_training(flights, weather, holidays, ML, "US",
                         "2015-01-01", "2015-01-31")
    return out, {r["flight_id"]: r for r in out.collect()}


def test_poblacion_excluye_cancelados_desviados_y_sin_clima(result):
    _, rows = result
    assert set(rows) == {1, 2, 3, 7}


def test_historial_usa_solo_dias_anteriores(result):
    _, rows = result
    assert rows[1]["origin_delay_rate_30d"] is None          # primer dia: sin pasado
    assert rows[2]["origin_delay_rate_30d"] is None          # mismo dia: no cuenta
    assert rows[3]["origin_flights_30d"] == 2                # solo los 2 del dia 1
    assert rows[3]["origin_delay_rate_30d"] == pytest.approx(0.5)
    assert rows[7]["origin_flights_30d"] == 3                # dias 1 y 2
    assert rows[7]["origin_delay_rate_30d"] == pytest.approx(2 / 3)


def test_no_hay_columnas_con_informacion_posterior(result):
    out, _ = result
    assert not set(LEAKY_COLUMNS) & set(out.columns)


def test_particion_feriado_y_objetivo(result):
    _, rows = result
    assert rows[1]["split"] == "train" and rows[7]["split"] == "test"
    assert rows[1]["is_holiday"] is True and rows[3]["is_holiday"] is False
    assert rows[1]["target_arrival_delayed_15"] == 1
    assert rows[7]["target_arrival_delayed_15"] == 0