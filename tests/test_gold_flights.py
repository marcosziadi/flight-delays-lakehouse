
from datetime import date, datetime, timezone

import pytest
from pyspark.sql import SparkSession

from vuelos.gold.flights import build_fact_flights


@pytest.fixture(scope="module")
def spark():
    return (
        SparkSession.builder
        .master("local[1]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )


# Esquema de los vuelos de Silver
SCHEMA = """
    flight_id long,
    flight_date date,
    airline_code string,
    origin_airport string,
    destination_airport string,
    flight_number int,
    tail_number string,
    scheduled_departure_local timestamp,
    scheduled_departure_min long,
    scheduled_arrival_min long,
    distance_miles int,
    scheduled_time_min int,
    air_time_min int,
    taxi_out_min int,
    departure_delay_min int,
    arrival_delay_min int,
    is_cancelled boolean,
    is_diverted boolean,
    cancellation_reason string,
    air_system_delay_min int,
    security_delay_min int,
    airline_delay_min int,
    late_aircraft_delay_min int,
    weather_delay_min int,
    _batch_id string,
    _source_file string,
    _ingested_at timestamp
"""


def _row(**kw):
    """Genera un vuelo ficticio con valores controlados."""

    base = {
        "flight_id": 1,
        "flight_date": date(2015, 1, 1),
        "airline_code": "AA",
        "origin_airport": "JFK",
        "destination_airport": "LAX",
        "flight_number": 10,
        "tail_number": "N123AA",
        "scheduled_departure_local": datetime(
            2015, 1, 1, 10, 35, tzinfo=timezone.utc
        ),
        "scheduled_departure_min": 635,
        "scheduled_arrival_min": 840,
        "distance_miles": 2475,
        "scheduled_time_min": 345,
        "air_time_min": 320,
        "taxi_out_min": 15,
        "departure_delay_min": 0,
        "arrival_delay_min": 15,
        "is_cancelled": False,
        "is_diverted": False,
        "cancellation_reason": None,
        "air_system_delay_min": None,
        "security_delay_min": None,
        "airline_delay_min": None,
        "late_aircraft_delay_min": None,
        "weather_delay_min": None,
        "_batch_id": "test",
        "_source_file": "test.csv",
        "_ingested_at": datetime(
            2015, 1, 1, tzinfo=timezone.utc
        ),
    }

    base.update(kw)
    return base


@pytest.fixture(scope="module")
def fact_rows(spark):
    """Construye la tabla de hechos con siete vuelos ficticios."""

    flights = spark.createDataFrame(
        [
            _row(flight_id=1, arrival_delay_min=15),
            _row(flight_id=2, arrival_delay_min=14),
            _row(flight_id=3, arrival_delay_min=-5),
            _row(
                flight_id=4,
                arrival_delay_min=25,
                is_cancelled=True
            ),
            _row(
                flight_id=5,
                arrival_delay_min=25,
                is_diverted=True
            ),
            _row(
                flight_id=6,
                arrival_delay_min=None,
                origin_airport="BQN"
            ),
            _row(
                flight_id=7,
                arrival_delay_min=0,
                origin_airport="",
                destination_airport=None
            ),
        ],
        SCHEMA
    )

    weather = spark.createDataFrame(
        [
            ("JFK|20150101100000",),
            ("__UNKNOWN__",),
        ],
        "weather_key string"
    )

    return build_fact_flights(flights, weather).collect()


def test_conservacion_de_vuelos(fact_rows):
    assert len(fact_rows) == 7

    assert {r.flight_id for r in fact_rows} == set(range(1, 8))

    assert all(r.flight_count == 1 for r in fact_rows)

    assert sum(r.is_cancelled for r in fact_rows) == 1
    assert sum(r.is_diverted for r in fact_rows) == 1


def test_claves_dimensionales(fact_rows):
    out = {r.flight_id: r for r in fact_rows}

    assert all(r.date_key == 20150101 for r in fact_rows)
    assert all(r.airline_key == "AA" for r in fact_rows)

    assert out[1].origin_airport_key == "JFK"
    assert out[1].destination_airport_key == "LAX"

    assert out[7].origin_airport_key == "__UNKNOWN__"
    assert out[7].destination_airport_key == "__UNKNOWN__"


def test_vinculacion_climatica(fact_rows):
    out = {r.flight_id: r for r in fact_rows}

    for flight_id in range(1, 6):
        assert out[flight_id].weather_key == "JFK|20150101100000"

    assert out[6].weather_key == "__UNKNOWN__"
    assert out[7].weather_key == "__UNKNOWN__"


def test_indicador_puntualidad(fact_rows):
    out = {r.flight_id: r for r in fact_rows}

    assert out[1].is_arrival_delayed_15 is True
    assert out[2].is_arrival_delayed_15 is False
    assert out[3].is_arrival_delayed_15 is False

    assert out[4].is_arrival_delayed_15 is None
    assert out[5].is_arrival_delayed_15 is None
    assert out[6].is_arrival_delayed_15 is None

    assert out[7].is_arrival_delayed_15 is False
