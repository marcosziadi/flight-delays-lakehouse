
from datetime import date

import pytest
from pyspark.sql import SparkSession

from vuelos.gold.dimensions import (
    build_dim_date,
    build_dim_airline,
    build_dim_airport,
)


@pytest.fixture(scope="module")
def spark():
    return (
        SparkSession.builder
        .master("local[1]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )


# ==========================================
# DIMENSION FECHA
# ==========================================

@pytest.fixture(scope="module")
def holidays(spark):
    return spark.createDataFrame(
        [
            (date(2015, 1, 1), "New Year's Day", "US", True),
            (date(2015, 1, 1), "New Year's Day", "US", True),
            (date(2015, 1, 1), "Federal Test", "US", True),
            (date(2015, 1, 2), "Local Holiday", "US", False),
            (date(2015, 1, 5), "Foreign Holiday", "AR", True),
        ],
        """
        holiday_date date,
        holiday_name string,
        country_code string,
        is_federal boolean
        """
    )


@pytest.fixture(scope="module")
def date_rows(spark, holidays):
    return build_dim_date(
        spark,
        holidays,
        "2015-01-01",
        "2015-01-05",
        "US"
    ).collect()


def test_dim_date_calendario_y_claves(date_rows):
    assert len(date_rows) == 5

    assert {r.date_key for r in date_rows} == {
        20150101,
        20150102,
        20150103,
        20150104,
        20150105,
    }

    assert min(r.date for r in date_rows) == date(2015, 1, 1)
    assert max(r.date for r in date_rows) == date(2015, 1, 5)

    assert all(r.year == 2015 for r in date_rows)
    assert all(r.month == 1 for r in date_rows)
    assert all(r.quarter == 1 for r in date_rows)


def test_dim_date_fines_de_semana(date_rows):
    out = {r.date_key: r for r in date_rows}

    assert out[20150101].day_of_week == 4
    assert out[20150101].day_name == "Thursday"

    assert out[20150103].day_of_week == 6
    assert out[20150104].day_of_week == 7

    assert out[20150103].is_weekend is True
    assert out[20150104].is_weekend is True
    assert out[20150105].is_weekend is False

    assert sum(r.is_weekend for r in date_rows) == 2


def test_dim_date_feriados_federales(date_rows):
    out = {r.date_key: r for r in date_rows}

    assert out[20150101].is_holiday is True

    assert out[20150101].holiday_name == (
        "Federal Test | New Year's Day"
    )

    # Los feriados no federales no deben incluirse
    assert out[20150102].is_holiday is False
    assert out[20150102].holiday_name is None

    # Los feriados de otros paises no deben incluirse
    assert out[20150105].is_holiday is False

    assert sum(r.is_holiday for r in date_rows) == 1


def test_dim_date_intervalo_invalido(spark, holidays):
    with pytest.raises(ValueError):
        build_dim_date(
            spark,
            holidays,
            "2015-01-05",
            "2015-01-01",
            "US"
        )


# ==========================================
# DIMENSION AEROLINEA
# ==========================================

def test_dim_airline_claves_y_atributos(spark):
    airlines = spark.createDataFrame(
        [
            ("AA", "American Airlines"),
            ("DL", "Delta Air Lines"),
        ],
        "airline_code string, airline_name string"
    )

    rows = build_dim_airline(airlines).collect()

    assert len(rows) == 2

    out = {r.airline_key: r for r in rows}

    assert set(out) == {"AA", "DL"}

    assert out["AA"].airline_name == "American Airlines"
    assert out["DL"].airline_name == "Delta Air Lines"


# ==========================================
# DIMENSION AEROPUERTO
# ==========================================

@pytest.fixture(scope="module")
def airport_rows(spark):
    airports = spark.createDataFrame(
        [
            (
                "JFK",
                "John F. Kennedy International",
                "New York",
                "NY",
                "USA",
                40.64,
                -73.78,
                True
            ),
            (
                "LAX",
                "Los Angeles International",
                "Los Angeles",
                "CA",
                "USA",
                33.94,
                -118.40,
                True
            ),
            (None, None, None, None, None, None, None, False),
            ("", None, None, None, None, None, None, False),
        ],
        """
        airport_code string,
        airport_name string,
        city string,
        state string,
        country string,
        latitude double,
        longitude double,
        has_coordinates boolean
        """
    )

    flights = spark.createDataFrame(
        [
            ("JFK", "LAX"),
            ("JFK", "10397"),
            ("10397", "LAX"),
            ("", None),
            ("BQN", "JFK"),
        ],
        "origin_airport string, destination_airport string"
    )

    return build_dim_airport(airports, flights).collect()


def test_dim_airport_claves_unicas(airport_rows):
    assert len(airport_rows) == 5

    keys = [r.airport_key for r in airport_rows]

    assert len(keys) == len(set(keys))

    assert set(keys) == {
        "JFK",
        "LAX",
        "10397",
        "BQN",
        "__UNKNOWN__",
    }


def test_dim_airport_atributos_geograficos(airport_rows):
    out = {r.airport_key: r for r in airport_rows}

    assert out["JFK"].city == "New York"
    assert out["JFK"].state == "NY"

    assert out["JFK"].latitude == pytest.approx(40.64)
    assert out["JFK"].longitude == pytest.approx(-73.78)

    assert out["JFK"].has_coordinates is True
    assert out["JFK"].is_reference is True

    assert out["LAX"].is_reference is True


def test_dim_airport_codigos_sin_referencia(airport_rows):
    out = {r.airport_key: r for r in airport_rows}

    for key in ("10397", "BQN"):
        assert out[key].is_reference is False
        assert out[key].has_coordinates is False
        assert out[key].airport_name is None
        assert out[key].latitude is None
        assert out[key].longitude is None


def test_dim_airport_registro_unknown(airport_rows):
    unknown = [
        r for r in airport_rows
        if r.airport_key == "__UNKNOWN__"
    ]

    assert len(unknown) == 1

    r = unknown[0]

    assert r.is_reference is False
    assert r.has_coordinates is False
    assert r.airport_name is None
    assert r.latitude is None
    assert r.longitude is None

    assert all(
        r.airport_key is not None and r.airport_key != ""
        for r in airport_rows
    )
