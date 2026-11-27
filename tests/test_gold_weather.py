
from datetime import date, datetime, timezone

import pytest
from pyspark.sql import SparkSession

from vuelos.gold.weather import build_dim_weather


@pytest.fixture(scope="module")
def spark():
    return (
        SparkSession.builder
        .master("local[1]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )


SCHEMA = """
    airport_code string,
    timezone string,
    utc_offset_seconds int,
    observed_at_local timestamp,
    temperature_2m double,
    precipitation double,
    snowfall double,
    wind_speed_10m double,
    wind_gusts_10m double,
    cloud_cover double,
    observed_date date
"""


def _row(hour, precipitation, wind, **kw):
    """Genera una observacion climatica ficticia."""

    base = {
        "airport_code": "JFK",
        "timezone": "America/New_York",
        "utc_offset_seconds": -18000,
        "observed_at_local": datetime(
            2015, 1, 1, hour, tzinfo=timezone.utc
        ),
        "temperature_2m": 5.0,
        "precipitation": precipitation,
        "snowfall": 0.0,
        "wind_speed_10m": wind,
        "wind_gusts_10m": 45.0,
        "cloud_cover": 60.0,
        "observed_date": date(2015, 1, 1),
    }

    base.update(kw)

    return base


@pytest.fixture(scope="module")
def weather_rows(spark):
    weather = spark.createDataFrame(
        [
            # Valores normales y limites
            _row(0, 0.0, 0.0),
            _row(1, 0.1, 19.9),
            _row(2, 2.49, 20.0),
            _row(3, 2.5, 39.9),
            _row(4, 7.49, 40.0),
            _row(5, 7.5, 50.0),

            # Valores desconocidos o invalidos
            _row(6, None, None),
            _row(7, -1.0, -5.0),
            _row(8, float("nan"), float("nan")),

            # Otro aeropuerto en la misma hora
            _row(0, 0.0, 10.0, airport_code="LAX"),

            # Registros que deben excluirse
            _row(9, 0.0, 10.0, airport_code=None),
            _row(10, 0.0, 10.0, airport_code=""),
            _row(11, 0.0, 10.0, airport_code="   "),
            _row(12, 0.0, 10.0, observed_at_local=None),
        ],
        SCHEMA
    )

    return build_dim_weather(weather).collect()


def test_dim_weather_claves_unicas(weather_rows):
    keys = [r.weather_key for r in weather_rows]

    assert len(keys) == len(set(keys))

    assert "JFK|20150101000000" in keys
    assert "JFK|20150101010000" in keys
    assert "LAX|20150101000000" in keys

    assert all(key is not None for key in keys)


def test_dim_weather_categorias_precipitacion(weather_rows):
    out = {r.weather_key: r for r in weather_rows}

    expected = {
        0: "none",
        1: "light",
        2: "light",
        3: "moderate",
        4: "moderate",
        5: "heavy",
    }

    for hour, category in expected.items():
        key = f"JFK|20150101{hour:02d}0000"

        assert out[key].precipitation_category == category


def test_dim_weather_categorias_viento(weather_rows):
    out = {r.weather_key: r for r in weather_rows}

    expected = {
        0: "light",
        1: "light",
        2: "moderate",
        3: "moderate",
        4: "strong",
        5: "strong",
    }

    for hour, category in expected.items():
        key = f"JFK|20150101{hour:02d}0000"

        assert out[key].wind_category == category


def test_dim_weather_valores_invalidos(weather_rows):
    out = {r.weather_key: r for r in weather_rows}

    # NULL, negativos y NaN
    for hour in (6, 7, 8):
        key = f"JFK|20150101{hour:02d}0000"

        assert out[key].precipitation_category == "unknown"
        assert out[key].wind_category == "unknown"


def test_dim_weather_exclusion_registros_invalidos(weather_rows):
    valid = [
        r for r in weather_rows
        if r.weather_key != "__UNKNOWN__"
    ]

    assert len(valid) == 10

    assert all(
        r.airport_code is not None
        and r.airport_code.strip() != ""
        for r in valid
    )

    assert all(
        r.observed_at_local is not None
        for r in valid
    )


def test_dim_weather_conservacion_atributos(weather_rows):
    out = {r.weather_key: r for r in weather_rows}

    r = out["JFK|20150101050000"]

    assert r.airport_code == "JFK"
    assert r.observed_date == date(2015, 1, 1)
    assert r.timezone == "America/New_York"
    assert r.utc_offset_seconds == -18000

    assert r.temperature_2m == pytest.approx(5.0)
    assert r.precipitation == pytest.approx(7.5)
    assert r.snowfall == pytest.approx(0.0)
    assert r.wind_speed_10m == pytest.approx(50.0)
    assert r.wind_gusts_10m == pytest.approx(45.0)
    assert r.cloud_cover == pytest.approx(60.0)


def test_dim_weather_registro_unknown(weather_rows):
    unknown = [
        r for r in weather_rows
        if r.weather_key == "__UNKNOWN__"
    ]

    assert len(unknown) == 1

    r = unknown[0]

    assert r.precipitation_category == "unknown"
    assert r.wind_category == "unknown"

    for column, value in r.asDict().items():
        if column not in (
            "weather_key",
            "precipitation_category",
            "wind_category"
        ):
            assert value is None

    assert len(weather_rows) == 11
