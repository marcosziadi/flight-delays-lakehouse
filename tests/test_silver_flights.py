import pytest
from pyspark.sql import SparkSession
from vuelos.silver.flights import transform_flights

@pytest.fixture(scope="session")
def spark():
    return (SparkSession.builder.master("local[1]")
            .config("spark.sql.session.timeZone", "UTC").getOrCreate())

COLS = ["YEAR","MONTH","DAY","DAY_OF_WEEK","AIRLINE","FLIGHT_NUMBER","TAIL_NUMBER","ORIGIN_AIRPORT",
        "DESTINATION_AIRPORT","SCHEDULED_DEPARTURE","SCHEDULED_ARRIVAL","SCHEDULED_TIME","DISTANCE",
        "DEPARTURE_DELAY","ARRIVAL_DELAY","TAXI_OUT","AIR_TIME","CANCELLED","DIVERTED",
        "CANCELLATION_REASON","AIR_SYSTEM_DELAY","SECURITY_DELAY","AIRLINE_DELAY","LATE_AIRCRAFT_DELAY",
        "WEATHER_DELAY","_batch_id","_source_file","_ingested_at"]

def _row(**kw):
    base = {c: None for c in COLS}
    base.update(dict(YEAR="2015", MONTH="1", DAY="1", DAY_OF_WEEK="4", AIRLINE="AA", FLIGHT_NUMBER="10",
                     ORIGIN_AIRPORT="JFK", DESTINATION_AIRPORT="LAX", SCHEDULED_DEPARTURE="5",
                     SCHEDULED_ARRIVAL="900", DISTANCE="2475", CANCELLED="0", DIVERTED="0"))
    base.update(kw)
    return tuple(base[c] for c in COLS)

def test_hora_programada_y_numericos(spark):
    df = spark.createDataFrame([_row(), _row(SCHEDULED_DEPARTURE="2400", ORIGIN_AIRPORT="10397")],
                               ", ".join(f"{c} string" for c in COLS))
    out = {r.scheduled_departure_min: r for r in transform_flights(df).collect()}
    assert 5 in out and 1440 in out
    assert out[5].origin_is_iata is True and out[1440].origin_is_iata is False

def test_cancelado_conserva_nulos(spark):
    df = spark.createDataFrame([_row(CANCELLED="1")], ", ".join(f"{c} string" for c in COLS))
    r = transform_flights(df).first()
    assert r.is_cancelled is True and r.arrival_delay_min is None