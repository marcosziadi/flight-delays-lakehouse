from vuelos.bronze.flights import FLIGHT_COLS

REQUERIDAS_POR_SILVER = [
    "YEAR", "MONTH", "DAY", "DAY_OF_WEEK", "AIRLINE", "FLIGHT_NUMBER", "TAIL_NUMBER", "ORIGIN_AIRPORT",
    "DESTINATION_AIRPORT", "SCHEDULED_DEPARTURE", "SCHEDULED_ARRIVAL", "SCHEDULED_TIME", "DISTANCE",
    "DEPARTURE_DELAY", "ARRIVAL_DELAY", "TAXI_OUT", "AIR_TIME", "CANCELLED", "DIVERTED",
    "CANCELLATION_REASON", "AIR_SYSTEM_DELAY", "SECURITY_DELAY", "AIRLINE_DELAY",
    "LATE_AIRCRAFT_DELAY", "WEATHER_DELAY"]


def test_el_csv_de_vuelos_tiene_31_columnas_sin_repetir():
    assert len(FLIGHT_COLS) == 31 and len(set(FLIGHT_COLS)) == 31


def test_bronze_ofrece_todo_lo_que_silver_necesita():
    assert not set(REQUERIDAS_POR_SILVER) - set(FLIGHT_COLS)