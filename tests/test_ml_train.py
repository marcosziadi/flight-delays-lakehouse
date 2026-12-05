from vuelos.gold.ml import LEAKY_COLUMNS
from vuelos.ml import train

COLUMNAS_ML = [
    "flight_id", "flight_date", "split", "target_arrival_delayed_15", "month", "day_of_week",
    "is_weekend", "is_holiday", "departure_hour", "airline_code", "origin_airport",
    "destination_airport", "distance_miles", "scheduled_time_min", "scheduled_departure_min",
    "scheduled_arrival_min", "temperature_2m", "precipitation", "snowfall", "wind_speed_10m",
    "wind_gusts_10m", "cloud_cover", "origin_flights_30d", "origin_delay_rate_30d",
    "airline_flights_30d", "airline_delay_rate_30d", "route_flights_30d", "route_delay_rate_30d"]


def test_predictoras_sin_objetivo_ids_ni_particion():
    feats = train.feature_columns(COLUMNAS_ML)
    for c in ("flight_id", "flight_date", "split", "target_arrival_delayed_15"):
        assert c not in feats


def test_predictoras_sin_columnas_con_fuga():
    assert not set(train.feature_columns(COLUMNAS_ML)) & set(LEAKY_COLUMNS)


def test_categoricas_son_predictoras_y_destino_se_omite():
    feats = train.feature_columns(COLUMNAS_ML)
    assert set(train.CATEGORICAS) <= set(feats)
    assert "destination_airport" not in feats