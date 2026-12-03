
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from vuelos.gold import quality


def _mock_environment(
    monkeypatch,
    missing_origin=0,
    unknown_weather=0
):
    """Simula los resultados de los controles de Spark."""

    spark = Mock()

    p = SimpleNamespace(
        catalog="tp_vuelos_dev",
        batch_id="test-quality",
        start_date="2015-01-01",
        end_date="2015-01-31"
    )

    # Resultados simulados de las dimensiones
    dim_date = {
        "total": 31,
        "duplicates": 0,
        "null_keys": 0
    }

    dim_airline = {
        "total": 14,
        "duplicates": 0,
        "null_keys": 0
    }

    dim_airport = {
        "total": 323,
        "duplicates": 0,
        "null_keys": 0,
        "unknown_rows": 1
    }

    dim_weather = {
        "total": 101,
        "duplicates": 0,
        "null_keys": 0,
        "unknown_rows": 1,
        "unknown_categories": 0
    }

    # Resultados simulados de la tabla de hechos
    fact = {
        "total": 100,
        "duplicates": 0,
        "null_ids": 0,
        "null_fks": 0,
        "missing_date": 0,
        "missing_airline": 0,
        "missing_origin": missing_origin,
        "missing_destination": 0,
        "missing_weather": 0,
        "invalid_flight_count": 0,
        "invalid_delay_flag": 0,
        "unknown_weather": unknown_weather
    }

    # Resultados simulados de la conciliacion
    reconciliation = {
        "total": 100,
        "missing_flights": 0,
        "extra_flights": 0,
        "cancellation_mismatch": 0,
        "diversion_mismatch": 0
    }

    spark.sql.return_value.first.side_effect = [
        dim_date,
        dim_airline,
        dim_airport,
        dim_weather,
        fact,
        reconciliation
    ]

    monkeypatch.setattr(
        quality.F,
        "current_timestamp",
        Mock()
    )

    return spark, p


def _results(spark):
    """Recupera los resultados que el Quality Gate intenta guardar."""

    rows = spark.createDataFrame.call_args.args[0]

    return {row[1]: row for row in rows}


def _assert_saved(spark):
    """Comprueba que los resultados se envien a la tabla de calidad."""

    result = (
        spark.createDataFrame.return_value
        .withColumn.return_value
    )

    (
        result.write.format.return_value
        .mode.return_value
        .option.return_value
        .saveAsTable.assert_called_once_with(
            "tp_vuelos_dev.gold.dq_results"
        )
    )


def test_quality_gate_sin_errores(monkeypatch):
    spark, p = _mock_environment(monkeypatch)

    quality.run(spark, p)

    results = _results(spark)

    assert len(results) == 31
    assert all(row[6] is True for row in results.values())

    _assert_saved(spark)


def test_quality_gate_warning_no_detiene(monkeypatch):
    spark, p = _mock_environment(
        monkeypatch,
        unknown_weather=20
    )

    quality.run(spark, p)

    results = _results(spark)
    warning = results["vuelos_sin_clima"]

    assert warning[3] == "warning"
    assert warning[5] == 20
    assert warning[6] is False

    assert all(
        row[6] is True
        for row in results.values()
        if row[3] == "critical"
    )

    _assert_saved(spark)


def test_quality_gate_error_critico_detiene(monkeypatch):
    spark, p = _mock_environment(
        monkeypatch,
        missing_origin=1
    )

    with pytest.raises(
        RuntimeError,
        match="vuelos_origen_en_dim"
    ):
        quality.run(spark, p)

    results = _results(spark)
    critical = results["vuelos_origen_en_dim"]

    assert critical[3] == "critical"
    assert critical[5] == 1
    assert critical[6] is False

    _assert_saved(spark)
