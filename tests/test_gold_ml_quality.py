from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from vuelos.gold import ml_quality

ML = {"delay_threshold_min": 15, "train_end": "2015-08-31", "valid_end": "2015-10-31"}


def _env(monkeypatch, acc_final=100, **overrides):
    first = dict(total=100, duplicates=0, bad_target=0, bad_split=0, split_mismatch=0,
                 not_in_silver=0, not_completed=0, target_mismatch=0,
                 null_weather=0, bad_rate=0)
    first.update(overrides)
    q1, q2 = Mock(), Mock()
    q1.first.return_value = first
    q2.collect.return_value = [{"step_order": 6, "rows": acc_final}]
    spark = Mock()
    spark.sql.side_effect = [q1, q2]
    p = SimpleNamespace(catalog="tp_vuelos_dev", batch_id="t", start_date="2015-01-01",
                        end_date="2015-01-31", conf={"ml": ML})
    monkeypatch.setattr(ml_quality.F, "current_timestamp", Mock())
    return spark, p


def _results(spark):
    return {row[1]: row for row in spark.createDataFrame.call_args.args[0]}


def test_sin_errores(monkeypatch):
    spark, p = _env(monkeypatch)
    ml_quality.run(spark, p)
    assert all(r[6] for r in _results(spark).values())


def test_warning_no_detiene(monkeypatch):
    spark, p = _env(monkeypatch, null_weather=5)
    ml_quality.run(spark, p)
    assert _results(spark)["ml_clima_con_nulos"][6] is False


def test_error_critico_detiene(monkeypatch):
    spark, p = _env(monkeypatch, duplicates=3)
    with pytest.raises(RuntimeError):
        ml_quality.run(spark, p)


def test_registro_de_filas_que_no_cierra_detiene(monkeypatch):
    spark, p = _env(monkeypatch, acc_final=90)
    with pytest.raises(RuntimeError):
        ml_quality.run(spark, p)