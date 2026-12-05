from types import SimpleNamespace as NS
from unittest.mock import MagicMock, patch
import pytest
from vuelos.silver import quality

P = NS(catalog="cat", start_date="2015-01-01", end_date="2015-01-31", batch_id="b1")


def _spark(fallidos):
    """Spark falso: los checks de `fallidos` devuelven failed=1, el resto 0 (en el orden de CHECKS)."""
    spark = MagicMock()
    respuestas = iter([{"total": 10, "failed": 1 if c[0] in fallidos else 0} for c in quality.CHECKS])
    spark.sql.side_effect = lambda q: NS(first=lambda: next(respuestas))
    return spark


def test_estructura_de_los_checks():
    nombres = [c[0] for c in quality.CHECKS]
    assert len(nombres) == len(set(nombres))
    for _, _, severidad, sql in quality.CHECKS:
        assert severidad in ("critical", "warning")
        assert "total" in sql and "failed" in sql
        sql.format(c="cat", a="2015-01-01", b="2015-01-31")      # no debe fallar por llaves sueltas


def test_todo_en_orden_no_levanta_error():
    with patch("vuelos.silver.quality.F"):
        quality.run(_spark([]), P)


def test_un_warning_fallido_no_corta_el_pipeline():
    with patch("vuelos.silver.quality.F"):
        quality.run(_spark(["aeropuertos_sin_coordenadas"]), P)


def test_un_critical_fallido_corta_el_pipeline():
    with patch("vuelos.silver.quality.F"):
        with pytest.raises(RuntimeError, match="vuelos_pk_unica"):
            quality.run(_spark(["vuelos_pk_unica"]), P)