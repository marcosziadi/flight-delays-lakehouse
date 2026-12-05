import pytest
from vuelos.utils.timeparse import hhmm_to_minutes


@pytest.mark.parametrize("valor, esperado", [("0", 0), ("5", 5), ("959", 599), ("1430", 870), ("2400", 1440)])
def test_hhmm_a_minutos(spark, valor, esperado):
    df = spark.createDataFrame([(valor,)], "t string")
    assert df.select(hhmm_to_minutes(df.t).alias("m")).first().m == esperado


def test_hhmm_no_numerico_da_nulo(spark):
    df = spark.createDataFrame([("abc",), (None,)], "t string")
    assert [r.m for r in df.select(hhmm_to_minutes(df.t).alias("m")).collect()] == [None, None]