from unittest.mock import MagicMock
from vuelos import audit


def test_log_event_arma_la_fila_y_escribe_en_el_log():
    spark = MagicMock()
    audit.log_event(spark, "cat", "b1", "kaggle", "flights.csv", "OK", 100, "msg")
    fila = spark.createDataFrame.call_args.args[0][0]
    assert fila[:6] == ("b1", "kaggle", "flights.csv", "OK", 100, "msg")
    escritura = spark.createDataFrame.return_value.write
    escritura.mode.assert_called_once_with("append")
    escritura.mode.return_value.saveAsTable.assert_called_once_with("cat.bronze.ingestion_log")