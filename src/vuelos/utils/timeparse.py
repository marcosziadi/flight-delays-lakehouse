# src/vuelos/utils/timeparse.py
from pyspark.sql import Column, functions as F

def hhmm_to_minutes(col: Column) -> Column:
    """5 -> 5, 1430 -> 870, 2400 -> 1440. Nulo si el valor no es numérico."""
    digits = F.when(col.cast("string").rlike("^[0-9]+$"), col.cast("int"))
    return F.floor(digits / 100) * 60 + (digits % 100)