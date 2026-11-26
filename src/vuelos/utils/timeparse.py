# src/vuelos/utils/timeparse.py
from pyspark.sql import Column, functions as F

def hhmm_to_minutes(col: Column) -> Column:
    """5 -> 5, 1430 -> 870, 2400 -> 1440. Nulo si el valor no es numérico."""
    c = col.cast("int")
    return F.floor(c / 100) * 60 + (c % 100)