"""Documentacion de Gold en Unity Catalog: comentarios y permisos."""

TABLES = {
    "dim_date": (
        "Dimension temporal con una fila por fecha. Contiene atributos de calendario, fines de semana y feriados federales de Estados Unidos. Su clave es date_key, con formato yyyyMMdd.",
        {
            "date_key": "Clave sustituta de la fecha con formato yyyyMMdd.",
            "date": "Fecha calendario.",
            "year": "Anio.",
            "quarter": "Trimestre (1 a 4).",
            "month": "Mes (1 a 12).",
            "month_name": "Nombre del mes.",
            "day": "Dia del mes.",
            "day_of_week": "Dia de la semana, de 1 (lunes) a 7 (domingo).",
            "day_name": "Nombre del dia de la semana.",
            "is_weekend": "Verdadero si es sabado o domingo.",
            "is_holiday": "Verdadero si es feriado federal de EE.UU. (fuente: Nager.Date).",
            "holiday_name": "Nombre del feriado; nulo si no es feriado.",
        },
    ),
    "dim_airline": (
        "Dimension de aerolineas con una fila por codigo de aerolinea. Permite analizar la puntualidad de los vuelos por empresa. Su clave es airline_key.",
        {
            "airline_key": "Codigo IATA de la aerolinea (clave).",
            "airline_name": "Nombre de la aerolinea.",
        },
    ),
    "dim_airport": (
        "Dimension de aeropuertos utilizada para identificar el origen y destino de los vuelos. Contiene atributos descriptivos y geograficos, codigos sin referencia y un registro especial __UNKNOWN__. Su clave es airport_key.",
        {
            "airport_key": "Codigo del aeropuerto (clave); __UNKNOWN__ para codigos nulos o vacios.",
            "airport_name": "Nombre del aeropuerto.",
            "city": "Ciudad.",
            "state": "Estado.",
            "country": "Pais.",
            "latitude": "Latitud en grados.",
            "longitude": "Longitud en grados.",
            "has_coordinates": "Verdadero si la referencia trae coordenadas.",
            "is_reference": "Verdadero si el codigo existe en la tabla de referencia; falso si solo aparece en vuelos.",
        },
    ),
    "dim_weather": (
        "Dimension meteorologica con una fila por aeropuerto y hora de observacion, mas un registro especial __UNKNOWN__. Contiene variables climaticas y categorias de precipitacion y viento. Su clave es weather_key.",
        {
            "weather_key": "Clave AEROPUERTO|yyyyMMddHHmmss de la hora local, o __UNKNOWN__.",
            "airport_code": "Codigo del aeropuerto.",
            "observed_at_local": "Instante de observacion en hora local del aeropuerto.",
            "observed_date": "Fecha local de la observacion.",
            "timezone": "Zona horaria del aeropuerto.",
            "utc_offset_seconds": "Desplazamiento respecto de UTC en segundos.",
            "temperature_2m": "Temperatura a 2 m (grados C).",
            "precipitation": "Precipitacion horaria (mm).",
            "snowfall": "Nevada horaria (cm).",
            "wind_speed_10m": "Velocidad del viento a 10 m (km/h).",
            "wind_gusts_10m": "Rafagas a 10 m (km/h).",
            "cloud_cover": "Nubosidad (%).",
            "precipitation_category": "none (0), light (<2.5), moderate (<7.5), heavy, unknown.",
            "wind_category": "light (<20), moderate (<40), strong, unknown.",
        },
    ),
    "fact_flights": (
        "Tabla de hechos del modelo estrella de Gold A, con una fila por vuelo programado. Incluye vuelos cancelados y desviados, claves dimensionales, medidas operativas e indicadores de puntualidad. Su clave es flight_id.",
        {
            "flight_id": "Identificador del vuelo (hash del identificador natural).",
            "date_key": "FK a dim_date.",
            "airline_key": "FK a dim_airline.",
            "origin_airport_key": "FK a dim_airport (origen).",
            "destination_airport_key": "FK a dim_airport (destino).",
            "weather_key": "FK a dim_weather; __UNKNOWN__ si no hay clima.",
            "flight_date": "Fecha del vuelo.",
            "flight_number": "Numero de vuelo.",
            "tail_number": "Matricula de la aeronave.",
            "scheduled_departure_local": "Salida programada en hora local.",
            "flight_count": "Medida aditiva: siempre 1.",
            "distance_miles": "Distancia en millas.",
            "departure_delay_min": "Retraso de salida en minutos (negativo = adelanto).",
            "arrival_delay_min": "Retraso de llegada en minutos (negativo = adelanto).",
            "is_cancelled": "Verdadero si el vuelo fue cancelado.",
            "is_diverted": "Verdadero si el vuelo fue desviado.",
            "is_arrival_delayed_15": "Verdadero si llego con 15 min o mas de retraso; nulo si fue cancelado, desviado o sin dato.",
            "cancellation_reason": "Motivo de cancelacion informado.",
            "scheduled_departure_min": "Salida programada en minutos desde medianoche (hora local).",
            "scheduled_arrival_min": "Llegada programada en minutos desde medianoche (hora local).",
            "scheduled_time_min": "Duracion programada del vuelo en minutos.",
            "air_time_min": "Tiempo en el aire en minutos; nulo si cancelado o desviado.",
            "taxi_out_min": "Minutos de rodaje desde el puerto hasta el despegue.",
            "air_system_delay_min": "Minutos de retraso atribuidos al sistema aereo.",
            "security_delay_min": "Minutos de retraso atribuidos a seguridad.",
            "airline_delay_min": "Minutos de retraso atribuidos a la aerolinea.",
            "late_aircraft_delay_min": "Minutos de retraso por llegada tardia de la aeronave previa.",
            "weather_delay_min": "Minutos de retraso atribuidos al clima, segun el reporte del DOT.",
            "_batch_id": "Identificador del lote de ingesta que cargo el registro.",
            "_source_file": "Archivo de origen del registro.",
            "_ingested_at": "Instante de ingesta en Bronze.",
        },
    ),
    "dq_results": (
        "Registro de resultados de los controles de calidad de Gold A por lote. Incluye controles criticos, advertencias, cantidades evaluadas e incumplimientos. Los errores criticos detienen la ejecucion del Quality Gate.",
        {
            "batch_id": "Identificador del lote evaluado.",
            "check_name": "Nombre del control de calidad.",
            "table_name": "Tabla de Gold sobre la que se ejecuta el control.",
            "severity": "critical (detiene el Quality Gate) o warning.",
            "total_rows": "Filas evaluadas por el control.",
            "failed_rows": "Filas que incumplen el control.",
            "passed": "Verdadero si el control se cumplio.",
            "start_date": "Inicio del rango de fechas del lote.",
            "end_date": "Fin del rango de fechas del lote.",
            "checked_at": "Instante de ejecucion del control.",
        },
    ),
}


def _q(text):
    return text.replace("'", "''")


def run(spark, p):
    """Aplica comentarios de tabla y de columna, y permiso de lectura a la catedra."""
    gold = f"{p.catalog}.gold"
    for table, (table_comment, columns) in TABLES.items():
        spark.sql(f"COMMENT ON TABLE {gold}.{table} IS '{_q(table_comment)}'")
        existing = {c.name for c in spark.table(f"{gold}.{table}").schema}
        for col, text in columns.items():
            if col in existing:
                spark.sql(
                    f"ALTER TABLE {gold}.{table} ALTER COLUMN `{col}` COMMENT '{_q(text)}'"
                )
    if p.catedra_principal:
        who = f"`{p.catedra_principal}`"
        spark.sql(f"GRANT USE CATALOG ON CATALOG {p.catalog} TO {who}")
        spark.sql(f"GRANT USE SCHEMA, SELECT ON SCHEMA {gold} TO {who}")