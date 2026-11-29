
-- Gold A - Documentacion de tablas en Unity Catalog.
-- Seleccionar el catalogo correspondiente antes de ejecutar.

COMMENT ON TABLE gold.dim_date IS
'Dimension temporal con una fila por fecha. Contiene atributos de calendario, fines de semana y feriados federales de Estados Unidos. Su clave es date_key, con formato yyyyMMdd.';

COMMENT ON TABLE gold.dim_airline IS
'Dimension de aerolineas con una fila por codigo de aerolinea. Permite analizar la puntualidad de los vuelos por empresa. Su clave es airline_key.';

COMMENT ON TABLE gold.dim_airport IS
'Dimension de aeropuertos utilizada para identificar el origen y destino de los vuelos. Contiene atributos descriptivos y geograficos, codigos sin referencia y un registro especial __UNKNOWN__. Su clave es airport_key.';

COMMENT ON TABLE gold.dim_weather IS
'Dimension meteorologica con una fila por aeropuerto y hora de observacion, mas un registro especial __UNKNOWN__. Contiene variables climaticas y categorias de precipitacion y viento. Su clave es weather_key.';

COMMENT ON TABLE gold.fact_flights IS
'Tabla de hechos del modelo estrella de Gold A, con una fila por vuelo programado. Incluye vuelos cancelados y desviados, claves dimensionales, medidas operativas e indicadores de puntualidad. Su clave es flight_id.';

COMMENT ON TABLE gold.dq_results IS
'Registro de resultados de los controles de calidad de Gold A por lote. Incluye controles criticos, advertencias, cantidades evaluadas e incumplimientos. Los errores criticos detienen la ejecucion del Quality Gate.';
