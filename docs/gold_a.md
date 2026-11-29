# Gold A — Modelo estrella para analítica de puntualidad

## 1. Objetivo y alcance

Gold A publica un modelo dimensional para analizar la puntualidad de vuelos domésticos de Estados Unidos de 2015 por tiempo, aerolínea, aeropuerto de origen, aeropuerto de destino y condiciones meteorológicas. Las consultas analíticas se resuelven exclusivamente con las tablas de Gold, sin consultar Silver.

La implementación utiliza PySpark, Delta Lake y Unity Catalog en Azure Databricks. La validación documentada corresponde al catálogo `tp_vuelos_dev` y al período del 1 al 31 de enero de 2015, ambos inclusive. Los resultados no representan el año completo.

## 2. Arquitectura y granularidad

Silver proporciona los vuelos, las referencias de aerolíneas y aeropuertos y el clima horario conformado. Los feriados federales de Estados Unidos enriquecen la dimensión fecha. Gold A construye las dimensiones antes de la tabla de hechos y ejecuta un control de calidad posteriormente.

``` mermaid
erDiagram
    DIM_DATE ||--o{ FACT_FLIGHTS : date_key
    DIM_AIRLINE ||--o{ FACT_FLIGHTS : airline_key
    DIM_AIRPORT ||--o{ FACT_FLIGHTS : origin_airport_key
    DIM_AIRPORT ||--o{ FACT_FLIGHTS : destination_airport_key
    DIM_WEATHER ||--o{ FACT_FLIGHTS : weather_key
```

El grano de `fact_flights` es **una fila por vuelo programado**, incluidos los cancelados y desviados. Esta decisión permite contabilizar la totalidad de los vuelos, analizar diferentes estados de operación y calcular indicadores con denominadores explícitos.

`dim_airport` es una dimensión de roles: se utiliza dos veces, para origen y destino, sin duplicar los datos de referencia. `dq_results` es una tabla de auditoría y no una dimensión del modelo estrella.

## 3. Tablas y claves

| Tabla | Grano | Clave lógica | Filas de la validación |
|------------------|------------------|------------------|-----------------:|
| `gold.dim_date` | Un día del calendario | `date_key` | 31 |
| `gold.dim_airline` | Una aerolínea | `airline_key` | 14 |
| `gold.dim_airport` | Un código de aeropuerto, más el registro especial | `airport_key` | 323 |
| `gold.dim_weather` | Un aeropuerto y una hora local, más el registro especial | `weather_key` | 37.201 |
| `gold.fact_flights` | Un vuelo programado | `flight_id` | 469.968 |
| `gold.dq_results` | Un resultado de control por lote | `batch_id` y nombre del control como identificadores lógicos | 31 por lote validado |

Las claves de unión de la tabla de hechos son:

| Clave foránea en `fact_flights` | Referencia | Criterio |
|------------------------|------------------------|------------------------|
| `date_key` | `dim_date.date_key` | Fecha del vuelo convertida a entero `yyyyMMdd`. |
| `airline_key` | `dim_airline.airline_key` | Código de aerolínea de Silver. |
| `origin_airport_key` | `dim_airport.airport_key` | Código de origen. |
| `destination_airport_key` | `dim_airport.airport_key` | Código de destino. |
| `weather_key` | `dim_weather.weather_key` | Código de origen y hora local de salida programada, o `__UNKNOWN__`. |

Se conservan códigos naturales de las referencias cuando son adecuados. Las claves temporales y climáticas se construyen de forma determinista para permitir uniones reproducibles. `flight_id` proviene de Silver. La unicidad y la integridad referencial son verificadas mediante el Quality Gate; no se presupone que Delta imponga estas restricciones automáticamente.

### 3.1. Dimensiones

- **Fecha:** calendario diario, año, trimestre, mes, día, día de la semana, fin de semana y feriados federales. Se incluyen los días del intervalo solicitado, aunque no tengan vuelos. La fuente de feriados es Nager.Date.
- **Aerolínea:** código y nombre de la aerolínea.
- **Aeropuerto:** códigos y atributos descriptivos y geográficos disponibles en la referencia. Se incorporan códigos presentes en vuelos pero ausentes de la referencia, con atributos desconocidos y una marca `is_reference` falsa. Se incorpora también `__UNKNOWN__` para códigos nulos o vacíos.
- **Clima:** aeropuerto, instante local de observación, fecha, zona horaria, desplazamiento UTC, temperatura, precipitación, nieve, viento, ráfagas y nubosidad. Se agregan categorías de precipitación y viento. Se excluyen observaciones sin aeropuerto válido o instante local y se incorpora una fila `__UNKNOWN__`.

## 4. Tabla de hechos: medidas e indicadores

| Columna o grupo | Descripción |
|------------------------------------|------------------------------------|
| `flight_count` | Constante 1; permite contabilizar vuelos. |
| `departure_delay_min`, `arrival_delay_min` | Diferencias entre horarios reales y programados, en minutos, según los datos conformados en Silver. Se conservan valores negativos y nulos. |
| `distance_miles` | Distancia en millas. |
| `scheduled_time_min`, `air_time_min`, `taxi_out_min` | Duraciones programada, en vuelo y de rodaje de salida, en minutos. |
| `scheduled_departure_min`, `scheduled_arrival_min`, `scheduled_departure_local` | Atributos de programación temporal. |
| `is_cancelled`, `is_diverted` | Indicadores del estado final del vuelo. |
| `is_arrival_delayed_15` | Indicador booleano de demora de llegada de al menos 15 minutos; nulo cuando el vuelo no es evaluable. |
| `cancellation_reason` | Motivo de cancelación cuando está disponible. |
| `air_system_delay_min`, `security_delay_min`, `airline_delay_min`, `late_aircraft_delay_min`, `weather_delay_min` | Causas de retraso informadas por la fuente. |
| `flight_id`, `flight_date`, `flight_number`, `tail_number` | Identificación y atributos del vuelo. |
| `_batch_id`, `_source_file`, `_ingested_at` | Trazabilidad heredada de Silver. |

El indicador `is_arrival_delayed_15` se calcula así:

- `TRUE`: vuelo no cancelado ni desviado, con retraso de llegada disponible y mayor o igual a 15 minutos.
- `FALSE`: vuelo evaluable con retraso inferior a 15 minutos.
- `NULL`: vuelo cancelado, desviado o sin retraso de llegada evaluable.

Se conserva el valor nulo para no confundir un vuelo no evaluable con uno puntual. Las medidas temporales se promedian únicamente cuando están disponibles; no se imputan retrasos con cero. Los indicadores booleanos no son medidas aditivas por sí mismos y las tasas deben recalcularse a partir de numeradores y denominadores, no promediar porcentajes sin ponderación.

## 5. Tratamiento del clima

La clave climática se forma como `airport_code|yyyyMMddHHmmss`. La tabla de hechos utiliza el aeropuerto de origen y la hora local de salida programada truncada a la hora; por ejemplo, un vuelo de JFK programado a las 10:35 se vincula con `JFK|20150101100000` si corresponde al 1 de enero de 2015. Las transformaciones fijan la zona horaria de sesión de Spark en UTC para tratar de forma consistente los timestamps locales ya conformados. No se interpreta esa hora local como un instante UTC real.

Se eligieron categorías discretas para facilitar agrupaciones analíticas interpretables. Son umbrales de diseño del grupo, no una clasificación meteorológica universal.

| Precipitación (mm)      | Categoría  |
|-------------------------|------------|
| Nula, NaN o negativa    | `unknown`  |
| Igual a 0               | `none`     |
| Mayor a 0 y menor a 2,5 | `light`    |
| Desde 2,5 y menor a 7,5 | `moderate` |
| Mayor o igual a 7,5     | `heavy`    |

| Velocidad del viento (km/h) | Categoría  |
|-----------------------------|------------|
| Nula, NaN o negativa        | `unknown`  |
| Desde 0 y menor a 20        | `light`    |
| Desde 20 y menor a 40       | `moderate` |
| Mayor o igual a 40          | `strong`   |

Si no existe una observación para la clave candidata, se utiliza `__UNKNOWN__`. Si existe la observación pero falta una variable climática, se conserva la fila y se categoriza ese atributo como `unknown`. Así se distingue la ausencia de una observación de la ausencia de un atributo.

La consigna limita la extracción climática a los 50 aeropuertos de origen con más vuelos para reducir el costo de llamadas. La cobertura incompleta no debe eliminar vuelos del producto analítico.

| Cobertura climática, enero 2015 |  Vuelos | Porcentaje |
|---------------------------------|--------:|-----------:|
| Con observación asociada        | 379.499 |    80,75 % |
| Sin observación asociada        |  90.469 |    19,25 % |
| Total                           | 469.968 |      100 % |

El clima de Open-Meteo proviene de reanálisis ERA5 y aproxima las condiciones de la zona del aeropuerto. La precipitación y la nieve corresponden a la acumulación de la hora anterior a la marca temporal de la observación. La vinculación a la hora truncada es una aproximación horaria, no una medición exacta en el instante de salida.

## 6. Calidad de datos

El módulo `src/vuelos/gold/quality.py` ejecuta controles sobre las dimensiones, la tabla de hechos, la integridad referencial y la conciliación con Silver. Los resultados se registran en `gold.dq_results` por lote. Los controles críticos fallidos generan una excepción y las advertencias no bloquean la ejecución. La orquestación debe respetar ese estado para impedir el avance ante errores críticos.

En la ejecución de enero de 2015:

| Control o métrica                  | Resultado |
|------------------------------------|----------:|
| Controles ejecutados               |        31 |
| Controles críticos aprobados       |  29 de 29 |
| Controles de advertencia aprobados |    1 de 2 |
| Advertencias no aprobadas          |         1 |
| Vuelos en Gold                     |   469.968 |
| Identificadores únicos             |   469.968 |
| Identificadores nulos              |         0 |
| Vuelos cancelados                  |    11.982 |
| Vuelos desviados                   |       973 |

Los controles críticos de unicidad, no nulidad de claves, integridad referencial, conservación de vuelos y consistencia de indicadores fueron aprobados. La advertencia no aprobada corresponde a los 90.469 vuelos sin observación climática asociada. Se mantienen en Gold con la clave especial, por lo que no constituyen una violación referencial.

## 7. Consultas analíticas

Los archivos se encuentran en `sql/gold_a/`. Las consultas usan el esquema `gold` del catálogo seleccionado en la sesión, sin fijar el catálogo de desarrollo en el código. Se ejecutaron en Databricks y se exportaron los resultados a CSV como evidencias del período validado.

### 7.1. Tasa de demora de llegada por aerolínea y mes

Archivo: [`01_delay_rate_by_airline_month.sql`](../sql/gold_a/01_delay_rate_by_airline_month.sql).

Se unen `fact_flights`, `dim_date` y `dim_airline`. Se agrupa por año, mes y aerolínea. La tasa es 100 multiplicado por la cantidad de vuelos con `is_arrival_delayed_15 = TRUE`, dividido por la cantidad de vuelos con ese indicador no nulo. El denominador excluye vuelos cancelados, desviados y sin retraso evaluable. Si no hay vuelos evaluables, la tasa queda nula.

| Métrica                           | Enero de 2015 |
|-----------------------------------|--------------:|
| Aerolíneas                        |            14 |
| Vuelos programados                |       469.968 |
| Vuelos evaluables                 |       457.013 |
| Vuelos demorados 15 minutos o más |        95.951 |
| Vuelos no evaluables              |        12.955 |
| Tasa global ponderada             |       21,00 % |

La mayor tasa observada fue la de American Eagle Airlines (MQ), 34,45 %, y la menor la de Delta Air Lines (DL), 12,86 %. La tasa global se calculó a partir de los totales, no como promedio simple de las tasas de las aerolíneas.

### 7.2. Demora de salida por condiciones climáticas

Archivo: [`02_departure_delay_by_weather.sql`](../sql/gold_a/02_departure_delay_by_weather.sql).

Una CTE identifica los diez aeropuertos de origen con más vuelos programados, excluyendo el código especial desconocido. Se unen la tabla de hechos, la dimensión aeropuerto y la dimensión clima. Se calcula el promedio de `departure_delay_min` por aeropuerto y combinación de categorías, incluyendo los valores negativos y excluyendo solo los retrasos nulos del promedio. Se mantienen categorías desconocidas si existen.

| Métrica                               | Enero de 2015 |
|---------------------------------------|--------------:|
| Aeropuertos                           |            10 |
| Combinaciones aeropuerto-clima        |            42 |
| Vuelos programados                    |       171.655 |
| Vuelos evaluables para la salida      |       168.580 |
| Vuelos no evaluables para la salida   |         3.075 |
| Retraso promedio ponderado aproximado |     11,08 min |

Los diez aeropuertos fueron ATL, ORD, DFW, LAX, DEN, IAH, PHX, SFO, LAS y MCO. El mayor promedio por combinación fue ORD con precipitación ligera y viento moderado (62,63 minutos; 1.022 vuelos evaluables). Este resultado refleja una asociación, no una relación causal. Debe interpretarse junto con el tamaño del grupo. El promedio global es aproximado porque se deriva de promedios exportados con dos decimales.

### 7.3. Diez rutas con mayor demora promedio de llegada

Archivo: [`03_routes_highest_arrival_delay.sql`](../sql/gold_a/03_routes_highest_arrival_delay.sql).

Se vincula dos veces `dim_airport` para obtener origen y destino. La ruta es direccional. Se consideran rutas con al menos 1.000 vuelos programados y al menos un vuelo evaluable. El promedio se calcula únicamente sobre vuelos evaluables para la llegada, conservando retrasos negativos. Se excluyen códigos de origen o destino desconocidos. El ranking utiliza el promedio sin redondear, con un máximo de diez resultados.

| Origen | Destino | Programados | Evaluables | No evaluables | Promedio (min) |
|--------|---------|------------:|-----------:|--------------:|---------------:|
| LAX    | SFO     |       1.099 |      1.067 |            32 |           5,80 |
| SFO    | LAX     |       1.112 |      1.082 |            30 |           4,17 |
| LAX    | JFK     |       1.144 |      1.084 |            60 |           3,62 |
| JFK    | LAX     |       1.144 |      1.082 |            62 |          -7,98 |

La consulta devolvió cuatro rutas en enero, por el umbral de elegibilidad aplicado. No se redujo el mínimo exigido para forzar diez resultados. El promedio negativo de JFK a LAX indica llegada anticipada en promedio.

## 8. Pruebas automatizadas

Las transformaciones se prueban localmente con Pytest y PySpark utilizando datos sintéticos. Las pruebas del Quality Gate simulan las respuestas de Spark para verificar la lógica de decisión sin acceder a Azure.

| Archivo                         | Pruebas aprobadas |
|---------------------------------|------------------:|
| `tests/test_gold_dimensions.py` |            9 de 9 |
| `tests/test_gold_flights.py`    |            4 de 4 |
| `tests/test_gold_weather.py`    |            7 de 7 |
| `tests/test_gold_quality.py`    |            3 de 3 |
| Total Gold A                    |          23 de 23 |

La ejecución conjunta con las dos pruebas de Silver obtuvo 25 de 25 pruebas aprobadas en 6,23 segundos en el entorno local de desarrollo.

``` bash
python -m pytest -v
```

Se cubren calendario y feriados, claves, atributos, valores desconocidos, límites de categorías climáticas, conservación de vuelos, vinculación climática, indicador de puntualidad y comportamiento ante errores críticos o advertencias. Las pruebas simuladas del Quality Gate no sustituyen la ejecución de los controles SQL y la escritura Delta reales, verificadas para el lote de enero. No se ha medido cobertura de código ni probado exhaustivamente todos los escenarios.

## 9. Ejecución y organización del código

| Ruta | Responsabilidad |
|------------------------------------|------------------------------------|
| `src/vuelos/gold/dimensions.py` | Dimensiones fecha, aerolínea y aeropuerto. |
| `src/vuelos/gold/weather.py` | Dimensión clima. |
| `src/vuelos/gold/flights.py` | Tabla de hechos. |
| `src/vuelos/gold/quality.py` | Controles de calidad. |
| `notebooks/gold/` | Puntos de entrada para ejecutar las transformaciones y controles. |
| `sql/gold_a/` | Consultas analíticas. |
| `tests/test_gold_*.py` | Pruebas de Gold A. |


### 9.1. Requisitos previos

- Disponer de las tablas Silver conformadas.
- Disponer de los datos de feriados federales utilizados por el modelo.
- Configurar el catálogo, el rango temporal y el identificador del lote.
- Contar con permisos de lectura sobre Silver y escritura sobre Gold.
- Tener el repositorio de GitHub sincronizado con Databricks.

### 9.2. Orden de ejecución

Los notebooks de Gold A deben ejecutarse respetando las siguientes dependencias:

| Orden | Notebook | Función |
|---|---|---|
| 1 | `01a-gold_dimensions.ipynb` | Construcción de las dimensiones fecha, aerolínea y aeropuerto. |
| 2 | `01b-gold_weather.ipynb` | Construcción de la dimensión climática. |
| 3 | `02-gold_fact_flights.ipynb` | Construcción de la tabla de hechos. |
| 4 | `03-gold_quality_gate.ipynb` | Validación de calidad e integridad referencial. |

Los primeros dos notebooks pueden ejecutarse en paralelo, ya que no presentan dependencias entre sí. La tabla de hechos se construye después de las dimensiones y el Quality Gate se ejecuta al finalizar las transformaciones.

Ante el incumplimiento de un control crítico, la ejecución debe detenerse. Las advertencias se registran sin bloquear el procesamiento.

### 9.3. Ejecución de las consultas analíticas

Una vez aprobado el Quality Gate:

1. Ingresar al Editor SQL de Databricks.
2. Seleccionar el catálogo correspondiente al entorno.
3. Seleccionar el esquema `gold`.
4. Seleccionar un SQL Warehouse disponible.
5. Ejecutar las tres consultas almacenadas en `sql/gold_a/`.
6. Exportar los resultados como evidencia de ejecución.

### 9.4. Estrategia de escritura y reprocesamiento
La tabla de hechos usa escritura Delta `overwrite` con `replaceWhere` para reemplazar el intervalo solicitado; las dimensiones se reconstruyen con sobrescritura y los resultados de calidad se reemplazan por lote. Esto busca evitar duplicaciones al repetir el mismo intervalo. Antes de afirmar que la carga de intervalos diferentes conserva un modelo histórico completo, debe verificarse que las dimensiones reconstruidas cubran todos los hechos retenidos, particularmente fecha y clima. La estrategia de carga multirango y su orquestación integral requieren validación grupal.

## 10. Limitaciones y próximos pasos

- Las evidencias corresponden a enero de 2015. Se deben actualizar los resultados cuando se procese el rango definitivo acordado por el grupo.
- La cobertura meteorológica es parcial y depende de los aeropuertos y observaciones disponibles. No se imputan valores meteorológicos ni retrasos faltantes.
- Las categorías meteorológicas discretizan variables continuas; otras elecciones de umbrales podrían cambiar las agrupaciones.
- Los análisis describen asociaciones y no establecen causalidad.
- Los CSV exportados permiten verificar consistencia interna y resultados observados, pero no reproducir todos los agregados a partir de las filas originales por sí solos.
- Pendiente: publicar y verificar los comentarios descriptivos de las tablas en Unity Catalog; verificar permisos de lectura sobre Gold para la identidad de la cátedra; integrar Gold A con el Job completo y con la rama principal; actualizar las evidencias del período definitivo.

## 11. Fuentes

- Kaggle: *2015 Flight Delays and Cancellations* (vuelos, aerolíneas y aeropuertos).
- Open-Meteo Historical Weather API: <https://archive-api.open-meteo.com/v1/archive>. Atribución solicitada por la consigna: Zippenfenig, P. (2023), Open-Meteo.com Weather API; datos ERA5 del Copernicus Climate Change Service.
- Nager.Date: <https://date.nager.at/api/v3/PublicHolidays/2015/US> (feriados federales).