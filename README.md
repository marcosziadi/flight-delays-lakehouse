# flight-delays-lakehouse
Pipeline Medallion de punta a punta en Azure Databricks: PySpark, Delta Lake, Unity Catalog y Lakeflow Jobs. Modelo estrella para analítica y dataset de ML sin fuga de información para predecir retrasos en vuelos domésticos de EE.UU. (2015).

## Arquitectura
Bronze (copia fiel + trazabilidad) → Silver (validado y conformado + controles de calidad) → Gold A (modelo estrella) y Gold B (tabla de ML).

- `notebooks/<capa>/`: puntos de entrada delgados, uno por tarea. El prefijo numérico ordena la ejecución; la letra (`01a`, `01b`) indica tareas independientes que pueden correr en paralelo.
- `src/vuelos/<capa>/`: lógica de negocio en módulos importables y con tests.
- `conf/base.yml`: configuración (APIs, umbrales, cortes de particiones de ML). Sin valores fijos en el código.
- `sql/gold_a/`: las tres consultas analíticas del modelo estrella.

## Ejecución
Orden de las tareas:

| Capa | Notebooks | Dependencia |
|---|---|---|
| Bronze | `01a`, `01b`, `01c` en paralelo; luego `02-bronze_weather` | `02` necesita vuelos y aeropuertos |
| Silver | `01a`–`01d` en paralelo; luego `02-silver_quality_gate` | Bronze |
| Gold | `01a`, `01b`, `01c` en paralelo; luego `02-gold_fact_flights`; luego `03-gold_quality_gate`; luego `04-gold_docs` | `02` necesita `dim_weather`; `03` necesita `02` y `01c` |

Parámetros (widgets): `catalog`, `start_date`, `end_date`, `batch_id`, `env`, `raw_path`, `catedra_principal`.
El mismo código corre en cualquier catálogo: `tp_vuelos_dev` para desarrollo (enero de 2015) y `tp_vuelos` para la corrida final con el año completo.

Las consultas de `sql/gold_a/` no fijan catálogo: ejecutar antes `USE CATALOG <catalogo>;`.

## Gold B (tabla de ML)
`gold.ml_flight_delay_training`: una fila por vuelo completado con clima en el origen. Objetivo: llegada con 15 minutos o más de retraso. Solo usa información disponible antes de la salida programada; el historial usa los 30 días anteriores. Particiones temporales (train, validation, test) definidas en `conf/base.yml`. El registro de filas excluidas está en `gold.ml_row_accounting` y el diccionario de datos está en los comentarios de Unity Catalog.

## Tests
python -m pytest -q

## Fuentes de datos
- Vuelos 2015 (Kaggle, CC0).
- Clima: Zippenfenig, P. (2023), Open-Meteo.com Weather API; datos de reanálisis ERA5 del Copernicus Climate Change Service.
- Feriados: Nager.Date.

## Documentación técnica
- [Gold A - Modelo estrella para analítica de puntualidad](docs/gold_a.md)