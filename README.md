# flight-delays-lakehouse

Pipeline Medallion de punta a punta en Azure Databricks (PySpark, Delta Lake, Unity Catalog y Lakeflow Jobs) sobre los vuelos domésticos de EE.UU. de 2015. Produce un modelo estrella para analítica de puntualidad y una tabla de entrenamiento para ML sin fuga de información, enriquecidos con clima horario y feriados federales.

## Arquitectura

```mermaid
flowchart LR
  subgraph Fuentes
    K["Kaggle 2015: vuelos, aerolíneas, aeropuertos"]
    W["Open-Meteo: clima horario"]
    H["Nager.Date: feriados"]
  end
  subgraph Bronze
    B1["flights_raw, airlines_raw, airports_raw"]
    B2["weather_raw"]
    B3["holidays_raw"]
  end
  subgraph Silver
    S1["flights, airlines, airports"]
    S2["weather_hourly"]
    S3["holidays"]
  end
  subgraph Gold
    G1["dim_date, dim_airline, dim_airport, dim_weather"]
    G2["fact_flights"]
    G3["ml_flight_delay_training, ml_row_accounting"]
  end
  K --> B1
  W --> B2
  H --> B3
  B1 --> S1
  B2 --> S2
  B3 --> S3
  S1 --> G1
  S2 --> G1
  S3 --> G1
  G1 --> G2
  S1 --> G2
  S1 --> G3
  S2 --> G3
  S3 --> G3
```

| Capa | Qué hace | Tablas |
|---|---|---|
| Bronze | Copia fiel de las fuentes con trazabilidad (`_batch_id`, `_ingested_at`, archivo de origen). Las filas CSV malformadas van a `rejected_records` y cada ingesta queda en `ingestion_log`. | `flights_raw`, `airlines_raw`, `airports_raw`, `weather_raw`, `holidays_raw` |
| Silver | Tipado, normalización de códigos, horas `HHMM` a minutos, `flight_id` determinístico, clima explotado a una fila por aeropuerto y hora. Termina con un quality gate. | `flights`, `airlines`, `airports`, `weather_hourly`, `holidays`, `dq_results` |
| Gold A | Modelo estrella para analítica. | `dim_date`, `dim_airline`, `dim_airport`, `dim_weather`, `fact_flights` |
| Gold B | Tabla de ML y su registro de filas. | `ml_flight_delay_training`, `ml_row_accounting` |

## Estructura del repo

- `notebooks/<capa>/`: puntos de entrada delgados, uno por tarea del Job. El prefijo numérico ordena la ejecución; una letra (`01a`, `01b`) indica tareas independientes que corren en paralelo, y un número distinto indica dependencia.
- `src/vuelos/<capa>/`: la lógica, en módulos importables y con tests. Cada módulo expone `run(spark, params)`.
- `conf/base.yml`: configuración (APIs, umbrales, cortes temporales de ML). Sin valores fijos en el código.
- `sql/gold_a/`: las tres consultas analíticas del modelo estrella.
- `tests/`: pruebas automatizadas con `pytest`.
- `docs/`: documentación técnica.

## Parámetros

Todos los notebooks leen los mismos widgets, que el Job pisa al ejecutarse.

| Parámetro | Valor de producción | Para qué sirve |
|---|---|---|
| `catalog` | `tp_vuelos` | Catálogo de destino. Es lo único que cambia entre entornos. |
| `start_date`, `end_date` | `2015-01-01`, `2015-12-31` | Rango a procesar. Las escrituras reemplazan solo ese rango (`replaceWhere`). |
| `batch_id` | `{{job.run_id}}` | Identificador del lote, común a todas las tareas. Un repair run conserva el mismo. |
| `env` | `prod` | Elige un `conf/<env>.yml` opcional que se superpone a `base.yml`. |
| `raw_path` | `/Volumes/tp_vuelos/bronze/raw` | Origen de los archivos crudos, de solo lectura. |
| `catedra_principal` | (vacío) | Si se define, `04-gold_docs` le da lectura sobre Gold. |

## Entornos

Hay una única fuente cruda de solo lectura (el volumen externo `tp_vuelos.bronze.raw`, sobre el contenedor `raw` del data lake) y dos entornos que usan exactamente el mismo código y se distinguen solo por el parámetro `catalog`:

- `tp_vuelos_dev`: desarrollo y pruebas con enero de 2015.
- `tp_vuelos`: corrida final con el año completo. Es el que se entrega.

## Orquestación

El Job `job-vuelos-pipeline` tiene 15 tareas de notebook, con cómputo Serverless y código tomado de la rama `main` de este repo. Corre bajo un service principal, que es también su dueño, para no depender de ninguna persona.

| Etapa | Tareas | Dependencia |
|---|---|---|
| Bronze | `01a-bronze_reference`, `01b-bronze_flights`, `01c-bronze_holidays` en paralelo; luego `02-bronze_weather` | `02` necesita vuelos y aeropuertos |
| Silver | `01a-silver_reference`, `01b-silver_flights`, `01c-silver_weather`, `01d-silver_holidays`; luego `02-silver_quality_gate` | Cada una depende de su Bronze; el gate, de las cuatro |
| Gold | `01a-gold_dimensions`, `01b-gold_weather`, `01c-gold_ml_training`; luego `02-gold_fact_flights`; luego `03-gold_quality_gate`; luego `04-gold_docs` | `02` necesita dimensiones y clima; `03`, hechos y tabla de ML |

Configuración del Job:
- Reintentos y timeout por tarea, ajustados a lo que dura cada una; los quality gates no reintentan.
- Notificaciones por correo ante fallas, y umbral de aviso por duración total.
- Una sola ejecución concurrente.
- Trigger programado mensual, dejado en pausa. En producción se usaría un *file arrival trigger* sobre el volumen `raw`, porque los archivos llegan de forma irregular y así el Job arranca cuando hay datos y no por reloj.
- Acceso mediante un grupo del equipo; ningún permiso se asigna persona por persona.

Si una tarea falla, las que dependen de ella quedan como *Upstream failed* y un **repair run** reejecuta solo las fallidas y las bloqueadas, sin repetir lo que ya salió bien.

## Calidad de datos

Cada capa escribe sus controles en una tabla `dq_results` con el `batch_id` del lote. Hay dos severidades:
- `critical`: si falla, el notebook levanta un error y el Job se corta.
- `warning`: se registra pero no corta (por ejemplo, aeropuertos sin coordenadas, o vuelos sin clima).

El gate de Silver verifica claves únicas, fechas no nulas, integridad con las aerolíneas, distancias positivas y 24 horas de clima por día. El de Gold verifica claves y llaves foráneas, que no se pierdan vuelos, desvíos ni cancelaciones, y los controles específicos de la tabla de ML.

## Idempotencia

Todas las etapas se pueden reejecutar sin duplicar datos: las tablas particionadas se escriben con `replaceWhere` sobre el rango del lote; feriados y clima borran lo del mismo año o rango antes de insertar; y el clima no vuelve a pedir a la API los aeropuertos ya cargados para ese rango.

## Gold B: tabla de ML

`gold.ml_flight_delay_training` tiene una fila por vuelo completado (ni cancelado ni desviado, con retraso de llegada conocido) y con clima en el aeropuerto de origen. El objetivo es `target_arrival_delayed_15`: llegada con 15 minutos o más de retraso.

- **Sin fuga de información:** solo usa datos disponibles antes de la salida programada. Se excluyen las columnas que se conocen después del vuelo (retrasos de salida y de llegada, tiempos de rodaje, causas de demora).
- **Historial:** tasas de demora de los 30 días anteriores por origen, aerolínea y ruta. La ventana excluye el día del vuelo.
- **Clima:** se toma el de la hora de salida programada en el origen, como si hubiera un pronóstico perfecto. Es una simplificación declarada.
- **Particiones temporales** (train, validación, test) definidas por fecha en `conf/base.yml`, para no mezclar pasado y futuro.
- **`ml_row_accounting`** explica cuántos vuelos entraron y por qué se excluyó el resto, y un control crítico verifica que la cuenta cierre.
- El diccionario de datos está en los comentarios de columna de Unity Catalog, aplicados por `04-gold_docs`.

## Modelo base (opcional)

`notebooks/ml/01-ml_train_baseline` entrena un `HistGradientBoostingClassifier` (scikit-learn)
para predecir si un vuelo llega con 15 minutos o más de retraso. Usa la partición `train` de
`gold.ml_flight_delay_training` y registra parámetros, métricas y modelo en MLflow
(experimento `/Shared/tp_vuelos_delay_baseline`). Se ejecuta a mano, separado del Job de datos.
Se omite `destination_airport` por su alta cardinalidad.

| Partición | ROC-AUC | PR-AUC | Tasa de retrasos |
|---|---|---|---|
| Validación | 0,666 | 0,236 | 13,3 % |
| Test | 0,675 | 0,334 | 18,3 % |

La PR-AUC es ~1,8 veces la tasa base en ambas particiones. Es un baseline: no se ajustó
ni se comparó contra otros modelos.

## Resultados de la corrida final (año 2015, `tp_vuelos`)

| Tabla | Filas |
|---|---|
| `silver.flights` y `gold.fact_flights` | 5.819.079 |
| `silver.weather_hourly` | 438.000 (50 aeropuertos × 365 días × 24 horas) |
| `gold.ml_flight_delay_training` | 4.244.042 |

Duración total de la corrida: 32 minutos con 15 de 15 tareas exitosas. Casi todo es el arranque de Serverless en modo estándar (unos 5 a 7 minutos por etapa); las tareas con cómputo ya caliente tardan segundos.

## Limitaciones conocidas

- El clima se descarga solo para los 50 aeropuertos con más salidas. Cerca del 26 % de los vuelos sale de otros aeropuertos y no tiene clima: se conservan en `fact_flights` (control `vuelos_sin_clima`, de severidad *warning*) pero quedan fuera de la tabla de ML.
- Algunos aeropuertos de la fuente vienen con códigos numéricos en lugar de IATA (octubre a diciembre); se conservan y tienen su registro en `dim_airport`.
- La tabla de ML supone un pronóstico perfecto en la hora de salida programada.
- El modelo es un baseline de referencia, sin ajuste de hiperparámetros ni integración al Job.

## Ejecución local y tests

```
pip install -r requirements.txt
python -m pytest -q
```

Los tests de transformaciones usan Spark local; los que tocan APIs o escrituras usan objetos simulados (*mocks*), así que no necesitan red ni Databricks.

## Ejecución en Databricks

1. Clonar el repo como carpeta Git en el workspace.
2. Ejecutar el Job `job-vuelos-pipeline` con "Run now" (parámetros de producción por defecto), o con "Run now with different parameters" para pruebas, por ejemplo `catalog=tp_vuelos_dev`, `end_date=2015-01-31`, `env=dev`.
3. Las consultas de `sql/gold_a/` no fijan catálogo: ejecutar antes `USE CATALOG <catalogo>;`.

## Fuentes de datos

- Vuelos y aeropuertos 2015: Kaggle, *2015 Flight Delays and Cancellations* (CC0).
- Clima: Zippenfenig, P. (2023). Open-Meteo.com Weather API. Datos de reanálisis ERA5 del Copernicus Climate Change Service.
- Feriados: Nager.Date.

## Documentación técnica

- [Gold A: modelo estrella para analítica de puntualidad](docs/gold_a.md)