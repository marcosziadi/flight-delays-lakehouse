# flight-delays-lakehouse
Pipeline Medallion en Azure Databricks (PySpark, Delta Lake, Unity Catalog, Lakeflow Jobs) sobre vuelos domésticos de EE.UU. 2015.

## Arquitectura
Bronze (crudo + auditoría) → Silver (limpio + calidad) → Gold A (estrella) y Gold B (ML).
Notebooks por capa en `notebooks/`; la lógica vive en `src/vuelos/`.
Convención: letra (01a, 01b) = tareas paralelas; número distinto = dependencia.

## Cómo ejecutar
1. Clonar el repo como Git folder en Databricks.
2. Parámetros: `catalog`, `start_date`, `end_date`, `batch_id`, `env`, `raw_path`, `catedra_principal`.
3. Orden: Bronze → Silver → `gold/01a`, `01b` → `02` → `03` → `04`.
4. Consultas analíticas en `sql/gold_a/` (ejecutar antes `USE CATALOG <catalogo>;`).

## Tests
`python -m pytest -q`

## Fuentes de datos
Vuelos 2015 (DOT), clima con Open-Meteo (Zippenfenig, 2023; datos ERA5 de Copernicus) y feriados con Nager.Date.

## Documentación técnica
- [Gold A](docs/gold_a.md)