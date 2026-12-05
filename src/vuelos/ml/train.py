"""Modelo base (opcional): predice si un vuelo llega con 15 minutos o más de retraso.

Se entrena con la partición `train` de gold.ml_flight_delay_training y se informan
las métricas sobre `validation` y `test`. Es un modelo de referencia, no optimizado.
"""
from pyspark.sql import functions as F

TARGET = "target_arrival_delayed_15"
SPLIT = "split"
NO_PREDICTORAS = ["flight_id", "flight_date", SPLIT, TARGET]
# destination_airport se omite por su alta cardinalidad; la tasa histórica de la ruta la resume.
OMITIDAS = ["destination_airport"]
CATEGORICAS = ["airline_code", "origin_airport"]
EXPERIMENT = "/Shared/tp_vuelos_delay_baseline"


def feature_columns(columns):
    """Predictoras: todo menos identificadores, partición, objetivo y columnas omitidas."""
    excluir = set(NO_PREDICTORAS + OMITIDAS)
    return [c for c in columns if c not in excluir]


def run(spark, p):
    import mlflow
    import mlflow.sklearn
    from sklearn.ensemble import HistGradientBoostingClassifier
    from sklearn.metrics import average_precision_score, roc_auc_score

    sdf = (spark.table(f"{p.catalog}.gold.ml_flight_delay_training")
           .where(F.col("flight_date").between(p.start_date, p.end_date)))
    feats = feature_columns(sdf.columns)
    cols = [F.col(c).cast("string").alias(c) if c in CATEGORICAS else F.col(c).cast("float").alias(c)
            for c in feats]
    pdf = sdf.select(F.col(SPLIT), F.col(TARGET).cast("int").alias(TARGET), *cols).toPandas()
    for c in CATEGORICAS:
        pdf[c] = pdf[c].astype("category")

    parts = {s: pdf[pdf[SPLIT] == s] for s in ("train", "validation", "test")}
    if any(len(v) == 0 for v in parts.values()):
        raise ValueError(f"Hay una partición vacía: { {k: len(v) for k, v in parts.items()} }. "
                         "¿El rango de fechas cubre el año completo?")

    model = HistGradientBoostingClassifier(
        max_iter=100, categorical_features="from_dtype", early_stopping=False, random_state=42)
    model.fit(parts["train"][feats], parts["train"][TARGET])

    metrics = {}
    for name in ("validation", "test"):
        part = parts[name]
        score = model.predict_proba(part[feats])[:, 1]
        metrics[f"{name}_roc_auc"] = float(roc_auc_score(part[TARGET], score))
        metrics[f"{name}_pr_auc"] = float(average_precision_score(part[TARGET], score))
        metrics[f"{name}_positive_rate"] = float(part[TARGET].mean())

    mlflow.set_experiment(EXPERIMENT)
    with mlflow.start_run(run_name=f"baseline-{p.batch_id}"):
        mlflow.log_params({"model": "HistGradientBoostingClassifier", "max_iter": 100,
                           "n_features": len(feats), "catalog": p.catalog,
                           "train_rows": len(parts["train"]), "test_rows": len(parts["test"])})
        mlflow.log_metrics(metrics)
        mlflow.sklearn.log_model(model, name="model")

    for k, v in metrics.items():
        print(f"{k}: {v:.4f}")
    return metrics