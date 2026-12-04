"""
Entrenamiento del modelo predictivo (CRISP-DM: Modelado + Evaluacion).

Problema: clasificacion supervisada multiclase.
Objetivo: predecir el grupo de audiencia de un titulo (Ninos / Adolescentes / Adultos)
          a partir de su descripcion, generos, tipo, anio de estreno y duracion.

Se comparan dos modelos y se guarda el mejor (segun F1-macro) en models/.

Uso:
    python src/ml/train.py
"""
from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import joblib
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import RandomForestClassifier
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, classification_report, confusion_matrix, f1_score
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

try:  # MLOps: experiment tracking is optional so the script also runs without MLflow
    import mlflow
    import mlflow.sklearn
except ImportError:  # pragma: no cover - depends on the environment
    mlflow = None

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "data" / "processed" / "catalog_clean.parquet"
MODELS = ROOT / "models"

TARGET = "audience"
CLASSES = ["Ninos", "Adolescentes", "Adultos"]
TEXT_COLS = ["description", "listed_in"]
FEATURES = ["description", "listed_in", "type", "release_year", "duration_value"]
MLFLOW_EXPERIMENT = os.getenv("MLFLOW_EXPERIMENT_NAME", "streaming-audience")
SKOPS_TRUSTED_TYPES = ["sklearn.tree._tree.Tree"]


def setup_mlflow() -> bool:
    """Enable MLflow tracking when the library is installed.

    The tracking server is taken from MLFLOW_TRACKING_URI (e.g. http://mlflow:5000 inside
    the Airflow stack); without it MLflow stores runs locally in the working directory.
    """
    if mlflow is None:
        print("[MLflow] not installed -> experiment tracking skipped (pip install mlflow)")
        return False
    mlflow.set_experiment(MLFLOW_EXPERIMENT)
    print(f"[MLflow] tracking URI: {mlflow.get_tracking_uri()} | experiment: {MLFLOW_EXPERIMENT}")
    return True


def log_run(name: str, pipe: Pipeline, clf, metrics: dict, n_train: int, n_test: int) -> None:
    """Log one candidate model (params, metrics and the fitted pipeline) as an MLflow run."""
    with mlflow.start_run(run_name=name):
        mlflow.set_tags({"model_family": name, "target": TARGET})
        mlflow.log_params({k: v for k, v in clf.get_params().items() if v is not None})
        mlflow.log_params({"n_train": n_train, "n_test": n_test, "tfidf_max_features": 5000})
        mlflow.log_metrics(metrics)
        # MLflow >= 3.18 serializes with skops; the RandomForest node storage (Tree) must be trusted
        # explicitly. Safe here: the model is produced by this same script, not loaded from outside.
        mlflow.sklearn.log_model(pipe, name="model", skops_trusted_types=SKOPS_TRUSTED_TYPES)


def build_text(df: pd.DataFrame) -> pd.Series:
    """Une descripcion y generos en un solo campo de texto."""
    return df["description"].fillna("") + " " + df["listed_in"].fillna("")


def make_preprocessor() -> ColumnTransformer:
    return ColumnTransformer([
        ("text", TfidfVectorizer(max_features=5000, ngram_range=(1, 2), stop_words="english",
                                 sublinear_tf=True), "text"),
        ("cat", OneHotEncoder(handle_unknown="ignore"), ["type"]),
        ("num", StandardScaler(), ["release_year", "duration_value"]),
    ])


def prepare(df: pd.DataFrame) -> pd.DataFrame:
    X = df[FEATURES].copy()
    X["text"] = build_text(X)
    X["release_year"] = X["release_year"].astype(float)
    X["duration_value"] = X["duration_value"].astype(float).fillna(X["duration_value"].astype(float).median())
    return X[["text", "type", "release_year", "duration_value"]]


def main() -> None:
    MODELS.mkdir(exist_ok=True)
    df = pd.read_parquet(DATA)
    df = df[df[TARGET].isin(CLASSES)].reset_index(drop=True)
    X, y = prepare(df), df[TARGET]
    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, stratify=y, random_state=42)
    print(f"[ML] train={len(X_train)} test={len(X_test)} | distribucion: {y.value_counts().to_dict()}")

    candidates = {
        "logistic_regression": LogisticRegression(max_iter=2000, C=3.0, class_weight="balanced"),
        "random_forest": RandomForestClassifier(n_estimators=200, min_samples_leaf=2, class_weight="balanced",
                                                n_jobs=-1, random_state=42),
    }
    tracking = setup_mlflow()
    results, fitted = {}, {}
    for name, clf in candidates.items():
        pipe = Pipeline([("prep", make_preprocessor()), ("clf", clf)])
        t0 = time.perf_counter()
        pipe.fit(X_train, y_train)
        train_time = time.perf_counter() - t0
        pred = pipe.predict(X_test)
        results[name] = {
            "accuracy": round(accuracy_score(y_test, pred), 4),
            "f1_macro": round(f1_score(y_test, pred, average="macro"), 4),
            "f1_weighted": round(f1_score(y_test, pred, average="weighted"), 4),
            "train_seconds": round(train_time, 2),
        }
        fitted[name] = (pipe, pred)
        print(f"[ML] {name}: {results[name]}")
        if tracking:
            log_run(name, pipe, clf, results[name], len(X_train), len(X_test))

    best = max(results, key=lambda k: results[k]["f1_macro"])
    pipe, pred = fitted[best]
    report = classification_report(y_test, pred, labels=CLASSES, output_dict=True)
    cm = confusion_matrix(y_test, pred, labels=CLASSES).tolist()

    metrics = {
        "trained_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "target": TARGET,
        "classes": CLASSES,
        "n_train": int(len(X_train)),
        "n_test": int(len(X_test)),
        "best_model": best,
        "comparison": results,
        "best_metrics": results[best],
        "classification_report": report,
        "confusion_matrix": cm,
    }
    joblib.dump(pipe, MODELS / "audience_model.joblib", compress=3)
    (MODELS / "metrics.json").write_text(json.dumps(metrics, indent=2))
    print(f"[ML] Mejor modelo: {best} -> guardado en {MODELS / 'audience_model.joblib'}")


if __name__ == "__main__":
    main()
