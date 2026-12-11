"""
API REST del Sistema Inteligente de Analitica de Streaming (FastAPI).

Expone:
  - Estadisticas del catalogo procesado (Parquet) para el dashboard.
  - Busqueda paginada de titulos.
  - Inferencia del modelo de Machine Learning (grupo de audiencia).

Ejecutar en local (desde la raiz del repo):
    uvicorn api.app.main:app --reload
Docs interactivas: http://localhost:8000/docs
"""
from __future__ import annotations

import json
import os
from contextlib import asynccontextmanager
from functools import lru_cache
from pathlib import Path
from typing import Literal

import joblib
import pandas as pd
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

ROOT = Path(__file__).resolve().parents[2]
DATA_PATH = Path(os.getenv("DATA_PATH", ROOT / "data" / "processed" / "catalog_clean.parquet"))
MODEL_PATH = Path(os.getenv("MODEL_PATH", ROOT / "models" / "audience_model.joblib"))
METRICS_PATH = Path(os.getenv("METRICS_PATH", ROOT / "models" / "metrics.json"))
FRONTEND_DIR = Path(os.getenv("FRONTEND_DIR", ROOT / "frontend"))

@asynccontextmanager
async def lifespan(_app: FastAPI):
    # Carga el dataset y el modelo una sola vez al iniciar el proceso. Si se cargaran en la primera
    # peticion, varias peticiones simultaneas importarian scikit-learn a la vez desde distintos hilos
    # (bloqueo de importacion detectado en las pruebas de carga) y la primera respuesta seria lenta.
    if DATA_PATH.exists():
        get_data()
    if MODEL_PATH.exists():
        get_model()
    yield


app = FastAPI(
    title="Streaming Analytics API",
    description="Analitica, ETL y prediccion de contenidos de un catalogo de streaming.",
    version="1.0.0",
    lifespan=lifespan,
)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


# ---------------------------------------------------------------- carga de recursos
@lru_cache
def get_data() -> pd.DataFrame:
    if not DATA_PATH.exists():
        raise HTTPException(503, f"Dataset procesado no encontrado: {DATA_PATH}. Ejecute el ETL.")
    return pd.read_parquet(DATA_PATH)


@lru_cache
def get_model():
    if not MODEL_PATH.exists():
        raise HTTPException(503, f"Modelo no encontrado: {MODEL_PATH}. Ejecute src/ml/train.py.")
    return joblib.load(MODEL_PATH)


def _counts(series: pd.Series, n: int | None = None) -> list[dict]:
    vc = series.value_counts()
    if n:
        vc = vc.head(n)
    return [{"label": str(k), "value": int(v)} for k, v in vc.items()]


# ---------------------------------------------------------------- endpoints
@app.get("/health", tags=["sistema"])
async def health():
    # async: se responde en el bucle de eventos sin esperar turno en el pool de hilos que usan
    # los endpoints pesados, para que las sondas de Kubernetes no fallen cuando la API está saturada.
    return {"status": "ok", "data": DATA_PATH.exists(), "model": MODEL_PATH.exists()}


@app.get("/api/stats/summary", tags=["estadisticas"])
def summary():
    df = get_data()
    return {
        "total_titles": int(len(df)),
        "movies": int((df["type"] == "Movie").sum()),
        "tv_shows": int((df["type"] == "TV Show").sum()),
        "countries": int(df.loc[df["main_country"] != "Desconocido", "main_country"].nunique()),
        "genres": int(df["genres"].str.split("|").explode().nunique()),
        "release_year_min": int(df["release_year"].min()),
        "release_year_max": int(df["release_year"].max()),
        "avg_movie_minutes": round(float(df.loc[df["type"] == "Movie", "duration_value"].mean()), 1),
    }


@app.get("/api/stats/by-year", tags=["estadisticas"])
def by_year():
    df = get_data().dropna(subset=["year_added"])
    pivot = df.groupby(["year_added", "type"]).size().unstack(fill_value=0).sort_index()
    return {
        "years": [int(y) for y in pivot.index],
        "series": {col: [int(v) for v in pivot[col]] for col in pivot.columns},
    }


@app.get("/api/stats/top-genres", tags=["estadisticas"])
def top_genres(n: int = Query(10, ge=1, le=50)):
    return _counts(get_data()["genres"].str.split("|").explode(), n)


@app.get("/api/stats/top-countries", tags=["estadisticas"])
def top_countries(n: int = Query(10, ge=1, le=50)):
    df = get_data()
    return _counts(df.loc[df["main_country"] != "Desconocido", "main_country"], n)


@app.get("/api/stats/ratings", tags=["estadisticas"])
def ratings():
    df = get_data()
    return {"ratings": _counts(df["rating"]), "audience": _counts(df["audience"])}


@app.get("/api/titles", tags=["catalogo"])
def titles(
    q: str | None = Query(None, description="Texto a buscar en titulo, director o reparto"),
    type: Literal["Movie", "TV Show"] | None = None,
    genre: str | None = None,
    page: int = Query(1, ge=1),
    size: int = Query(20, ge=1, le=100),
):
    df = get_data()
    if q:
        mask = (df["title"].str.contains(q, case=False, na=False)
                | df["director"].str.contains(q, case=False, na=False)
                | df["cast"].str.contains(q, case=False, na=False))
        df = df[mask]
    if type:
        df = df[df["type"] == type]
    if genre:
        df = df[df["genres"].str.contains(genre, case=False, na=False, regex=False)]
    total = len(df)
    cols = ["show_id", "type", "title", "director", "main_country", "release_year",
            "rating", "audience", "duration", "listed_in", "description"]
    items = df.sort_values("release_year", ascending=False).iloc[(page - 1) * size: page * size][cols]
    return {"total": total, "page": page, "size": size,
            "items": json.loads(items.to_json(orient="records"))}


class PredictRequest(BaseModel):
    description: str = Field(..., min_length=10, examples=["A group of friends go on an adventure to save their magical forest."])
    listed_in: str = Field(..., examples=["Children & Family Movies, Comedies"])
    type: Literal["Movie", "TV Show"] = "Movie"
    release_year: int = Field(2020, ge=1900, le=2030)
    duration_value: int = Field(90, ge=1, description="Minutos (Movie) o temporadas (TV Show)")


class PredictResponse(BaseModel):
    audience: str
    probabilities: dict[str, float]


@app.post("/api/predict", response_model=PredictResponse, tags=["machine learning"])
def predict(req: PredictRequest):
    model = get_model()
    X = pd.DataFrame([{
        "text": f"{req.description} {req.listed_in}",
        "type": req.type,
        "release_year": float(req.release_year),
        "duration_value": float(req.duration_value),
    }])
    proba = model.predict_proba(X)[0]
    probs = {str(c): round(float(p), 4) for c, p in zip(model.classes_, proba)}
    return {"audience": max(probs, key=probs.get), "probabilities": probs}


@app.get("/api/model/metrics", tags=["machine learning"])
def model_metrics():
    if not METRICS_PATH.exists():
        raise HTTPException(404, "metrics.json no encontrado")
    return json.loads(METRICS_PATH.read_text())


# Sirve el dashboard en "/" cuando se ejecuta sin Nginx (modo local)
if FRONTEND_DIR.exists():
    app.mount("/", StaticFiles(directory=FRONTEND_DIR, html=True), name="frontend")
