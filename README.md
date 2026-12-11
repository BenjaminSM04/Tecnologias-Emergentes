# Sistema Inteligente de Analítica, Procesamiento ETL y Predicción de Contenidos en Streaming

Proyecto Integrador — **Tecnologías Emergentes I** (Cloud Computing, Big Data y Machine Learning)
Universidad Privada del Valle — Ingeniería de Sistemas Informáticos

Prototipo funcional (API Python + frontend) que integra Cloud Computing, Big Data y Machine Learning
para analizar, procesar y predecir contenidos de un catálogo de streaming, aplicando **CRISP-DM**,
**MLOps** y **Arquitectura C4**.

---

## Arquitectura (vista general)

```
 data/raw/netflix_titles.csv
          │
          ▼
 ┌──────────────────┐   Parquet   ┌──────────────────┐        ┌──────────────────────┐
 │ ETL (Pandas)     │────────────▶│ data/processed/  │──────▶ │ Entrenamiento ML     │
 │ ETL (PySpark) *2 │             │ HDFS / Hive   *2 │        │ scikit-learn (+MLflow*3)
 └──────────────────┘             └──────────────────┘        └──────────┬───────────┘
          ▲                                │                             │ models/*.joblib
          │  orquestación                  ▼                             ▼
 ┌──────────────────┐             ┌──────────────────┐   /api   ┌──────────────────┐
 │ Apache Airflow *3│             │ API FastAPI      │◀────────│ Dashboard (Nginx)│
 └──────────────────┘             └──────────────────┘          └──────────────────┘
                    Docker Compose  /  Kubernetes (Minikube) *3
```
`*2` = Persona 2, `*3` = Persona 3 (ver [docs/PLAN_TRABAJO.md](docs/PLAN_TRABAJO.md)).

## Estructura del repositorio

| Carpeta | Contenido | Responsable |
|---|---|---|
| `data/raw/` | Dataset original (7.787 títulos, 12 variables) | Persona 1 |
| `data/processed/` | Dataset limpio en **Parquet** y CSV + `etl_report.json` | Persona 1 |
| `src/etl/` | Pipeline ETL con Pandas | Persona 1 |
| `src/eda/` | Análisis exploratorio (gráficos + reporte) | Persona 1 |
| `src/ml/` | Entrenamiento y evaluación del modelo | Persona 1 |
| `models/` | Modelo entrenado (`audience_model.joblib`) y métricas | Persona 1 |
| `api/` | API REST FastAPI + Dockerfile | Persona 1 |
| `frontend/` | Dashboard interactivo (HTML/JS + Chart.js) + Dockerfile Nginx | Persona 1 |
| `tests/` | Pruebas automáticas de la API | Persona 1 |
| `tests/carga/` | Pruebas de carga y estrés de la API ([README](tests/carga/README.md)) | Todos |
| `spark/` | ETL distribuido con PySpark | Persona 2 |
| `hadoop/` | HDFS + Hive (docker-compose) y consultas HiveQL | Persona 2 |
| `airflow/` | DAGs de orquestación | Persona 3 |
| `k8s/` | Manifiestos Kubernetes / Minikube, HPA, PDB y pruebas de fallos (`k8s/pruebas/`) | Persona 3 |
| `docs/` | EDA, plan de trabajo, diagramas C4 | Todos |
| `evidencias/` | Capturas de ejecución | Todos |

## Ejecución rápida

### Opción A — Local (Python 3.11+)

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

```bash
python src/etl/etl_pandas.py   # 1. ETL  -> data/processed/catalog_clean.parquet
python src/eda/eda.py          # 2. EDA  -> docs/eda/
python src/ml/train.py         # 3. ML   -> models/audience_model.joblib
```

```bash
uvicorn api.app.main:app --reload   # 4. API + dashboard
```

- Dashboard: http://localhost:8000
- Documentación interactiva de la API (Swagger): http://localhost:8000/docs

```bash
pytest -q   # pruebas
```

### Opción B — Docker Compose

```bash
docker compose up --build
```

- Dashboard: http://localhost:8080
- API: http://localhost:8000/docs

## Endpoints de la API

| Método | Ruta | Descripción |
|---|---|---|
| GET | `/health` | Estado del servicio, dataset y modelo |
| GET | `/api/stats/summary` | KPIs del catálogo |
| GET | `/api/stats/by-year` | Títulos agregados por año y tipo |
| GET | `/api/stats/top-genres?n=10` | Géneros más frecuentes |
| GET | `/api/stats/top-countries?n=10` | Países con más títulos |
| GET | `/api/stats/ratings` | Distribución de rating y grupo de audiencia |
| GET | `/api/titles?q=&type=&genre=&page=&size=` | Búsqueda paginada del catálogo |
| POST | `/api/predict` | Predicción del grupo de audiencia |
| GET | `/api/model/metrics` | Métricas del modelo entrenado |

Ejemplo de predicción:

```bash
curl -X POST http://localhost:8000/api/predict -H "Content-Type: application/json" -d '{"description":"A detective hunts a brutal serial killer in a dark city.","listed_in":"Crime TV Shows, Thrillers","type":"TV Show","release_year":2019,"duration_value":2}'
```

## Dataset

- Fuente: catálogo público de títulos de Netflix (Kaggle / TidyTuesday 2021-04-20).
- **7.787 registros** (> 3.000 requeridos), 12 variables: `show_id, type, title, director, cast, country, date_added, release_year, rating, duration, listed_in, description`.
- El ETL agrega 12 variables derivadas: `year_added, month_added, content_age_years, duration_value, duration_unit, genres, main_genre, n_genres, main_country, n_cast, audience, description_len`.
- Si se usa la versión de Kaggle de 8.807 registros, basta con reemplazar `data/raw/netflix_titles.csv` (mismas columnas) y volver a ejecutar el pipeline.

## Modelo de Machine Learning (CRISP-DM)

- **Problema:** clasificación supervisada multiclase.
- **Objetivo:** predecir el grupo de audiencia (`Ninos`, `Adolescentes`, `Adultos`), derivado del rating por edad.
- **Variables:** TF-IDF de descripción + géneros, tipo (one-hot), año de estreno y duración (escaladas).
- **Modelos comparados:** Regresión Logística vs. Random Forest (se guarda el de mejor F1-macro).
- **Resultado actual:** Regresión Logística — Accuracy **67,3 %**, F1-macro **70,4 %** (ver `models/metrics.json`).

## Resultados del ETL

Ver `data/processed/etl_report.json`: 7.787 → 7.786 registros, 24 columnas, CSV 3,6 MB vs Parquet 1,8 MB (**compresión ≈ 2x**).

## Validación de rendimiento y escalabilidad

| Prueba | Cómo ejecutarla | Resultados |
|---|---|---|
| Benchmark Pandas vs PySpark | `python spark/benchmark_escalabilidad.py` | [`spark/README.md`](spark/README.md#benchmark-de-escalabilidad-pandas-vs-pyspark) |
| Carga y estrés de la API | `python tests/carga/prueba_carga.py --url http://localhost:8000` | [`tests/carga/README.md`](tests/carga/README.md) |
| Escalado y fallos en Kubernetes | `powershell -ExecutionPolicy Bypass -File k8s\pruebas\ejecutar_pruebas.ps1` | [`k8s/README.md`](k8s/README.md) |
