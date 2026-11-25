# Imagen de la API de inferencia y estadisticas (build context: raiz del repo)
FROM python:3.13-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1

COPY api/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY api/app ./api/app
COPY data/processed/catalog_clean.parquet ./data/processed/catalog_clean.parquet
COPY models ./models

ENV DATA_PATH=/app/data/processed/catalog_clean.parquet \
    MODEL_PATH=/app/models/audience_model.joblib \
    METRICS_PATH=/app/models/metrics.json \
    FRONTEND_DIR=/app/frontend-disabled

EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=5s CMD python -c "import urllib.request;urllib.request.urlopen('http://localhost:8000/health')"
CMD ["uvicorn", "api.app.main:app", "--host", "0.0.0.0", "--port", "8000"]
