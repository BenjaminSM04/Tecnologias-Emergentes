# Airflow image extended with the dependencies needed by the pipeline tasks
# (ETL, EDA, training) and the MLflow client used for experiment tracking.
# Versions match the project's requirements.txt: the ETL fails with pandas 3.1.x.
FROM apache/airflow:3.4.0
RUN pip install --no-cache-dir \
    "apache-airflow==3.4.0" \
    "pandas==3.0.5" \
    "pyarrow==26.0.1" \
    "scikit-learn==1.9.1" \
    "joblib==1.6.0" \
    "matplotlib==3.11.2" \
    "seaborn==0.13.2" \
    tabulate \
    "mlflow==3.18.0"
