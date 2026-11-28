FROM eclipse-temurin:17-jre AS java
FROM python:3.12-slim-bookworm

COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk PYTHONUNBUFFERED=1
ENV PATH="${JAVA_HOME}/bin:${PATH}"

RUN pip install --no-cache-dir pyspark==3.5.10 pandas==3.0.5 pyarrow==26.0.1

WORKDIR /proyecto
