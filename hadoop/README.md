# Persona 2 — Almacenamiento distribuido (HDFS + Hive)

**Objetivo:** guardar el dataset procesado en HDFS y consultarlo con Hive.

## Pasos

1. Crear `hadoop/docker-compose.hadoop.yml` con los servicios (imágenes `bde2020`):
   - `namenode` (`bde2020/hadoop-namenode`, puerto UI 9870)
   - `datanode` (`bde2020/hadoop-datanode`)
   - `hive-metastore-postgresql`, `hive-metastore` y `hive-server` (`bde2020/hive`, puerto 10000)

   Referencia: https://github.com/big-data-europe/docker-hive
2. Levantar y copiar el Parquet a HDFS:
   ```bash
   docker compose -f hadoop/docker-compose.hadoop.yml up -d
   docker cp data/processed/catalog_clean.parquet namenode:/tmp/
   docker exec namenode hdfs dfs -mkdir -p /data/streaming/catalog
   docker exec namenode hdfs dfs -put -f /tmp/catalog_clean.parquet /data/streaming/catalog/
   docker exec namenode hdfs dfs -ls /data/streaming/catalog
   ```
3. Crear `hadoop/consultas.sql` con:
   - `CREATE EXTERNAL TABLE catalog (...) STORED AS PARQUET LOCATION '/data/streaming/catalog';`
     (usar las columnas de `data/processed/catalog_clean.csv`)
   - 5 consultas analíticas, por ejemplo:
     1. Títulos por tipo
     2. Top 10 países
     3. Títulos agregados por año
     4. Duración promedio de películas por grupo de audiencia
     5. Top 10 géneros principales (`main_genre`)
4. Ejecutar con beeline:
   ```bash
   docker exec -it hive-server beeline -u jdbc:hive2://localhost:10000 -f /consultas.sql
   ```

## Evidencias
Capturas de la UI de HDFS (http://localhost:9870) y de los resultados de las consultas en `evidencias/`.
