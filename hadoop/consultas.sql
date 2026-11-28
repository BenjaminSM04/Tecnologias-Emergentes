-- Hive 2.3 puede ejecutar este catálogo pequeño con MapReduce local.
SET hive.execution.engine=mr;
SET mapreduce.framework.name=local;
SET hive.cli.print.header=true;

CREATE EXTERNAL TABLE IF NOT EXISTS catalog (
    show_id STRING,
    type STRING,
    title STRING,
    director STRING,
    `cast` STRING,
    country STRING,
    date_added DATE,
    release_year BIGINT,
    rating STRING,
    duration STRING,
    listed_in STRING,
    description STRING,
    year_added BIGINT,
    month_added BIGINT,
    content_age_years BIGINT,
    duration_value BIGINT,
    duration_unit STRING,
    genres STRING,
    main_genre STRING,
    n_genres BIGINT,
    main_country STRING,
    n_cast BIGINT,
    audience STRING,
    description_len BIGINT
)
STORED AS PARQUET
LOCATION '/data/streaming/catalog';

-- 1. Número de títulos por tipo.
SELECT type, COUNT(*) AS titulos
FROM catalog
GROUP BY type
ORDER BY titulos DESC, type;

-- 2. Diez países principales con más títulos de origen conocido.
SELECT main_country, COUNT(*) AS titulos
FROM catalog
WHERE main_country <> 'Desconocido'
GROUP BY main_country
ORDER BY titulos DESC, main_country
LIMIT 10;

-- 3. Títulos incorporados al catálogo por año.
SELECT year_added, COUNT(*) AS titulos
FROM catalog
WHERE year_added IS NOT NULL
GROUP BY year_added
ORDER BY year_added;

-- 4. Duración promedio en minutos de las películas por grupo de audiencia.
SELECT audience, COUNT(*) AS peliculas, ROUND(AVG(duration_value), 2) AS promedio_minutos
FROM catalog
WHERE type = 'Movie' AND duration_unit = 'min' AND duration_value IS NOT NULL
GROUP BY audience
ORDER BY promedio_minutos DESC, audience;

-- 5. Diez géneros principales con más títulos.
SELECT main_genre, COUNT(*) AS titulos
FROM catalog
WHERE main_genre <> 'Desconocido'
GROUP BY main_genre
ORDER BY titulos DESC, main_genre
LIMIT 10;
