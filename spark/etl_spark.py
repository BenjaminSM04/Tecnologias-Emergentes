"""ETL del catálogo con PySpark y comparación opcional con Pandas."""

from __future__ import annotations

import argparse
import json
import platform
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark import StorageLevel
from pyspark.sql import DataFrame, Observation, SparkSession, Window
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from src.etl import etl_pandas

DEFAULT_OUTPUT = ROOT / "data" / "processed" / "spark" / "catalog_clean"
DEFAULT_REPORT = ROOT / "spark" / "spark_report.json"

# Marcadores de nulos que read_csv reconoce antes de limpiar espacios.
CSV_NULLS = (
    "", "#N/A", "#N/A N/A", "#NA", "-1.#IND", "-1.#QNAN", "-NaN", "-nan",
    "1.#IND", "1.#QNAN", "<NA>", "N/A", "NA", "NULL", "NaN", "None",
    "n/a", "nan", "null",
)
UNKNOWN = "Desconocido"


def extract(spark: SparkSession, path: Path) -> DataFrame:
    return spark.read.csv(path.as_uri(), header=True, multiLine=True, escape='"')


def first_by_input_order(df: DataFrame, *columns: str) -> DataFrame:
    window = Window.partitionBy(*columns).orderBy("_input_row")
    return df.withColumn("_rank", F.row_number().over(window)).where("_rank = 1").drop("_rank")


def split_list(column: str):
    items = F.split(F.coalesce(F.col(column), F.lit("")), ",")
    trimmed = F.transform(items, lambda item: F.regexp_replace(item, r"(?U)^\s+|\s+$", ""))
    return F.filter(trimmed, lambda item: item != "")


def normalize(raw: DataFrame) -> DataFrame:
    """Recorta espacios, convierte marcadores de nulos y numera los registros en orden de lectura."""
    normalized = raw.select(
        *(
            F.when(~F.col(name).isin(*CSV_NULLS), F.regexp_replace(name, r"(?U)^\s+|\s+$", ""))
            .alias(name)
            for name in raw.columns
        )
    ).withColumn("release_year", F.col("release_year").cast("long"))
    return normalized.withColumn("_input_row", F.monotonically_increasing_id())


def transform(clean: DataFrame) -> DataFrame:
    # El lector multilinea conserva el orden de registros del archivo CSV.
    clean = first_by_input_order(clean, "show_id")
    clean = first_by_input_order(clean, "title", "type", "release_year").drop("_input_row")

    audience_map = etl_pandas.AUDIENCE_MAP
    valid_ratings = clean.where(F.col("rating").isin(*audience_map))
    most_frequent = valid_ratings.groupBy("rating").count().orderBy(F.desc("count"), "rating").first()
    if most_frequent is None:
        raise ValueError("El catálogo debe contener al menos un rating válido.")

    clean = clean.withColumn(
        "rating",
        F.when(F.col("rating").isin(*audience_map), F.col("rating")).otherwise(most_frequent.rating),
    ).fillna(UNKNOWN, subset=["director", "cast", "country"])

    date_text = F.col("date_added")
    date_formats = ("MMMM d, yyyy", "MMM d, yyyy", "M/d/yyyy")
    parsed_date = F.coalesce(
        *(F.try_to_timestamp(date_text, F.lit(pattern)) for pattern in date_formats),
        F.try_to_timestamp(date_text),
    )
    duration = F.col("duration")
    duration_pattern = r"(?U)(\d+)\s*(\w+)"
    duration_unit = F.lower(F.regexp_extract(duration, duration_pattern, 2))
    audience_lookup = F.create_map(
        *(F.lit(value) for entry in audience_map.items() for value in entry)
    )

    clean = clean.withColumn("date_added", parsed_date.cast("date"))
    clean = clean.withColumns({
        "year_added": F.year("date_added").cast("long"),
        "month_added": F.month("date_added").cast("long"),
    })
    return clean.withColumns({
        "content_age_years": F.col("year_added") - F.col("release_year"),
        "duration_value": F.regexp_extract(duration, duration_pattern, 1).cast("long"),
        "duration_unit": F.when(duration_unit == "season", "seasons").when(duration_unit != "", duration_unit),
        "genres": F.concat_ws("|", split_list("listed_in")),
        "main_genre": F.coalesce(F.get(split_list("listed_in"), 0), F.lit(UNKNOWN)),
        "n_genres": F.size(split_list("listed_in")).cast("long"),
        "main_country": F.coalesce(F.get(split_list("country"), 0), F.lit(UNKNOWN)),
        "n_cast": F.when(F.col("cast") == UNKNOWN, 0).otherwise(F.size(split_list("cast"))).cast("long"),
        "audience": F.coalesce(audience_lookup[F.col("rating")], F.lit("Sin clasificar")),
        "description_len": F.length("description").cast("long"),
    })


def benchmark_pandas(input_path: Path, spark_path: Path, spark_elapsed: float) -> dict:
    pd = etl_pandas.pd
    with TemporaryDirectory(dir=spark_path.parent) as temp:
        pandas_path = Path(temp) / "catalog_clean.parquet"
        started = time.perf_counter()
        raw = etl_pandas.extract(input_path)
        etl_pandas.transform(raw).to_parquet(pandas_path, index=False, compression="snappy")
        elapsed = time.perf_counter() - started

        expected = pd.read_parquet(pandas_path).sort_values("show_id").reset_index(drop=True)
        actual = pd.read_parquet(spark_path).sort_values("show_id").reset_index(drop=True)
        for frame in (expected, actual):
            frame["date_added"] = pd.to_datetime(frame["date_added"]).dt.as_unit("us")
        pd.testing.assert_frame_equal(actual, expected, check_dtype=False)

    return {
        "scope": "Una ejecución por motor: lectura CSV, transformación y escritura Parquet Snappy. "
        "Excluye inicio de Spark, validación y exportación CSV.",
        "pandas_version": pd.__version__,
        "pandas_seconds": round(elapsed, 6),
        "spark_over_pandas": round(spark_elapsed / elapsed, 2),
        "parquet_values_match": True,
    }


def run(args: argparse.Namespace) -> None:
    input_path = args.input.resolve(strict=True)
    output = args.output.resolve()
    started = time.perf_counter()
    spark = (
        SparkSession.builder.appName("streaming-etl")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "false")
        .getOrCreate()
    )
    startup = time.perf_counter() - started
    try:
        spark.sparkContext.setLogLevel("WARN")
        started = time.perf_counter()
        raw = extract(spark, input_path).persist(StorageLevel.MEMORY_AND_DISK)
        rows_in = raw.count()
        print(f"[EXTRACT] {rows_in} registros leídos", flush=True)
        clean = transform(normalize(raw))
        metrics = Observation("salida")
        clean.observe(metrics, F.count("*").alias("rows")).write.mode("overwrite").parquet(output.as_uri())
        elapsed = time.perf_counter() - started
        raw.unpersist()
        rows_out = metrics.get["rows"]
        print(f"[TRANSFORM] {rows_out} registros limpios, {len(clean.columns)} columnas", flush=True)
        print(f"[LOAD] {output}", flush=True)
        report = {
            "engine": "pyspark",
            "spark_version": spark.version,
            "python_version": platform.python_version(),
            "master": spark.sparkContext.master,
            "shuffle_partitions": int(spark.conf.get("spark.sql.shuffle.partitions")),
            "rows_in": rows_in,
            "rows_out": rows_out,
            "columns_out": len(clean.columns),
            "elapsed_seconds": round(elapsed, 6),
            "spark_startup_seconds": round(startup, 6),
        }
        print(f"[SPARK] {report['elapsed_seconds']:.3f} s de ETL, {startup:.3f} s de inicio", flush=True)
        if args.benchmark:
            report["comparison"] = benchmark_pandas(input_path, output, elapsed)
            comparison = report["comparison"]
            print(
                f"[PANDAS] {comparison['pandas_seconds']:.3f} s de ETL | "
                f"Spark/Pandas: {comparison['spark_over_pandas']:.2f}x",
                flush=True,
            )
            print(f"[VALIDACIÓN] Coinciden los valores de las {len(clean.columns)} columnas", flush=True)
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        if args.ui_seconds:
            print(f"[SPARK UI] {spark.sparkContext.uiWebUrl} durante {args.ui_seconds} s", flush=True)
            time.sleep(args.ui_seconds)
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=etl_pandas.DEFAULT_INPUT)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--report", type=Path, default=DEFAULT_REPORT)
    parser.add_argument("--benchmark", action="store_true", help="Ejecutar y verificar Pandas en el mismo entorno")
    parser.add_argument("--ui-seconds", type=int, default=0, help="Mantener Spark UI abierta tras el ETL")
    args = parser.parse_args()
    if args.ui_seconds < 0:
        parser.error("--ui-seconds debe ser mayor o igual a cero")
    run(args)
