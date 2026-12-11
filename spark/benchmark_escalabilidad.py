"""Benchmark de escalabilidad del ETL: Pandas frente a PySpark.

Multiplica el catálogo por varios factores (copias con show_id y título únicos),
lo guarda como varios archivos CSV y mide, para cada motor y tamaño:

* tiempo de ETL (lectura CSV + transformación + escritura Parquet Snappy),
* memoria RAM máxima del proceso (incluye la JVM de Spark),
* para Spark, cómo cambia el tiempo con 1, 2 y 4 núcleos (escalamiento horizontal).

Cada medición corre en un proceso aparte para que la memoria de una no afecte a la
siguiente. Los resultados se guardan en spark/benchmark_escalabilidad.json y en dos
gráficos PNG.

Uso (Python 3.12 con pyspark==3.5.10, pandas==3.0.5, pyarrow, psutil, matplotlib y Java 17):
    python spark/benchmark_escalabilidad.py
    python spark/benchmark_escalabilidad.py --factors 1 10 50 --repeats 1
    python spark/benchmark_escalabilidad.py --solo-memoria 400 --limite-gb 4 --driver-memory 1g
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

DEFAULT_WORKDIR = ROOT / "data" / "processed" / "spark" / "benchmark"
DEFAULT_REPORT = ROOT / "spark" / "benchmark_escalabilidad.json"
PARTS = 8  # archivos CSV por conjunto de datos, como en un directorio de un data lake


# --------------------------------------------------------------------------- datos
def build_dataset(factor: int, workdir: Path, parts: int = PARTS) -> Path:
    """Crea `factor` copias del catálogo repartidas en `parts` archivos CSV."""
    import pandas as pd
    from src.etl import etl_pandas

    target = workdir / (f"x{factor}" if parts == PARTS else f"x{factor}_p{parts}")
    marker = target / "_SUCCESS"
    if marker.exists():
        return target
    shutil.rmtree(target, ignore_errors=True)
    target.mkdir(parents=True)

    base = pd.read_csv(etl_pandas.DEFAULT_INPUT, dtype=str, keep_default_na=False)
    copies = []
    for k in range(factor):
        copy = base.copy()
        if k:
            copy["show_id"] = copy["show_id"] + f"_r{k}"
            copy["title"] = copy["title"] + f" (r{k})"
        copies.append(copy)
    data = pd.concat(copies, ignore_index=True)
    size = -(-len(data) // parts)
    for i, chunk in enumerate(range(0, len(data), size)):
        part = data.iloc[chunk:chunk + size]
        part.to_csv(target / f"part-{i:02d}.csv", index=False)
    marker.write_text(str(len(data)))
    return target


def dataset_info(path: Path) -> dict:
    files = sorted(path.glob("part-*.csv"))
    return {
        "rows": int((path / "_SUCCESS").read_text()),
        "files": len(files),
        "csv_mb": round(sum(f.stat().st_size for f in files) / 2**20, 1),
    }


# --------------------------------------------------------------------------- workers
def worker_pandas(data: Path, out: Path) -> dict:
    import pandas as pd
    from src.etl import etl_pandas

    started = time.perf_counter()
    raw = pd.concat([pd.read_csv(f) for f in sorted(data.glob("part-*.csv"))], ignore_index=True)
    clean = etl_pandas.transform(raw)
    clean.to_parquet(out / "catalog.parquet", index=False, compression="snappy")
    return {"elapsed_seconds": time.perf_counter() - started, "rows_in": len(raw), "rows_out": len(clean)}


def worker_spark(data: Path, out: Path, cores: int, driver_memory: str, partition_mb: int | None = None) -> dict:
    from pyspark import StorageLevel
    from pyspark.sql import Observation, SparkSession
    from pyspark.sql import functions as F

    from spark import etl_spark

    started = time.perf_counter()
    spark = (
        SparkSession.builder.appName("benchmark-escalabilidad")
        .master(f"local[{cores}]")
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", str(max(4, cores * 2)))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.ui.enabled", "false")
        # Particiones más pequeñas reducen la memoria que necesita cada tarea (por defecto 128 MB)
        .config("spark.sql.files.maxPartitionBytes", f"{partition_mb or 128}m")
        .getOrCreate()
    )
    startup = time.perf_counter() - started
    try:
        spark.sparkContext.setLogLevel("ERROR")
        started = time.perf_counter()
        raw = etl_spark.extract(spark, data).persist(StorageLevel.MEMORY_AND_DISK)
        rows_in = raw.count()
        clean = etl_spark.transform(etl_spark.normalize(raw))
        metrics = Observation("salida")
        clean.observe(metrics, F.count("*").alias("rows")).write.mode("overwrite").parquet(str(out / "catalog"))
        elapsed = time.perf_counter() - started
        raw.unpersist()
        return {
            "elapsed_seconds": elapsed,
            "startup_seconds": startup,
            "rows_in": rows_in,
            "rows_out": metrics.get["rows"],
        }
    finally:
        spark.stop()


# --------------------------------------------------------------------------- medición
def measure(cmd: list[str], limit_bytes: int | None = None, allow_failure: bool = False) -> dict:
    """Ejecuta un worker y registra el pico de RSS de su árbol de procesos.

    limit_bytes limita el espacio de direcciones del proceso (RLIMIT_AS, solo Linux) para
    simular un equipo con menos memoria disponible.
    """
    import psutil

    def limit():
        import resource
        resource.setrlimit(resource.RLIMIT_AS, (limit_bytes, limit_bytes))

    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, cwd=ROOT,
                            preexec_fn=limit if limit_bytes else None)
    parent = psutil.Process(proc.pid)
    peak = 0
    while proc.poll() is None:
        try:
            procs = [parent, *parent.children(recursive=True)]
            peak = max(peak, sum(p.memory_info().rss for p in procs if p.is_running()))
        except psutil.Error:
            pass
        time.sleep(0.05)
    stdout, stderr = proc.communicate()
    if proc.returncode != 0:
        if allow_failure:
            error = [ln for ln in stderr.strip().splitlines() if ln.strip()][-1:] or ["sin mensaje"]
            return {"ok": False, "error": error[0][:300], "peak_rss_mb": round(peak / 2**20, 1)}
        raise RuntimeError(f"Falló {' '.join(cmd)}:\n{stderr[-2000:]}")
    result = json.loads(stdout.strip().splitlines()[-1])
    result["peak_rss_mb"] = round(peak / 2**20, 1)
    return result


def run_case(engine: str, data: Path, out: Path, repeats: int, cores: int = 1, driver_memory: str = "2g") -> dict:
    cmd = [sys.executable, __file__, "--worker", engine, "--data", str(data), "--out", str(out),
           "--cores", str(cores), "--driver-memory", driver_memory]
    runs = []
    for _ in range(repeats):
        shutil.rmtree(out, ignore_errors=True)
        out.mkdir(parents=True)
        runs.append(measure(cmd))
    shutil.rmtree(out, ignore_errors=True)
    summary = {
        "engine": engine,
        "cores": cores,
        "rows_in": runs[0]["rows_in"],
        "rows_out": runs[0]["rows_out"],
        "seconds_median": round(statistics.median(r["elapsed_seconds"] for r in runs), 3),
        "seconds_runs": [round(r["elapsed_seconds"], 3) for r in runs],
        "peak_rss_mb_max": max(r["peak_rss_mb"] for r in runs),
    }
    if engine == "spark":
        summary["driver_memory"] = driver_memory
        summary["startup_seconds_median"] = round(statistics.median(r["startup_seconds"] for r in runs), 3)
    summary["rows_per_second"] = round(summary["rows_in"] / summary["seconds_median"])
    print(f"  {engine:<6} cores={cores} filas={summary['rows_in']:>8} "
          f"t={summary['seconds_median']:>7.2f}s  RAM={summary['peak_rss_mb_max']:>7.0f} MB", flush=True)
    return summary


def memory_experiment(factor: int, limit_gb: float, workdir: Path, cores: int, driver_memory: str) -> dict:
    """Mismo volumen con memoria limitada: Pandas con tope de memoria y Spark con heap pequeño.

    Se usan archivos de unos 18 MB (como los bloques de un data lake): Spark lee cada CSV multilínea
    completo en una tarea, así que el tamaño de archivo acota la memoria por tarea.
    """
    parts = max(PARTS, factor // 6)
    data = build_dataset(factor, workdir, parts)
    info = dataset_info(data)
    out = workdir / "_salida"
    print(f"[memoria] x{factor}: {info['rows']} filas ({info['csv_mb']} MB), tope {limit_gb} GB", flush=True)
    base = [sys.executable, __file__, "--data", str(data), "--out", str(out), "--driver-memory", driver_memory]
    result = {"factor": factor, **info, "limite_gb": limit_gb, "driver_memory": driver_memory, "spark_cores": cores,
              "spark_max_partition_mb": 32}
    cases = [("pandas_sin_limite", "pandas", ["--cores", "1"], None),
             ("pandas", "pandas", ["--cores", "1"], int(limit_gb * 2**30)),
             ("spark", "spark", ["--cores", str(cores), "--partition-mb", "32"], None)]
    for key, engine, extra, lim in cases:
        shutil.rmtree(out, ignore_errors=True); out.mkdir(parents=True)
        r = measure(base + ["--worker", engine] + extra, limit_bytes=lim, allow_failure=True)
        r.setdefault("ok", True)
        if r["ok"]:
            r["elapsed_seconds"] = round(r["elapsed_seconds"], 3)
        result[key] = r
        print(f"  {key:<17} ok={r['ok']} t={r.get('elapsed_seconds', '-')} RAM={r['peak_rss_mb']} MB "
              f"{r.get('error', '')}", flush=True)
    shutil.rmtree(out, ignore_errors=True)
    return result


def plot(report: dict, folder: Path) -> list[str]:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    scale = report["scale"]
    rows = sorted({c["rows_in"] for c in scale})
    by = lambda eng, key: [next(c[key] for c in scale if c["engine"] == eng and c["rows_in"] == r) for r in rows]
    k_rows = [r / 1000 for r in rows]
    spark_cores = report["config"]["spark_cores"]
    files = []

    fig, ax = plt.subplots(figsize=(8, 4.5))
    ax.plot(k_rows, by("pandas", "seconds_median"), "o-", label="Pandas (1 núcleo)", color="#1f77b4")
    ax.plot(k_rows, by("spark", "seconds_median"), "s-", label=f"PySpark local[{spark_cores}]", color="#e8590c")
    ax.set(xlabel="Registros (miles)", ylabel="Tiempo de ETL (s)", title="Tiempo de ETL según volumen de datos")
    ax.grid(alpha=.3); ax.legend()
    fig.tight_layout(); path = folder / "benchmark_tiempo.png"; fig.savefig(path, dpi=150); plt.close(fig)
    files.append(path.name)

    fig, ax = plt.subplots(figsize=(8, 4.5))
    ax.plot(k_rows, by("pandas", "peak_rss_mb_max"), "o-", label="Pandas", color="#1f77b4")
    ax.plot(k_rows, by("spark", "peak_rss_mb_max"), "s-",
            label=f"PySpark (driver {report['config']['driver_memory']})", color="#e8590c")
    ax.set(xlabel="Registros (miles)", ylabel="Memoria RAM máxima (MB)", title="Consumo de memoria según volumen")
    ax.grid(alpha=.3); ax.legend()
    fig.tight_layout(); path = folder / "benchmark_memoria.png"; fig.savefig(path, dpi=150); plt.close(fig)
    files.append(path.name)

    cores = report["cores"]
    if cores:
        fig, ax = plt.subplots(figsize=(6.5, 4.2))
        xs = [c["cores"] for c in cores]
        ax.bar([str(x) for x in xs], [c["seconds_median"] for c in cores], color="#e8590c")
        for x, c in zip(range(len(xs)), cores):
            ax.text(x, c["seconds_median"], f"{c['seconds_median']:.1f} s", ha="center", va="bottom")
        ax.set(xlabel="Núcleos asignados a Spark", ylabel="Tiempo de ETL (s)",
               title=f"PySpark con {cores[0]['rows_in']:,} registros".replace(",", "."))
        ax.grid(axis="y", alpha=.3)
        fig.tight_layout(); path = folder / "benchmark_nucleos.png"; fig.savefig(path, dpi=150); plt.close(fig)
        files.append(path.name)
    return files


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--factors", type=int, nargs="+", default=[1, 10, 25, 50, 100])
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--spark-cores", type=int, default=min(4, os.cpu_count() or 1))
    p.add_argument("--driver-memory", default="2g")
    p.add_argument("--cores-factor", type=int, default=None, help="Factor para la prueba de núcleos (por defecto, el mayor)")
    p.add_argument("--workdir", type=Path, default=DEFAULT_WORKDIR)
    p.add_argument("--report", type=Path, default=DEFAULT_REPORT)
    p.add_argument("--keep-data", action="store_true")
    p.add_argument("--solo-memoria", type=int, metavar="FACTOR",
                   help="Solo el experimento de memoria limitada; agrega el resultado al reporte existente")
    p.add_argument("--limite-gb", type=float, default=4.0, help="Tope de memoria para Pandas en --solo-memoria")
    # Modo interno: un worker por proceso
    p.add_argument("--worker", choices=["pandas", "spark"], help=argparse.SUPPRESS)
    p.add_argument("--data", type=Path, help=argparse.SUPPRESS)
    p.add_argument("--out", type=Path, help=argparse.SUPPRESS)
    p.add_argument("--cores", type=int, default=1, help=argparse.SUPPRESS)
    p.add_argument("--partition-mb", type=int, default=None, help=argparse.SUPPRESS)
    args = p.parse_args()

    if args.worker:
        import io, contextlib
        with contextlib.redirect_stdout(io.StringIO()):
            if args.worker == "pandas":
                result = worker_pandas(args.data, args.out)
            else:
                result = worker_spark(args.data, args.out, args.cores, args.driver_memory, args.partition_mb)
        print(json.dumps(result))
        return

    import pandas as pd
    import psutil
    import pyspark

    args.workdir.mkdir(parents=True, exist_ok=True)
    if args.solo_memoria:
        report = json.loads(args.report.read_text(encoding="utf-8"))
        report["memoria_limitada"] = memory_experiment(args.solo_memoria, args.limite_gb, args.workdir,
                                                       min(2, args.spark_cores), args.driver_memory)
        args.report.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        print(f"[OK] {args.report}")
        if not args.keep_data:
            shutil.rmtree(args.workdir, ignore_errors=True)
        return
    report = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "environment": {
            "python": platform.python_version(),
            "pandas": pd.__version__,
            "pyspark": pyspark.__version__,
            "cpu_logical": os.cpu_count(),
            "ram_gb": round(psutil.virtual_memory().total / 2**30, 1),
            "os": platform.platform(),
        },
        "config": {
            "factors": args.factors,
            "repeats": args.repeats,
            "csv_parts": PARTS,
            "spark_cores": args.spark_cores,
            "driver_memory": args.driver_memory,
            "scope": "Lectura CSV + transformación + escritura Parquet Snappy; mediana de las repeticiones. "
                     "El arranque de Spark se mide aparte.",
        },
        "datasets": {},
        "scale": [],
        "cores": [],
    }
    out = args.workdir / "_salida"
    for factor in args.factors:
        data = build_dataset(factor, args.workdir)
        info = dataset_info(data)
        report["datasets"][f"x{factor}"] = info
        print(f"[x{factor}] {info['rows']} filas en {info['files']} CSV ({info['csv_mb']} MB)", flush=True)
        report["scale"].append(run_case("pandas", data, out, args.repeats))
        report["scale"].append(run_case("spark", data, out, args.repeats, args.spark_cores, args.driver_memory))

    cores_factor = args.cores_factor or max(args.factors)
    data = build_dataset(cores_factor, args.workdir)
    print(f"[núcleos] x{cores_factor}", flush=True)
    for cores in sorted({1, 2, args.spark_cores}):
        report["cores"].append(run_case("spark", data, out, args.repeats, cores, args.driver_memory))

    for case in report["scale"]:
        if case["rows_out"] != next(c["rows_out"] for c in report["scale"] if c["rows_in"] == case["rows_in"]):
            raise AssertionError("Pandas y Spark no produjeron la misma cantidad de filas")

    report["charts"] = plot(report, args.report.parent)
    args.report.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"[OK] {args.report}")
    if not args.keep_data:
        shutil.rmtree(args.workdir, ignore_errors=True)


if __name__ == "__main__":
    main()
