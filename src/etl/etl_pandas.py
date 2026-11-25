"""
Pipeline ETL (version Pandas) del catalogo de streaming.

Extract  : lee el CSV crudo desde data/raw/
Transform: limpieza de nulos, normalizacion de fechas, duracion, generos,
           pais principal y grupo de audiencia (variable objetivo del modelo).
Load     : guarda el dataset procesado en formato columnar Parquet (y CSV)
           en data/processed/.

Uso:
    python src/etl/etl_pandas.py
    python src/etl/etl_pandas.py --input data/raw/netflix_titles.csv --output data/processed
"""
from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_INPUT = ROOT / "data" / "raw" / "netflix_titles.csv"
DEFAULT_OUTPUT = ROOT / "data" / "processed"

# Agrupacion de clasificaciones por edad -> grupo de audiencia
AUDIENCE_MAP = {
    "TV-Y": "Ninos", "TV-Y7": "Ninos", "TV-Y7-FV": "Ninos", "G": "Ninos", "TV-G": "Ninos",
    "PG": "Adolescentes", "TV-PG": "Adolescentes", "PG-13": "Adolescentes", "TV-14": "Adolescentes",
    "R": "Adultos", "TV-MA": "Adultos", "NC-17": "Adultos",
    "NR": "Sin clasificar", "UR": "Sin clasificar",
}

VALID_RATINGS = set(AUDIENCE_MAP)


def extract(path: Path) -> pd.DataFrame:
    df = pd.read_csv(path)
    print(f"[EXTRACT] {len(df)} registros leidos de {path}")
    return df


def _split_list(value: str) -> list[str]:
    if not isinstance(value, str) or not value.strip():
        return []
    return [v.strip() for v in value.split(",") if v.strip()]


def transform(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()

    # 1. Limpieza basica de texto y duplicados
    for col in [c for c in df.columns if pd.api.types.is_string_dtype(df[c])]:
        df[col] = df[col].astype("string").str.strip()
    before = len(df)
    df = df.drop_duplicates(subset="show_id").drop_duplicates(subset=["title", "type", "release_year"])
    print(f"[TRANSFORM] duplicados eliminados: {before - len(df)}")

    # 2. Rating: algunos datasets traen la duracion en la columna rating ("74 min")
    df.loc[~df["rating"].isin(VALID_RATINGS), "rating"] = pd.NA
    df["rating"] = df["rating"].fillna(df["rating"].mode()[0])

    # 3. Nulos en columnas categoricas
    for col in ["director", "cast", "country"]:
        df[col] = df[col].fillna("Desconocido")

    # 4. Fechas
    df["date_added"] = pd.to_datetime(df["date_added"], format="mixed", errors="coerce")
    df["year_added"] = df["date_added"].dt.year.astype("Int64")
    df["month_added"] = df["date_added"].dt.month.astype("Int64")
    df["content_age_years"] = (df["year_added"] - df["release_year"]).astype("Int64")

    # 5. Duracion -> valor numerico + unidad
    dur = df["duration"].str.extract(r"(?P<duration_value>\d+)\s*(?P<duration_unit>\w+)")
    df["duration_value"] = pd.to_numeric(dur["duration_value"], errors="coerce").astype("Int64")
    df["duration_unit"] = dur["duration_unit"].str.lower().replace({"season": "seasons"})

    # 6. Generos y paises (listas + valor principal)
    df["genres"] = df["listed_in"].apply(_split_list)
    df["main_genre"] = df["genres"].apply(lambda g: g[0] if g else "Desconocido")
    df["n_genres"] = df["genres"].apply(len)
    df["main_country"] = df["country"].apply(lambda c: (_split_list(c) or ["Desconocido"])[0])
    df["n_cast"] = df["cast"].apply(lambda c: 0 if c == "Desconocido" else len(_split_list(c)))

    # 7. Variables derivadas
    df["audience"] = df["rating"].map(AUDIENCE_MAP).fillna("Sin clasificar")
    df["description_len"] = df["description"].str.len().astype("Int64")

    # genres como texto separado por '|' para compatibilidad con CSV/Hive
    df["genres"] = df["genres"].apply(lambda g: "|".join(g))

    print(f"[TRANSFORM] {len(df)} registros limpios, {df.shape[1]} columnas")
    return df.reset_index(drop=True)


def load(df: pd.DataFrame, output_dir: Path) -> dict:
    output_dir.mkdir(parents=True, exist_ok=True)
    parquet_path = output_dir / "catalog_clean.parquet"
    csv_path = output_dir / "catalog_clean.csv"
    df.to_parquet(parquet_path, index=False, compression="snappy")
    df.to_csv(csv_path, index=False)
    sizes = {
        "parquet_kb": round(parquet_path.stat().st_size / 1024, 1),
        "csv_kb": round(csv_path.stat().st_size / 1024, 1),
    }
    print(f"[LOAD] Parquet: {parquet_path} ({sizes['parquet_kb']} KB) | CSV: {sizes['csv_kb']} KB")
    return sizes


def run(input_path: Path = DEFAULT_INPUT, output_dir: Path = DEFAULT_OUTPUT) -> dict:
    t0 = time.perf_counter()
    raw = extract(input_path)
    clean = transform(raw)
    sizes = load(clean, output_dir)
    elapsed = round(time.perf_counter() - t0, 3)
    report = {
        "engine": "pandas",
        "rows_in": int(len(raw)),
        "rows_out": int(len(clean)),
        "columns_out": int(clean.shape[1]),
        "elapsed_seconds": elapsed,
        **sizes,
        "compression_ratio": round(sizes["csv_kb"] / sizes["parquet_kb"], 2),
    }
    (output_dir / "etl_report.json").write_text(json.dumps(report, indent=2))
    print(f"[ETL] finalizado en {elapsed}s -> {report}")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="ETL Pandas del catalogo de streaming")
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args()
    run(args.input, args.output)
