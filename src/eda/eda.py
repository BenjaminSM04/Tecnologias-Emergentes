"""
Analisis Exploratorio de Datos (EDA) - Analisis preliminar del dataset.

Genera graficos en docs/eda/ y un reporte en Markdown (docs/eda/EDA_REPORTE.md)
que sirve como insumo para el Capitulo 3 (3.1 Analisis Preliminar del Dataset).

Uso:
    python src/eda/eda.py
"""
from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
import seaborn as sns  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
RAW = ROOT / "data" / "raw" / "netflix_titles.csv"
CLEAN = ROOT / "data" / "processed" / "catalog_clean.parquet"
OUT = ROOT / "docs" / "eda"

sns.set_theme(style="whitegrid", palette="deep")


def save(fig, name: str) -> str:
    fig.tight_layout()
    fig.savefig(OUT / name, dpi=120)
    plt.close(fig)
    return name


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    raw = pd.read_csv(RAW)
    df = pd.read_parquet(CLEAN)
    figs = []
    lines = ["# Analisis Exploratorio de Datos (EDA)", ""]

    # --- Calidad de datos (dataset crudo)
    lines += ["## 1. Estructura del dataset crudo", "",
              f"- Registros: **{len(raw)}**", f"- Variables: **{raw.shape[1]}**",
              f"- Duplicados por `show_id`: **{raw['show_id'].duplicated().sum()}**", "",
              "| Variable | Tipo | Nulos | % Nulos | Valores unicos |", "|---|---|---|---|---|"]
    for col in raw.columns:
        n = raw[col].isna().sum()
        lines.append(f"| {col} | {raw[col].dtype} | {n} | {n / len(raw) * 100:.2f}% | {raw[col].nunique()} |")
    lines.append("")

    fig, ax = plt.subplots(figsize=(8, 4))
    (raw.isna().mean() * 100).sort_values().plot.barh(ax=ax, color="#c0392b")
    ax.set_title("Porcentaje de valores nulos por variable (dataset crudo)")
    ax.set_xlabel("% nulos")
    figs.append(("Valores nulos", save(fig, "01_nulos.png")))

    # --- Distribuciones
    fig, ax = plt.subplots(figsize=(5, 4))
    df["type"].value_counts().plot.pie(ax=ax, autopct="%1.1f%%", colors=["#e50914", "#221f1f"],
                                       textprops={"color": "w"})
    ax.set_ylabel("")
    ax.set_title("Peliculas vs Series")
    figs.append(("Tipo de contenido", save(fig, "02_tipo.png")))

    fig, ax = plt.subplots(figsize=(9, 4))
    sns.countplot(data=df.dropna(subset=["year_added"]), x="year_added", hue="type", ax=ax)
    ax.set_title("Titulos agregados al catalogo por anio")
    ax.set_xlabel("Anio agregado")
    figs.append(("Evolucion temporal", save(fig, "03_por_anio.png")))

    fig, ax = plt.subplots(figsize=(8, 5))
    genres = df["genres"].str.split("|").explode().value_counts().head(15)
    sns.barplot(x=genres.values, y=genres.index, ax=ax, color="#e50914")
    ax.set_title("Top 15 generos")
    figs.append(("Generos", save(fig, "04_generos.png")))

    fig, ax = plt.subplots(figsize=(8, 5))
    countries = df.loc[df["main_country"] != "Desconocido", "main_country"].value_counts().head(15)
    sns.barplot(x=countries.values, y=countries.index, ax=ax, color="#221f1f")
    ax.set_title("Top 15 paises productores")
    figs.append(("Paises", save(fig, "05_paises.png")))

    fig, ax = plt.subplots(figsize=(9, 4))
    order = df["rating"].value_counts().index
    sns.countplot(data=df, x="rating", order=order, hue="audience", dodge=False, ax=ax)
    ax.set_title("Clasificacion por edad (rating) y grupo de audiencia")
    ax.tick_params(axis="x", rotation=45)
    figs.append(("Rating / audiencia", save(fig, "06_rating.png")))

    fig, axes = plt.subplots(1, 2, figsize=(10, 4))
    sns.histplot(df.loc[df["type"] == "Movie", "duration_value"], bins=40, ax=axes[0], color="#e50914")
    axes[0].set_title("Duracion de peliculas (min)")
    sns.countplot(x=df.loc[df["type"] == "TV Show", "duration_value"], ax=axes[1], color="#221f1f")
    axes[1].set_title("Temporadas de series")
    figs.append(("Duracion", save(fig, "07_duracion.png")))

    fig, ax = plt.subplots(figsize=(6, 5))
    num = df[["release_year", "year_added", "duration_value", "content_age_years",
              "description_len", "n_genres", "n_cast"]].astype(float)
    sns.heatmap(num.corr(), annot=True, fmt=".2f", cmap="RdBu_r", center=0, ax=ax)
    ax.set_title("Correlacion de variables numericas")
    figs.append(("Correlaciones", save(fig, "08_correlacion.png")))

    # --- Estadisticos
    lines += ["## 2. Estadisticos descriptivos (dataset procesado)", "",
              num.describe().round(2).to_markdown(), "",
              "## 3. Hallazgos principales", "",
              f"- El catalogo tiene {(df['type'] == 'Movie').mean() * 100:.1f}% peliculas y "
              f"{(df['type'] == 'TV Show').mean() * 100:.1f}% series.",
              f"- `director` es la variable con mas nulos ({raw['director'].isna().mean() * 100:.1f}%), "
              "se imputo como 'Desconocido'.",
              f"- Genero mas frecuente: **{genres.index[0]}**; pais con mas titulos: **{countries.index[0]}**.",
              f"- Rating mas frecuente: **{df['rating'].mode()[0]}**; la audiencia 'Adultos' representa "
              f"{(df['audience'] == 'Adultos').mean() * 100:.1f}% del catalogo (clases desbalanceadas).",
              f"- Duracion media de peliculas: {df.loc[df['type'] == 'Movie', 'duration_value'].mean():.1f} min.",
              f"- Edad media del contenido al ser agregado: {df['content_age_years'].mean():.1f} anios.",
              "", "## 4. Graficos", ""]
    for title, name in figs:
        lines += [f"### {title}", f"![{title}]({name})", ""]

    (OUT / "EDA_REPORTE.md").write_text("\n".join(lines), encoding="utf-8")
    print(f"[EDA] {len(figs)} graficos y reporte generados en {OUT}")


if __name__ == "__main__":
    main()
