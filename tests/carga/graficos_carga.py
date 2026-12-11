"""Gráficos de las pruebas de carga a partir de uno o más JSON de prueba_carga.py.

Uso:
    python tests/carga/graficos_carga.py tests/carga/resultados/carga_1worker.json \
        tests/carga/resultados/carga_4workers.json --salida tests/carga/resultados
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

COLORS = ["#1f77b4", "#e8590c", "#2b8a3e", "#5f3dc4"]


def levels(report: dict) -> list[dict]:
    return report["carga"] + [r for r in report["estres"]]


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("archivos", nargs="+", type=Path)
    p.add_argument("--salida", type=Path, default=Path("tests/carga/resultados"))
    a = p.parse_args()
    a.salida.mkdir(parents=True, exist_ok=True)
    reports = [(json.loads(f.read_text(encoding="utf-8")), f.stem) for f in a.archivos]

    # 1. Rendimiento y latencia según concurrencia
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.2))
    for (rep, name), color in zip(reports, COLORS):
        lv = levels(rep)
        users = [r["usuarios"] for r in lv]
        label = rep.get("etiqueta") or name
        axes[0].plot(users, [r["rps"] for r in lv], "o-", color=color, label=label)
        axes[1].plot(users, [r["lat_p50_ms"] for r in lv], "o--", color=color, alpha=.6, label=f"{label} p50")
        axes[1].plot(users, [r["lat_p95_ms"] for r in lv], "s-", color=color, label=f"{label} p95")
    axes[0].set(title="Rendimiento (peticiones exitosas/s)", xlabel="Usuarios concurrentes", ylabel="peticiones/s")
    axes[1].set(title="Latencia", xlabel="Usuarios concurrentes", ylabel="ms", yscale="log")
    axes[1].axhline(1000, color="#c92a2a", ls=":", lw=1)
    axes[1].text(axes[1].get_xlim()[0], 1050, " 1 s (RNF2)", color="#c92a2a", fontsize=8)
    for ax in axes:
        ax.grid(alpha=.3); ax.legend(fontsize=8)
    fig.tight_layout(); fig.savefig(a.salida / "carga_rendimiento_latencia.png", dpi=150); plt.close(fig)

    # 2. Consumo de recursos del servidor
    if any("cpu_media_pct" in r for rep, _ in reports for r in levels(rep)):
        fig, axes = plt.subplots(1, 2, figsize=(11, 4.0))
        for (rep, name), color in zip(reports, COLORS):
            lv = [r for r in levels(rep) if "cpu_media_pct" in r]
            users = [r["usuarios"] for r in lv]
            label = rep.get("etiqueta") or name
            axes[0].plot(users, [r["cpu_media_pct"] for r in lv], "o-", color=color, label=label)
            axes[1].plot(users, [r["ram_max_mb"] for r in lv], "o-", color=color, label=label)
        axes[0].set(title="CPU media del servidor (100 % = 1 núcleo)", xlabel="Usuarios concurrentes", ylabel="%")
        axes[1].set(title="Memoria RAM máxima del servidor", xlabel="Usuarios concurrentes", ylabel="MB")
        for ax in axes:
            ax.grid(alpha=.3); ax.legend(fontsize=8)
        fig.tight_layout(); fig.savefig(a.salida / "carga_recursos.png", dpi=150); plt.close(fig)

    # 3. Prueba de pico
    picos = [(rep, name) for rep, name in reports if rep.get("pico")]
    if picos:
        fig, ax = plt.subplots(figsize=(10, 3.6))
        for (rep, name), color in zip(picos, COLORS):
            offset = 0
            xs, ys = [], []
            for r in rep["pico"]:
                for sec, ok, _err in r["linea_tiempo"]:
                    xs.append(offset + sec); ys.append(ok)
                offset += r["duracion_s"]
            ax.plot(xs, ys, color=color, label=rep.get("etiqueta") or name)
        ax.set(title="Prueba de pico: 1 usuario → máximo → 1 usuario", xlabel="segundos", ylabel="peticiones exitosas/s")
        ax.grid(alpha=.3); ax.legend(fontsize=8)
        fig.tight_layout(); fig.savefig(a.salida / "carga_pico.png", dpi=150); plt.close(fig)
    print("Gráficos en", a.salida)


if __name__ == "__main__":
    main()
