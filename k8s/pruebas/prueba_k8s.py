"""Pruebas de escalabilidad y recuperación ante fallos en Kubernetes (Minikube).

Requisitos: clúster con el despliegue de k8s/ aplicado (namespace streaming),
kubectl en el PATH y Python 3.10+. matplotlib es opcional (gráficos).
Para el autoescalado:  minikube addons enable metrics-server

La carga se genera DENTRO del clúster con un Job que usa la imagen de la API y
el script tests/carga/prueba_carga.py (montado como ConfigMap). Así se evita el
cuello de botella de port-forward y se prueba el Service real (balanceo entre pods).

Pruebas:
  1. Línea base con 2 réplicas.
  2. Escalado manual a 4 réplicas: tiempo hasta estar listas y rendimiento.
  3. Recuperación: se elimina un pod de la API en plena carga.
  4. Caída del proceso: se mata uvicorn dentro de un contenedor (reinicio por kubelet).
  5. Actualización progresiva (rollout restart) en plena carga.
  6. Autoescalado HPA por CPU con carga alta y reducción posterior.

Uso:
    python k8s/pruebas/prueba_k8s.py
    python k8s/pruebas/prueba_k8s.py --solo 3 4      # ejecutar algunas pruebas
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import threading
import time
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
NS = "streaming"
LOAD_SCRIPT = ROOT / "tests" / "carga" / "prueba_carga.py"
OUT_DIR = ROOT / "evidencias" / "k8s_pruebas"
IMAGE = "streaming-analytics-api:1.0"

LOG_LINES: list[str] = []


def log(msg: str) -> None:
    line = f"[{datetime.now():%H:%M:%S}] {msg}"
    print(line, flush=True)
    LOG_LINES.append(line)


def kubectl(*args: str, input: str | None = None, check: bool = True, quiet: bool = False) -> str:
    cmd = ["kubectl", *args]
    proc = subprocess.run(cmd, input=input, capture_output=True, text=True)
    if not quiet:
        LOG_LINES.append("$ " + " ".join(cmd))
        if proc.stdout.strip():
            LOG_LINES.append(proc.stdout.rstrip())
    if check and proc.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd)} falló:\n{proc.stderr}")
    return proc.stdout


def kjson(*args: str) -> dict:
    return json.loads(kubectl(*args, "-o", "json", quiet=True))


def deploy_status() -> dict:
    d = kjson("get", "deploy", "api", "-n", NS)
    s = d.get("status", {})
    return {"deseadas": d["spec"].get("replicas", 0), "listas": s.get("readyReplicas", 0) or 0,
            "actualizadas": s.get("updatedReplicas", 0) or 0, "totales": s.get("replicas", 0) or 0}


def api_pods() -> list[dict]:
    pods = kjson("get", "pods", "-n", NS, "-l", "app=api")["items"]
    out = []
    for p in pods:
        cs = (p["status"].get("containerStatuses") or [{}])[0]
        ready = any(c["type"] == "Ready" and c["status"] == "True" for c in p["status"].get("conditions", []))
        out.append({"nombre": p["metadata"]["name"], "fase": p["status"].get("phase"), "lista": ready,
                    "reinicios": cs.get("restartCount", 0), "borrando": "deletionTimestamp" in p["metadata"]})
    return out


def wait_ready(n: int, timeout: float = 240) -> float:
    """Espera a que el Deployment tenga n réplicas listas y sin pods sobrantes; devuelve los segundos."""
    t0 = time.perf_counter()
    while time.perf_counter() - t0 < timeout:
        st = deploy_status()
        pods = api_pods()
        if st["listas"] >= n and st["totales"] == n and len([p for p in pods if not p["borrando"]]) == n:
            return round(time.perf_counter() - t0, 2)
        time.sleep(0.5)
    raise TimeoutError(f"No se alcanzaron {n} réplicas listas en {timeout} s")


def snapshot(title: str) -> str:
    out = kubectl("get", "pods,svc,hpa", "-n", NS, "-o", "wide", check=False)
    log(f"{title}\n{out}")
    return out


# --------------------------------------------------------------------------- Job de carga
def ensure_load_configmap() -> None:
    manifest = kubectl("create", "configmap", "prueba-carga", "-n", NS, f"--from-file=prueba_carga.py={LOAD_SCRIPT}",
                       "--dry-run=client", "-o", "yaml", quiet=True)
    kubectl("apply", "-f", "-", input=manifest, quiet=True)


def start_load(name: str, users: int, seconds: int) -> None:
    kubectl("delete", "job", name, "-n", NS, "--ignore-not-found", "--wait=true", quiet=True)
    job = {
        "apiVersion": "batch/v1", "kind": "Job",
        "metadata": {"name": name, "namespace": NS, "labels": {"app": "prueba-carga"}},
        "spec": {
            "backoffLimit": 0,
            "template": {
                "metadata": {"labels": {"app": "prueba-carga"}},
                "spec": {
                    "restartPolicy": "Never",
                    "containers": [{
                        "name": "carga", "image": IMAGE, "imagePullPolicy": "Never",
                        "command": ["python", "/pruebas/prueba_carga.py", "--url", "http://api:8000",
                                    "--fase", "carga", "--niveles", str(users), "--duracion", str(seconds),
                                    "--timeout", "5", "--etiqueta", name],
                        "resources": {"requests": {"cpu": "250m", "memory": "128Mi"},
                                      "limits": {"cpu": "1", "memory": "256Mi"}},
                        "volumeMounts": [{"name": "script", "mountPath": "/pruebas"}],
                    }],
                    "volumes": [{"name": "script", "configMap": {"name": "prueba-carga"}}],
                },
            },
        },
    }
    kubectl("apply", "-f", "-", input=json.dumps(job), quiet=True)
    # Espera a que el pod de carga arranque
    t0 = time.perf_counter()
    while time.perf_counter() - t0 < 120:
        pods = kjson("get", "pods", "-n", NS, "-l", f"job-name={name}")["items"]
        if pods and pods[0]["status"].get("phase") in ("Running", "Succeeded"):
            return
        time.sleep(0.5)
    raise TimeoutError("El Job de carga no arrancó")


def finish_load(name: str, seconds: int) -> dict:
    kubectl("wait", "--for=condition=complete", f"job/{name}", "-n", NS, f"--timeout={seconds + 120}s", quiet=True)
    logs = kubectl("logs", f"job/{name}", "-n", NS, quiet=True)
    kubectl("delete", "job", name, "-n", NS, "--ignore-not-found", quiet=True)
    for line in logs.splitlines():
        if line.startswith("RESULTADO_JSON "):
            return json.loads(line[len("RESULTADO_JSON "):])["carga"][0]
    raise RuntimeError(f"Sin resultado en los logs del Job:\n{logs}")


def resumen(r: dict) -> dict:
    keys = ["usuarios", "peticiones", "exitosas", "errores", "tasa_error_pct", "rps",
            "lat_p50_ms", "lat_p95_ms", "lat_p99_ms", "lat_max_ms", "codigos", "linea_tiempo"]
    return {k: r[k] for k in keys}


def load_with_event(name: str, users: int, seconds: int, at: float, action) -> tuple[dict, dict]:
    """Lanza carga, ejecuta `action` a los `at` segundos y devuelve (métricas de carga, datos del evento)."""
    start_load(name, users, seconds)
    t_start = time.perf_counter()
    time.sleep(at)
    event = {"t_evento_s": round(time.perf_counter() - t_start, 1)}
    event.update(action())
    load = finish_load(name, seconds)
    return resumen(load), event


# --------------------------------------------------------------------------- pruebas
def prueba_1(res: dict, a) -> None:
    log("== Prueba 1: línea base con 2 réplicas ==")
    kubectl("scale", "deploy/api", "-n", NS, "--replicas=2")
    wait_ready(2)
    start_load("carga-base", a.usuarios, a.duracion)
    res["1_linea_base"] = {"replicas": 2, **resumen(finish_load("carga-base", a.duracion))}
    log(f"   rps={res['1_linea_base']['rps']} p95={res['1_linea_base']['lat_p95_ms']} ms "
        f"errores={res['1_linea_base']['tasa_error_pct']}%")


def prueba_2(res: dict, a) -> None:
    log("== Prueba 2: escalado manual 2 -> 4 réplicas ==")
    kubectl("scale", "deploy/api", "-n", NS, "--replicas=4")
    subir = wait_ready(4)
    log(f"   4 réplicas listas en {subir} s")
    start_load("carga-4rep", a.usuarios, a.duracion)
    carga = resumen(finish_load("carga-4rep", a.duracion))
    kubectl("scale", "deploy/api", "-n", NS, "--replicas=2")
    bajar = wait_ready(2)
    res["2_escalado_manual"] = {"replicas": 4, "segundos_escalar_2_a_4": subir,
                                "segundos_reducir_4_a_2": bajar, **carga}
    log(f"   rps={carga['rps']} p95={carga['lat_p95_ms']} ms errores={carga['tasa_error_pct']}% | "
        f"reducción a 2 en {bajar} s")


def prueba_3(res: dict, a) -> None:
    log("== Prueba 3: eliminación de un pod en plena carga ==")
    wait_ready(2)
    victim = api_pods()[0]["nombre"]

    def action():
        t0 = time.perf_counter()
        kubectl("delete", "pod", victim, "-n", NS, "--wait=false")
        # tiempo hasta que hay 2 pods listos de nuevo, sin contar el eliminado
        while True:
            pods = [p for p in api_pods() if p["nombre"] != victim and not p["borrando"]]
            if len([p for p in pods if p["lista"]]) >= 2:
                break
            time.sleep(0.25)
        nuevo = [p["nombre"] for p in pods if p["nombre"] != victim]
        return {"pod_eliminado": victim, "pods_actuales": nuevo,
                "segundos_recuperacion": round(time.perf_counter() - t0, 2)}

    carga, evento = load_with_event("carga-borrado", a.usuarios_fallo, a.duracion_fallo, 15, action)
    res["3_eliminar_pod"] = {"evento": evento, "carga": carga}
    log(f"   recuperado en {evento['segundos_recuperacion']} s | errores={carga['errores']} "
        f"({carga['tasa_error_pct']}%) de {carga['peticiones']} peticiones")


def prueba_4(res: dict, a) -> None:
    log("== Prueba 4: caída del proceso uvicorn dentro del contenedor ==")
    wait_ready(2)
    pod = api_pods()[0]
    before = pod["reinicios"]

    def action():
        t0 = time.perf_counter()
        kubectl("exec", pod["nombre"], "-n", NS, "--", "sh", "-c", "kill 1", check=False)
        restarted = False
        while True:
            p = next(x for x in api_pods() if x["nombre"] == pod["nombre"])
            restarted = restarted or p["reinicios"] > before
            if restarted and p["lista"]:
                break
            time.sleep(0.25)
        return {"pod": pod["nombre"], "reinicios_antes": before, "reinicios_despues": p["reinicios"],
                "segundos_recuperacion": round(time.perf_counter() - t0, 2)}

    carga, evento = load_with_event("carga-kill", a.usuarios_fallo, a.duracion_fallo, 15, action)
    res["4_caida_proceso"] = {"evento": evento, "carga": carga}
    log(f"   reiniciado y listo en {evento['segundos_recuperacion']} s | errores={carga['errores']} "
        f"({carga['tasa_error_pct']}%)")


def prueba_5(res: dict, a) -> None:
    log("== Prueba 5: actualización progresiva (rollout restart) en plena carga ==")
    wait_ready(2)

    def action():
        t0 = time.perf_counter()
        kubectl("rollout", "restart", "deploy/api", "-n", NS)
        kubectl("rollout", "status", "deploy/api", "-n", NS, "--timeout=240s")
        return {"segundos_rollout": round(time.perf_counter() - t0, 2)}

    carga, evento = load_with_event("carga-rollout", a.usuarios_fallo, a.duracion_fallo + 30, 15, action)
    wait_ready(2)
    res["5_rollout"] = {"evento": evento, "carga": carga}
    log(f"   rollout en {evento['segundos_rollout']} s | errores={carga['errores']} ({carga['tasa_error_pct']}%)")


def prueba_6(res: dict, a) -> None:
    log("== Prueba 6: autoescalado HPA por CPU ==")
    if subprocess.run(["kubectl", "top", "pods", "-n", NS], capture_output=True).returncode != 0:
        log("   metrics-server no disponible: ejecute 'minikube addons enable metrics-server' y espere 1 min.")
        res["6_hpa"] = {"omitida": "metrics-server no disponible"}
        return
    kubectl("apply", "-f", str(ROOT / "k8s" / "api-hpa.yaml"))
    wait_ready(2)
    time.sleep(20)  # deja que el HPA lea métricas en reposo
    samples: list[dict] = []
    stop = threading.Event()
    t_origin = time.perf_counter()

    def sampler():
        while not stop.is_set():
            try:
                h = kjson("get", "hpa", "api", "-n", NS)
                cur = (h.get("status", {}).get("currentMetrics") or [{}])[0]
                cpu = cur.get("resource", {}).get("current", {}).get("averageUtilization")
                st = deploy_status()
                samples.append({"t": round(time.perf_counter() - t_origin, 1), "cpu_pct": cpu,
                                "deseadas": h["status"].get("desiredReplicas"), "listas": st["listas"]})
            except Exception:
                pass
            stop.wait(5)

    th = threading.Thread(target=sampler, daemon=True)
    th.start()
    start_load("carga-hpa", a.usuarios_hpa, a.duracion_hpa)
    t_carga_ini = round(time.perf_counter() - t_origin, 1)
    carga = resumen(finish_load("carga-hpa", a.duracion_hpa))
    t_carga_fin = round(time.perf_counter() - t_origin, 1)
    log(f"   carga terminada; observando la reducción durante {a.observar_bajada} s")
    time.sleep(a.observar_bajada)
    stop.set(); th.join()
    max_rep = max((s["listas"] for s in samples), default=0)
    primer = next((s["t"] for s in samples if s["listas"] > 2), None)
    res["6_hpa"] = {
        "min_replicas": 2, "max_replicas": 6, "objetivo_cpu_pct": 60,
        "t_inicio_carga_s": t_carga_ini, "t_fin_carga_s": t_carga_fin,
        "replicas_maximas": max_rep,
        "segundos_hasta_primer_escalado": round(primer - t_carga_ini, 1) if primer else None,
        "replicas_finales": samples[-1]["listas"] if samples else None,
        "muestras": samples, "carga": carga,
    }
    log(f"   réplicas: 2 -> {max_rep} -> {res['6_hpa']['replicas_finales']} | rps={carga['rps']} "
        f"p95={carga['lat_p95_ms']} ms errores={carga['tasa_error_pct']}%")


# --------------------------------------------------------------------------- gráficos
def charts(res: dict) -> list[str]:
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        log("matplotlib no instalado: se omiten los gráficos")
        return []
    files = []
    fallos = [(k, t) for k, t in [("3_eliminar_pod", "Eliminación de un pod"),
                                  ("4_caida_proceso", "Caída del proceso uvicorn"),
                                  ("5_rollout", "Actualización progresiva")] if k in res]
    if fallos:
        fig, axes = plt.subplots(len(fallos), 1, figsize=(9, 2.6 * len(fallos)), squeeze=False)
        for ax, (k, title) in zip(axes[:, 0], fallos):
            tl = res[k]["carga"]["linea_tiempo"]
            xs = [p[0] for p in tl]
            ax.plot(xs, [p[1] for p in tl], color="#2b8a3e", label="exitosas/s")
            ax.bar(xs, [p[2] for p in tl], color="#c92a2a", label="errores/s")
            ev = res[k]["evento"]
            ax.axvline(ev["t_evento_s"], color="k", ls="--", lw=1)
            dur = ev.get("segundos_recuperacion") or ev.get("segundos_rollout")
            ax.axvspan(ev["t_evento_s"], ev["t_evento_s"] + dur, color="#ffd43b", alpha=.3, label="recuperación")
            ax.set_title(f"{title}: {res[k]['carga']['errores']} errores de {res[k]['carga']['peticiones']}")
            ax.set_ylabel("peticiones/s"); ax.grid(alpha=.3)
        axes[-1, 0].set_xlabel("segundos de prueba"); axes[0, 0].legend(loc="lower right", fontsize=8)
        fig.tight_layout(); path = OUT_DIR / "k8s_recuperacion.png"; fig.savefig(path, dpi=150); plt.close(fig)
        files.append(path.name)
    h = res.get("6_hpa", {})
    if h.get("muestras"):
        s = h["muestras"]
        fig, ax = plt.subplots(figsize=(9, 3.8))
        ax.step([x["t"] for x in s], [x["listas"] for x in s], where="post", color="#5f3dc4", label="réplicas listas")
        ax.set_ylabel("réplicas"); ax.set_xlabel("segundos"); ax.set_ylim(0, 7)
        ax.axvspan(h["t_inicio_carga_s"], h["t_fin_carga_s"], color="#ffd43b", alpha=.25, label="carga activa")
        ax2 = ax.twinx()
        ax2.plot([x["t"] for x in s], [x["cpu_pct"] or 0 for x in s], color="#e8590c", alpha=.8, label="CPU % (sobre request)")
        ax2.axhline(60, color="#e8590c", ls=":", lw=1); ax2.set_ylabel("CPU %")
        lines = ax.get_legend_handles_labels(); lines2 = ax2.get_legend_handles_labels()
        ax.legend(lines[0] + lines2[0], lines[1] + lines2[1], loc="upper right", fontsize=8)
        ax.set_title("Autoescalado HPA de la API"); ax.grid(alpha=.3)
        fig.tight_layout(); path = OUT_DIR / "k8s_hpa.png"; fig.savefig(path, dpi=150); plt.close(fig)
        files.append(path.name)
    if "1_linea_base" in res and "2_escalado_manual" in res:
        a, b = res["1_linea_base"], res["2_escalado_manual"]
        fig, axes = plt.subplots(1, 2, figsize=(8, 3.4))
        axes[0].bar(["2 réplicas", "4 réplicas"], [a["rps"], b["rps"]], color=["#868e96", "#5f3dc4"])
        axes[0].set_title("Peticiones por segundo")
        axes[1].bar(["2 réplicas", "4 réplicas"], [a["lat_p95_ms"], b["lat_p95_ms"]], color=["#868e96", "#5f3dc4"])
        axes[1].set_title("Latencia p95 (ms)")
        for ax in axes:
            ax.grid(axis="y", alpha=.3)
        fig.tight_layout(); path = OUT_DIR / "k8s_escalado_manual.png"; fig.savefig(path, dpi=150); plt.close(fig)
        files.append(path.name)
    return files


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--solo", type=int, nargs="+", choices=range(1, 7), help="pruebas a ejecutar (1-6)")
    p.add_argument("--usuarios", type=int, default=50, help="usuarios para pruebas 1 y 2")
    p.add_argument("--duracion", type=int, default=45)
    p.add_argument("--usuarios-fallo", type=int, default=20, help="usuarios para pruebas 3, 4 y 5")
    p.add_argument("--duracion-fallo", type=int, default=60)
    p.add_argument("--usuarios-hpa", type=int, default=150)
    p.add_argument("--duracion-hpa", type=int, default=180)
    p.add_argument("--observar-bajada", type=int, default=240)
    a = p.parse_args()

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    ctx = kubectl("config", "current-context", quiet=True).strip()
    nodes = kjson("get", "nodes")["items"]
    res: dict = {
        "fecha": datetime.now().isoformat(timespec="seconds"),
        "contexto": ctx,
        "nodo": {"cpu": nodes[0]["status"]["capacity"]["cpu"], "memoria": nodes[0]["status"]["capacity"]["memory"],
                 "kubelet": nodes[0]["status"]["nodeInfo"]["kubeletVersion"]},
        "parametros": vars(a),
    }
    log(f"Contexto {ctx} | nodo {res['nodo']}")
    snapshot("Estado inicial")
    ensure_load_configmap()
    # Las pruebas 1-5 se hacen sin HPA para controlar las réplicas a mano
    kubectl("delete", "hpa", "api", "-n", NS, "--ignore-not-found")

    pruebas = {1: prueba_1, 2: prueba_2, 3: prueba_3, 4: prueba_4, 5: prueba_5, 6: prueba_6}
    for n in a.solo or sorted(pruebas):
        try:
            pruebas[n](res, a)
        except Exception as exc:  # se registra y se continúa con la siguiente prueba
            log(f"   ERROR en la prueba {n}: {exc}")
            res[f"{n}_error"] = str(exc)

    res["estado_final"] = snapshot("Estado final")
    res["eventos"] = kubectl("get", "events", "-n", NS, "--sort-by=.lastTimestamp", check=False).splitlines()[-40:]
    res["graficos"] = charts(res)
    (OUT_DIR / "resultados_k8s.json").write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    (OUT_DIR / "registro_k8s.txt").write_text("\n".join(LOG_LINES) + "\n", encoding="utf-8")
    log(f"Resultados en {OUT_DIR}")


if __name__ == "__main__":
    sys.exit(main())
