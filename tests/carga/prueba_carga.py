"""Pruebas de carga y estrés de la API REST.

Solo usa la librería estándar de Python, así que también corre dentro del clúster
de Kubernetes con la imagen de la API (ver k8s/pruebas/). Si psutil está instalado
y se indica --server-pid, registra además el consumo de CPU y memoria del servidor.

Cada usuario virtual es un hilo con una conexión HTTP persistente que repite
peticiones sin pausa (modelo de bucle cerrado), con esta mezcla de endpoints:

    35 %  GET  /api/stats/summary        15 %  GET  /api/titles?q=...
    15 %  GET  /api/stats/by-year        10 %  POST /api/predict
    15 %  GET  /api/stats/top-genres     10 %  GET  /health

Fases:
    carga  : niveles fijos de concurrencia (por defecto 1, 10, 25, 50, 100)
    estrés : sube la concurrencia (150, 200, 300, 400, 600) hasta que la tasa de
             error supere 5 % o la latencia p95 supere 2 s
    pico   : salto brusco de 1 a la concurrencia máxima y vuelta a 1

Uso:
    python tests/carga/prueba_carga.py --url http://localhost:8000 --server-pid <PID>
    python tests/carga/prueba_carga.py --url http://api:8000 --fase carga --duracion 20
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import random
import statistics
import sys
import threading
import time
from collections import defaultdict
from urllib.parse import urlparse

QUERIES = ["love", "war", "family", "crime", "school", "space", "music", "dog", "city", "secret"]
DESCRIPTIONS = [
    ("A curious young penguin and his friends learn about sharing and friendship.", "Kids' TV", "TV Show"),
    ("A group of high school students navigate first love and family pressure.", "Teen Movies", "Movie"),
    ("A drug cartel boss wages a brutal war against police in a violent city.", "Thrillers", "Movie"),
    ("A detective hunts a brutal serial killer in a dark city.", "Crime TV Shows", "TV Show"),
]
MIX = [
    (35, "summary"), (15, "by-year"), (15, "top-genres"), (15, "titles"), (10, "predict"), (10, "health"),
]
WEIGHTS = [w for w, _ in MIX]
NAMES = [n for _, n in MIX]


def build_request(name: str, rnd: random.Random) -> tuple[str, str, bytes | None]:
    if name == "summary":
        return "GET", "/api/stats/summary", None
    if name == "by-year":
        return "GET", "/api/stats/by-year", None
    if name == "top-genres":
        return "GET", "/api/stats/top-genres?n=10", None
    if name == "titles":
        return "GET", f"/api/titles?q={rnd.choice(QUERIES)}&page=1&size=20", None
    if name == "health":
        return "GET", "/health", None
    desc, genres, kind = rnd.choice(DESCRIPTIONS)
    body = json.dumps({"description": desc, "listed_in": genres, "type": kind,
                       "release_year": 2019, "duration_value": 95 if kind == "Movie" else 1})
    return "POST", "/api/predict", body.encode()


def percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    values = sorted(values)
    k = (len(values) - 1) * p / 100
    f, c = int(k), min(int(k) + 1, len(values) - 1)
    return values[f] + (values[c] - values[f]) * (k - f)


class ResourceMonitor(threading.Thread):
    """Muestrea CPU y memoria del proceso servidor (y sus hijos) cada 0,5 s."""

    def __init__(self, pid: int | None):
        super().__init__(daemon=True)
        self.samples: list[tuple[float, float]] = []
        self._halt = threading.Event()
        self._cache = {}
        self.enabled = False
        if pid:
            try:
                import psutil
                self.root = psutil.Process(pid)
                self.psutil = psutil
                self.enabled = True
            except Exception as exc:  # psutil no instalado o PID inexistente
                print(f"[aviso] sin monitoreo de recursos: {exc}", file=sys.stderr)

    def _procs(self):
        """Proceso raíz e hijos (workers de uvicorn); reutiliza objetos para medir CPU entre muestras."""
        current = [self.root, *self.root.children(recursive=True)]
        procs = []
        for p in current:
            if p.pid not in self._cache:
                p.cpu_percent(None)
                self._cache[p.pid] = p
            procs.append(self._cache[p.pid])
        return procs

    def run(self):
        if not self.enabled:
            return
        self._procs()
        while not self._halt.wait(0.5):
            try:
                procs = self._procs()
                cpu = sum(p.cpu_percent(None) for p in procs)
                rss = sum(p.memory_info().rss for p in procs) / 2**20
                self.samples.append((cpu, rss))
            except self.psutil.Error:
                pass

    def window(self):
        mark = len(self.samples)
        return lambda: self.samples[mark:]

    def stop(self):
        self._halt.set()


def run_level(base: urlparse, users: int, seconds: float, timeout: float, seed: int) -> dict:
    """Ejecuta `users` hilos durante `seconds` y devuelve las métricas del nivel."""
    lat = defaultdict(list)
    errors = defaultdict(int)
    timeline = defaultdict(lambda: [0, 0])  # segundo -> [exitosas, errores]
    status_count = defaultdict(int)
    lock = threading.Lock()
    deadline = time.perf_counter() + seconds
    start_gate = threading.Barrier(users + 1)

    def user(idx: int):
        rnd = random.Random(seed * 1000 + idx)
        conn = None
        local_lat, local_err, local_status = defaultdict(list), defaultdict(int), defaultdict(int)
        local_tl = defaultdict(lambda: [0, 0])
        start_gate.wait()
        t_origin = deadline - seconds
        while time.perf_counter() < deadline:
            name = rnd.choices(NAMES, WEIGHTS)[0]
            method, path, body = build_request(name, rnd)
            t0 = time.perf_counter()
            try:
                if conn is None:
                    conn = http.client.HTTPConnection(base.hostname, base.port or 80, timeout=timeout)
                headers = {"Content-Type": "application/json"} if body else {}
                conn.request(method, path, body=body, headers=headers)
                resp = conn.getresponse()
                resp.read()
                elapsed = time.perf_counter() - t0
                local_status[resp.status] += 1
                if resp.status >= 400:
                    local_err[name] += 1
                    local_tl[int(t0 - t_origin)][1] += 1
                else:
                    local_lat[name].append(elapsed)
                    local_tl[int(t0 - t_origin)][0] += 1
            except Exception:
                local_err[name] += 1
                local_status["conexion"] += 1
                local_tl[int(t0 - t_origin)][1] += 1
                if conn is not None:
                    conn.close()
                conn = None
        if conn is not None:
            conn.close()
        with lock:
            for k, v in local_lat.items():
                lat[k].extend(v)
            for k, v in local_err.items():
                errors[k] += v
            for k, v in local_status.items():
                status_count[k] += v
            for k, (o, e) in local_tl.items():
                timeline[k][0] += o
                timeline[k][1] += e

    threads = [threading.Thread(target=user, args=(i,), daemon=True) for i in range(users)]
    for t in threads:
        t.start()
    start_gate.wait()
    t_start = time.perf_counter()
    for t in threads:
        t.join(seconds + timeout + 5)
    wall = time.perf_counter() - t_start

    all_lat = [x for v in lat.values() for x in v]
    ok = len(all_lat)
    err = sum(errors.values())
    total = ok + err
    ms = lambda s: round(s * 1000, 1)
    return {
        "usuarios": users,
        "duracion_s": round(wall, 1),
        "peticiones": total,
        "exitosas": ok,
        "errores": err,
        "tasa_error_pct": round(100 * err / total, 2) if total else 0.0,
        "rps": round(ok / wall, 1) if wall else 0.0,
        "lat_media_ms": ms(statistics.fmean(all_lat)) if all_lat else 0.0,
        "lat_p50_ms": ms(percentile(all_lat, 50)),
        "lat_p90_ms": ms(percentile(all_lat, 90)),
        "lat_p95_ms": ms(percentile(all_lat, 95)),
        "lat_p99_ms": ms(percentile(all_lat, 99)),
        "lat_max_ms": ms(max(all_lat)) if all_lat else 0.0,
        "por_endpoint": {
            name: {
                "peticiones": len(lat[name]) + errors[name],
                "errores": errors[name],
                "p50_ms": ms(percentile(lat[name], 50)),
                "p95_ms": ms(percentile(lat[name], 95)),
            }
            for name in NAMES
        },
        "codigos": {str(k): v for k, v in sorted(status_count.items(), key=lambda kv: str(kv[0]))},
        "linea_tiempo": [[k, *timeline[k]] for k in sorted(timeline)],
    }


def attach_resources(result: dict, samples: list[tuple[float, float]]) -> None:
    if not samples:
        return
    cpu = [s[0] for s in samples]
    rss = [s[1] for s in samples]
    result["cpu_media_pct"] = round(statistics.fmean(cpu), 1)
    result["cpu_max_pct"] = round(max(cpu), 1)
    result["ram_media_mb"] = round(statistics.fmean(rss), 1)
    result["ram_max_mb"] = round(max(rss), 1)


def log(result: dict, fase: str) -> None:
    extra = ""
    if "cpu_media_pct" in result:
        extra = f" | CPU {result['cpu_media_pct']:>5.0f}% RAM {result['ram_max_mb']:>6.0f} MB"
    print(
        f"[{fase:<6}] usuarios={result['usuarios']:>4} rps={result['rps']:>7.1f} "
        f"p50={result['lat_p50_ms']:>7.1f} ms p95={result['lat_p95_ms']:>7.1f} ms "
        f"p99={result['lat_p99_ms']:>7.1f} ms errores={result['tasa_error_pct']:>5.2f}%{extra}",
        flush=True,
    )


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--url", default=os.environ.get("API_URL", "http://localhost:8000"))
    p.add_argument("--fase", choices=["todas", "carga", "estres", "pico"], default="todas")
    p.add_argument("--niveles", type=int, nargs="+", default=[1, 10, 25, 50, 100])
    p.add_argument("--niveles-estres", type=int, nargs="+", default=[150, 200, 300, 400, 600])
    p.add_argument("--duracion", type=float, default=30, help="segundos por nivel")
    p.add_argument("--timeout", type=float, default=10, help="timeout por petición (s)")
    p.add_argument("--umbral-error", type=float, default=5.0, help="%% de error que corta el estrés")
    p.add_argument("--umbral-p95", type=float, default=2000, help="p95 (ms) que corta el estrés")
    p.add_argument("--server-pid", type=int, help="PID del servidor para medir CPU y RAM (requiere psutil)")
    p.add_argument("--etiqueta", default="", help="texto libre que se guarda en el reporte")
    p.add_argument("--salida", help="archivo JSON de resultados")
    args = p.parse_args()

    base = urlparse(args.url)
    conn = http.client.HTTPConnection(base.hostname, base.port or 80, timeout=args.timeout)
    conn.request("GET", "/health")
    health = json.loads(conn.getresponse().read())
    conn.close()
    print(f"[inicio] {args.url} health={health}", flush=True)

    monitor = ResourceMonitor(args.server_pid)
    monitor.start()
    time.sleep(1)
    reposo = monitor.samples[-1] if monitor.samples else None

    report = {
        "url": args.url,
        "etiqueta": args.etiqueta,
        "fecha": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "cpu_logicas_cliente": os.cpu_count(),
        "config": {"duracion_s": args.duracion, "timeout_s": args.timeout, "mezcla": dict(MIX),
                   "umbral_error_pct": args.umbral_error, "umbral_p95_ms": args.umbral_p95},
        "reposo": {"cpu_pct": reposo[0], "ram_mb": round(reposo[1], 1)} if reposo else None,
        "carga": [], "estres": [], "pico": [],
    }

    def level(users: int, seconds: float, fase: str, seed: int) -> dict:
        take = monitor.window()
        result = run_level(base, users, seconds, args.timeout, seed)
        attach_resources(result, take())
        log(result, fase)
        return result

    seed = 1
    if args.fase in ("todas", "carga"):
        for users in args.niveles:
            report["carga"].append(level(users, args.duracion, "carga", seed)); seed += 1

    if args.fase in ("todas", "estres"):
        for users in args.niveles_estres:
            r = level(users, args.duracion, "estres", seed); seed += 1
            report["estres"].append(r)
            if r["tasa_error_pct"] > args.umbral_error or r["lat_p95_ms"] > args.umbral_p95:
                r["corte"] = True
                print(f"[estres] punto de saturación alcanzado con {users} usuarios", flush=True)
                break

    if args.fase in ("todas", "pico"):
        peak = max(args.niveles)
        for users, fase in [(1, "antes"), (peak, "pico"), (1, "despues")]:
            r = level(users, args.duracion / 2, "pico", seed); seed += 1
            r["momento"] = fase
            report["pico"].append(r)

    monitor.stop()
    if args.salida:
        with open(args.salida, "w", encoding="utf-8") as fh:
            json.dump(report, fh, ensure_ascii=False, indent=2)
        print(f"[ok] resultados en {args.salida}")
    else:
        print("RESULTADO_JSON " + json.dumps(report, ensure_ascii=False))


if __name__ == "__main__":
    main()
