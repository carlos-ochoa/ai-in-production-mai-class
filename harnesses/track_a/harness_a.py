"""
Harness del Track A · Servir un LLM (vLLM en Colab con GPU T4).

NO MODIFICAR ESTE ARCHIVO. Todas las mediciones del curso (tarea 2 y proyecto)
se hacen con esta versión. El hash SHA-256 de este archivo queda en cada fila.

Qué hace:
  1. Levanta un servidor compatible con OpenAI (vLLM por defecto).
  2. Genera carga de lazo cerrado: C clientes concurrentes, cada uno manda una
     solicitud, espera la respuesta completa y manda la siguiente.
  3. Cada solicitud tiene exactamente TOKENS_ENTRADA tokens de entrada (se mandan
     como IDs de token) y genera exactamente TOKENS_SALIDA tokens (ignore_eos).
  4. Mide TTFT, ITL, latencia total, throughput y goodput (solicitudes por
     segundo que cumplen el SLO de TTFT), 3 corridas por nivel, mediana.

El generador de carga solo habla HTTP con /v1/completions, así que sirve igual
con vLLM, llama.cpp server u otro servidor compatible.
"""
from __future__ import annotations

import asyncio
import csv
import hashlib
import json
import os
import random
import statistics
import subprocess
import time
import urllib.request

VERSION = "a-1.1"

# ---------------------------------------------------------------- parámetros fijos
SEED = 77
MODELO = "Qwen/Qwen2.5-1.5B-Instruct"
TOKENS_ENTRADA = 1000
TOKENS_SALIDA = 200
CONCURRENCIAS = (1, 2, 4, 8, 16, 32, 64)
N_CORRIDAS = 3
N_CALENTAMIENTO = 4
SLO_TTFT_S = 1.0
RANGO_IDS = (1000, 30000)   # IDs de token "comunes" en vocabularios de LLM modernos
TIMEOUT_S = 600
ARCHIVO_RESULTADOS = "resultados_track_a.csv"
URL_BASE = "http://localhost:8000"


def _sha_harness() -> str:
    with open(__file__, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()[:12]


def solicitudes_por_nivel(c: int) -> int:
    """Suficientes solicitudes para que cada cliente haga al menos 3."""
    return max(20, 3 * c)


# ---------------------------------------------------------------- servidor
def iniciar_vllm(modelo: str = MODELO, args_extra: list[str] | None = None,
                 puerto: int = 8000, espera_max_s: int = 900, log: str = "vllm.log"):
    """Arranca `vllm serve` en segundo plano y espera a que responda /health.

    Lo fijo: FP16 (la T4 no soporta bfloat16) y un largo máximo que alcanza para
    1,000 + 200 tokens. En el proyecto, las palancas van en args_extra, por
    ejemplo ["--enable-prefix-caching"], ["--max-num-seqs", "32"] o
    ["--quantization", "awq"] con un modelo AWQ.
    """
    cmd = ["vllm", "serve", modelo, "--dtype", "half", "--max-model-len", "2048",
           "--port", str(puerto), "--gpu-memory-utilization", "0.90"] + list(args_extra or [])
    print("Comando:", " ".join(cmd))
    f = open(log, "w")
    proc = subprocess.Popen(cmd, stdout=f, stderr=subprocess.STDOUT)
    t0 = time.time()
    while time.time() - t0 < espera_max_s:
        if proc.poll() is not None:
            raise RuntimeError(f"El servidor terminó con código {proc.returncode}. Revisen {log}.")
        try:
            urllib.request.urlopen(f"http://localhost:{puerto}/health", timeout=2)
            print(f"Servidor listo en {time.time() - t0:.0f} s")
            proc.comando = " ".join(cmd)
            return proc
        except Exception:
            time.sleep(5)
    proc.terminate()
    raise TimeoutError(f"El servidor no respondió en {espera_max_s} s. Revisen {log}.")


def detener(proc) -> None:
    proc.terminate()
    try:
        proc.wait(timeout=60)
    except subprocess.TimeoutExpired:
        proc.kill()


def gpu() -> str:
    try:
        return subprocess.run(["nvidia-smi", "--query-gpu=name,memory.total,driver_version",
                               "--format=csv,noheader"], capture_output=True, text=True,
                              timeout=10).stdout.strip()
    except Exception:
        return "sin GPU visible"


# ---------------------------------------------------------------- prompts
def construir_prompts(n: int, tokens_entrada: int = TOKENS_ENTRADA, prefijo_compartido: int = 0,
                      semilla: int = SEED) -> list[list[int]]:
    """n prompts de exactamente `tokens_entrada` tokens, como listas de IDs.

    Cada prompt es distinto, para que el prefix caching no ayude por accidente.
    Con prefijo_compartido > 0, los primeros tokens son iguales en todos (el
    caso de un system prompt largo), para medir el prefix caching a propósito.
    """
    rng = random.Random(semilla)
    a, b = RANGO_IDS
    prefijo = [rng.randrange(a, b) for _ in range(prefijo_compartido)]
    return [prefijo + [rng.randrange(a, b) for _ in range(tokens_entrada - prefijo_compartido)]
            for _ in range(n)]


# ---------------------------------------------------------------- una solicitud
async def _una(cliente, url, modelo, prompt, tokens_salida):
    cuerpo = {"model": modelo, "prompt": prompt, "max_tokens": tokens_salida, "temperature": 0,
              "stream": True, "ignore_eos": True, "stream_options": {"include_usage": True}}
    r = {"ok": False, "ttft": None, "itl": [], "e2e": None, "tokens": 0, "error": ""}
    t0 = time.perf_counter()
    ultimo = None
    try:
        async with cliente.stream("POST", f"{url}/v1/completions", json=cuerpo) as resp:
            if resp.status_code != 200:
                r["error"] = f"HTTP {resp.status_code}: {(await resp.aread())[:200]!r}"
                return r
            async for linea in resp.aiter_lines():
                if not linea.startswith("data:"):
                    continue
                dato = linea[5:].strip()
                if dato == "[DONE]":
                    break
                msg = json.loads(dato)
                if msg.get("usage"):
                    r["tokens"] = msg["usage"].get("completion_tokens", r["tokens"])
                if not msg.get("choices") or not msg["choices"][0].get("text"):
                    continue
                ahora = time.perf_counter()
                if ultimo is None:
                    r["ttft"] = ahora - t0
                else:
                    r["itl"].append(ahora - ultimo)
                ultimo = ahora
                if not r["tokens"]:
                    r["_chunks"] = r.get("_chunks", 0) + 1
        r["e2e"] = time.perf_counter() - t0
        r["tokens"] = r["tokens"] or r.pop("_chunks", 0)
        r.pop("_chunks", None)
        r["ok"] = r["ttft"] is not None
    except Exception as e:  # noqa: BLE001
        r["error"] = repr(e)[:200]
    return r


async def _nivel(url, modelo, prompts, concurrencia, tokens_salida):
    import httpx
    cola = list(prompts)
    resultados = []
    limites = httpx.Limits(max_connections=concurrencia + 4, max_keepalive_connections=concurrencia + 4)
    async with httpx.AsyncClient(timeout=TIMEOUT_S, limits=limites) as cliente:
        async def trabajador():
            while cola:
                p = cola.pop()
                resultados.append(await _una(cliente, url, modelo, p, tokens_salida))
        t0 = time.perf_counter()
        await asyncio.gather(*(trabajador() for _ in range(concurrencia)))
        duracion = time.perf_counter() - t0
    return resultados, duracion


def _correr(coro):
    """asyncio.run no funciona dentro de Jupyter/Colab (ya hay un loop)."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    import nest_asyncio
    nest_asyncio.apply()
    return asyncio.get_event_loop().run_until_complete(coro)


def _p(v, q):
    if not v:
        return float("nan")
    v = sorted(v)
    k = (len(v) - 1) * q / 100
    f = int(k); c = min(f + 1, len(v) - 1)
    return v[f] + (v[c] - v[f]) * (k - f)


def _resumen(res, duracion, slo_ttft_s):
    ok = [r for r in res if r["ok"]]
    ttft = [r["ttft"] for r in ok]
    itl = [x for r in ok for x in r["itl"]]
    e2e = [r["e2e"] for r in ok]
    tokens = sum(r["tokens"] for r in ok)
    cumplen = sum(1 for r in ok if r["ttft"] <= slo_ttft_s)
    return {
        "ttft_p50_ms": _p(ttft, 50) * 1000, "ttft_p95_ms": _p(ttft, 95) * 1000,
        "itl_p50_ms": _p(itl, 50) * 1000, "itl_p95_ms": _p(itl, 95) * 1000,
        "e2e_p50_s": _p(e2e, 50), "e2e_p95_s": _p(e2e, 95),
        "throughput_tok_s": tokens / duracion, "req_s": len(ok) / duracion,
        "goodput_req_s": cumplen / duracion, "pct_cumple_slo": cumplen / max(1, len(res)),
        "errores": len(res) - len(ok),
        "primer_error": next((r["error"] for r in res if not r["ok"]), ""),
    }


# ---------------------------------------------------------------- barrido
def barrido(nombre: str, modelo: str = MODELO, url: str = URL_BASE,
            concurrencias=CONCURRENCIAS, corridas: int = N_CORRIDAS,
            tokens_entrada: int = TOKENS_ENTRADA, tokens_salida: int = TOKENS_SALIDA,
            prefijo_compartido: int = 0, slo_ttft_s: float = SLO_TTFT_S,
            notas: str = "", archivo: str = ARCHIVO_RESULTADOS) -> list[dict]:
    """Mide todos los niveles de concurrencia y guarda una fila por nivel."""
    print(f"Harness {VERSION} ({_sha_harness()}) · {nombre}")
    calentamiento = construir_prompts(N_CALENTAMIENTO, tokens_entrada, prefijo_compartido, semilla=SEED - 1)
    res, _ = _correr(_nivel(url, modelo, calentamiento, min(4, N_CALENTAMIENTO), tokens_salida))
    if not any(r["ok"] for r in res):
        raise RuntimeError(f"El calentamiento falló: {res[0]['error']}")

    filas = []
    for c in concurrencias:
        resumenes = []
        for k in range(corridas):
            prompts = construir_prompts(solicitudes_por_nivel(c), tokens_entrada,
                                        prefijo_compartido, semilla=SEED + 1000 * c + k)
            res, dur = _correr(_nivel(url, modelo, prompts, c, tokens_salida))
            resumenes.append(_resumen(res, dur, slo_ttft_s))
        med = {m: statistics.median(r[m] for r in resumenes)
               for m in resumenes[0] if m != "primer_error"}
        fila = {
            "fecha": time.strftime("%Y-%m-%d %H:%M"), "nombre": nombre, "concurrencia": c,
            **{m: round(v, 3) for m, v in med.items()},
            "ttft_p95_ms_corridas": " / ".join(f"{r['ttft_p95_ms']:.0f}" for r in resumenes),
            "primer_error": next((r["primer_error"] for r in resumenes if r["primer_error"]), ""),
            "slo_ttft_s": slo_ttft_s, "tokens_entrada": tokens_entrada, "tokens_salida": tokens_salida,
            "prefijo_compartido": prefijo_compartido, "solicitudes": solicitudes_por_nivel(c),
            "modelo": modelo, "gpu": gpu(), "notas": notas,
            "harness": VERSION, "harness_sha": _sha_harness(),
        }
        filas.append(fila)
        print(f"  C={c:>3}  TTFT p95 {fila['ttft_p95_ms']:>8.0f} ms  ITL p50 {fila['itl_p50_ms']:>6.1f} ms  "
              f"{fila['throughput_tok_s']:>7.0f} tok/s  goodput {fila['goodput_req_s']:.2f} req/s"
              + (f"  errores {fila['errores']:.0f}" if fila["errores"] else ""))
    nuevo = not os.path.exists(archivo)
    with open(archivo, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(filas[0]))
        if nuevo:
            w.writeheader()
        w.writerows(filas)
    print(f"Guardado en {archivo}. Codo: C={codo(filas)}")
    return filas


def codo(filas: list[dict]) -> int:
    """Concurrencia donde el goodput deja de crecer (máximo, desempatando por la menor)."""
    mejor = max(f["goodput_req_s"] for f in filas)
    return min(f["concurrencia"] for f in filas if f["goodput_req_s"] >= 0.97 * mejor)


# ---------------------------------------------------------------- costo
def costo(filas: list[dict], usd_hora_gpu: float, usd_millon_entrada_api: float,
          usd_millon_salida_api: float) -> list[dict]:
    """Costo por cada 1,000 solicitudes: GPU propia (en el nivel medido) vs API.

    usd_hora_gpu: precio por hora de una T4 en la nube que elijan (citen la fuente).
    Precios de la API: los publicados hoy por el proveedor que elijan (citen la fuente).
    """
    salida = []
    for f in filas:
        req_hora = f["req_s"] * 3600
        propio = usd_hora_gpu / req_hora * 1000 if req_hora else float("nan")
        api = (f["tokens_entrada"] * usd_millon_entrada_api + f["tokens_salida"] * usd_millon_salida_api) / 1e6 * 1000
        salida.append({"concurrencia": f["concurrencia"], "usd_1000_sol_gpu": round(propio, 4),
                       "usd_1000_sol_api": round(api, 4), "gpu_mas_barata": propio < api})
    return salida


# ---------------------------------------------------------------- gráficas
def graficas(archivo: str = ARCHIVO_RESULTADOS, salida: str = "curvas_track_a.png"):
    import matplotlib.pyplot as plt
    with open(archivo, newline="", encoding="utf-8") as f:
        filas = list(csv.DictReader(f))
    nombres = list(dict.fromkeys(r["nombre"] for r in filas))
    fig, ejes = plt.subplots(1, 3, figsize=(16, 4.5))
    for n in nombres:
        fs = [r for r in filas if r["nombre"] == n]
        c = [int(r["concurrencia"]) for r in fs]
        ejes[0].plot(c, [float(r["ttft_p95_ms"]) for r in fs], "o-", label=n)
        ejes[1].plot(c, [float(r["itl_p50_ms"]) for r in fs], "o-", label=n)
        ejes[2].plot(c, [float(r["goodput_req_s"]) for r in fs], "o-", label=f"{n} · goodput")
        ejes[2].plot(c, [float(r["req_s"]) for r in fs], "x--", alpha=0.5, label=f"{n} · req/s")
    slo = float(filas[0]["slo_ttft_s"]) * 1000
    ejes[0].axhline(slo, color="gray", ls=":", label=f"SLO TTFT {slo:.0f} ms")
    for ax, t in zip(ejes, ("TTFT p95 (ms)", "ITL p50 (ms)", "Solicitudes por segundo")):
        ax.set_xscale("log", base=2); ax.set_xlabel("Concurrencia"); ax.set_title(t)
        ax.grid(alpha=0.3); ax.legend(fontsize=8)
    ejes[0].set_yscale("log")
    fig.tight_layout()
    fig.savefig(salida, dpi=150)
    return fig
