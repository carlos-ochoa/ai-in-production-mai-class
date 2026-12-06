"""
Harness del Track C · Clasificador de intenciones (DistilBERT + Banking77) en CPU.

NO MODIFICAR ESTE ARCHIVO. Todas las mediciones del curso (tarea 2 y proyecto)
se hacen con esta versión para que los números sean comparables entre
estudiantes y entre el "antes" y el "después". El hash SHA-256 de este archivo
queda registrado en cada fila de resultados.

Uso mínimo (ver C1_medir.ipynb):

    import harness_c as H
    H.configurar()                       # fija hilos y semillas
    datos = H.cargar_banking77()
    predecir = H.predictor_hf("linea_base_distilbert")
    H.medir(predecir, nombre="linea base FP32", ruta_modelo="linea_base_distilbert", datos=datos)

`predecir` es cualquier función que recibe una lista de textos y devuelve una
lista de índices de clase (0..76). Así, cualquier técnica (cuantización, ONNX,
pruning, distillation...) se mide igual: solo cambia la función.
"""
from __future__ import annotations

import csv
import hashlib
import os
import platform
import random
import statistics
import time
import urllib.request

VERSION = "c-1.0"

# ---------------------------------------------------------------- parámetros fijos
SEED = 77
HILOS = 2            # Colab CPU gratuito expone 2 vCPU; se fija para comparar
N_LATENCIA = 500     # consultas de prueba usadas para medir latencia (batch 1)
N_CALENTAMIENTO = 20
N_CORRIDAS = 3       # se reporta la mediana de las 3
BATCH_ACCURACY = 32
MAX_LENGTH = 64      # las consultas de Banking77 son cortas; 64 tokens cubren >99%
ARCHIVO_RESULTADOS = "resultados_track_c.csv"

URLS_BANKING77 = {
    "train": "https://raw.githubusercontent.com/PolyAI-LDN/task-specific-datasets/master/banking_data/train.csv",
    "test": "https://raw.githubusercontent.com/PolyAI-LDN/task-specific-datasets/master/banking_data/test.csv",
}


def _sha_harness() -> str:
    with open(__file__, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()[:12]


# ---------------------------------------------------------------- configuración
def configurar(hilos: int = HILOS) -> None:
    """Fija hilos de CPU y semillas. Llamar UNA vez, al inicio del runtime."""
    os.environ["OMP_NUM_THREADS"] = str(hilos)
    os.environ["MKL_NUM_THREADS"] = str(hilos)
    os.environ["TOKENIZERS_PARALLELISM"] = "false"
    random.seed(SEED)
    try:
        import numpy as np
        np.random.seed(SEED)
    except ImportError:
        pass
    try:
        import torch
        torch.manual_seed(SEED)
        torch.set_num_threads(hilos)
        try:
            torch.set_num_interop_threads(1)
        except RuntimeError:
            pass  # ya fijado en este runtime
    except ImportError:
        pass
    print(f"Harness {VERSION} ({_sha_harness()}) · hilos={hilos} · semilla={SEED}")


# ---------------------------------------------------------------- datos
def cargar_banking77(carpeta: str = "banking77") -> dict:
    """Descarga Banking77 (Casanueva et al., 2020) desde el repo de PolyAI.

    Devuelve un dict con train_textos, train_etiquetas, test_textos,
    test_etiquetas y clases (77 nombres, en orden alfabético: el índice de
    clase es la posición en esta lista).
    """
    os.makedirs(carpeta, exist_ok=True)
    filas = {}
    for parte, url in URLS_BANKING77.items():
        ruta = os.path.join(carpeta, f"{parte}.csv")
        if not os.path.exists(ruta):
            urllib.request.urlretrieve(url, ruta)
        with open(ruta, newline="", encoding="utf-8") as f:
            filas[parte] = [(r["text"], r["category"]) for r in csv.DictReader(f)]
    clases = sorted({c for _, c in filas["train"]})
    idx = {c: i for i, c in enumerate(clases)}
    datos = {"clases": clases}
    for parte in ("train", "test"):
        datos[f"{parte}_textos"] = [t for t, _ in filas[parte]]
        datos[f"{parte}_etiquetas"] = [idx[c] for _, c in filas[parte]]
    assert len(clases) == 77, f"Se esperaban 77 clases, hay {len(clases)}"
    print(f"Banking77: {len(datos['train_textos'])} de entrenamiento, "
          f"{len(datos['test_textos'])} de prueba, {len(clases)} clases")
    return datos


def muestra_latencia(test_textos: list[str]) -> list[str]:
    """Las mismas N_LATENCIA consultas para todos (semilla fija)."""
    rng = random.Random(SEED)
    idx = sorted(rng.sample(range(len(test_textos)), N_LATENCIA))
    return [test_textos[i] for i in idx]


# ---------------------------------------------------------------- entorno y tamaño
def entorno() -> dict:
    cpu = platform.processor() or ""
    try:
        with open("/proc/cpuinfo") as f:
            for linea in f:
                if linea.startswith("model name"):
                    cpu = linea.split(":", 1)[1].strip()
                    break
    except OSError:
        pass
    info = {
        "harness": VERSION,
        "harness_sha": _sha_harness(),
        "cpu": cpu,
        "nucleos_visibles": os.cpu_count(),
        "python": platform.python_version(),
    }
    try:
        import torch
        info["torch"] = torch.__version__
        info["hilos_torch"] = torch.get_num_threads()
    except ImportError:
        pass
    try:
        import transformers
        info["transformers"] = transformers.__version__
    except ImportError:
        pass
    return info


def tamano_mb(ruta: str) -> float:
    """Tamaño en disco de un archivo o carpeta de modelo, en MB."""
    if os.path.isfile(ruta):
        return os.path.getsize(ruta) / 1e6
    total = 0
    for raiz, _, archivos in os.walk(ruta):
        for a in archivos:
            total += os.path.getsize(os.path.join(raiz, a))
    return total / 1e6


def _rss_mb() -> float | None:
    try:
        import psutil
        return psutil.Process().memory_info().rss / 1e6
    except ImportError:
        return None


def _percentil(valores: list[float], p: float) -> float:
    v = sorted(valores)
    k = (len(v) - 1) * p / 100
    f = int(k)
    c = min(f + 1, len(v) - 1)
    return v[f] + (v[c] - v[f]) * (k - f)


# ---------------------------------------------------------------- medición
def medir(predecir, nombre: str, ruta_modelo: str, datos: dict, notas: str = "",
          archivo: str = ARCHIVO_RESULTADOS) -> dict:
    """Mide accuracy, latencia (batch 1), tamaño y memoria de un predictor.

    predecir: función lista[str] -> lista[int]
    nombre:   etiqueta de la variante (aparece en la tabla y en la gráfica)
    ruta_modelo: archivo o carpeta del modelo, para medir el tamaño en disco
    """
    # 1. Calidad: accuracy sobre las 3,080 consultas de prueba
    textos, etiquetas = datos["test_textos"], datos["test_etiquetas"]
    preds = []
    for i in range(0, len(textos), BATCH_ACCURACY):
        preds.extend(int(p) for p in predecir(textos[i:i + BATCH_ACCURACY]))
    accuracy = sum(int(p == y) for p, y in zip(preds, etiquetas)) / len(etiquetas)

    # 2. Latencia: batch 1, como una consulta real desde la app
    muestra = muestra_latencia(textos)
    for t in muestra[:N_CALENTAMIENTO]:
        predecir([t])
    corridas = []
    for _ in range(N_CORRIDAS):
        ms = []
        for t in muestra:
            t0 = time.perf_counter()
            predecir([t])
            ms.append((time.perf_counter() - t0) * 1000)
        corridas.append({"p50": _percentil(ms, 50), "p95": _percentil(ms, 95),
                         "p99": _percentil(ms, 99), "media": statistics.fmean(ms)})

    fila = {
        "fecha": time.strftime("%Y-%m-%d %H:%M"),
        "nombre": nombre,
        "accuracy": round(accuracy, 4),
        "p50_ms": round(statistics.median(c["p50"] for c in corridas), 2),
        "p95_ms": round(statistics.median(c["p95"] for c in corridas), 2),
        "p99_ms": round(statistics.median(c["p99"] for c in corridas), 2),
        "p95_ms_corridas": " / ".join(f"{c['p95']:.2f}" for c in corridas),
        "tamano_mb": round(tamano_mb(ruta_modelo), 1),
        "rss_mb": round(_rss_mb(), 0) if _rss_mb() is not None else "",
        "notas": notas,
        **entorno(),
    }
    nuevo = not os.path.exists(archivo)
    with open(archivo, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(fila))
        if nuevo:
            w.writeheader()
        w.writerow(fila)

    print(f"\n{nombre}")
    print(f"  accuracy   {fila['accuracy']:.2%}")
    print(f"  p50 / p95  {fila['p50_ms']} / {fila['p95_ms']} ms  (p95 por corrida: {fila['p95_ms_corridas']})")
    print(f"  tamaño     {fila['tamano_mb']} MB   ·   RSS del proceso {fila['rss_mb']} MB")
    print(f"  guardado en {archivo}")
    return fila


# ---------------------------------------------------------------- predictores de referencia
def predictor_hf(carpeta_modelo: str, max_length: int = MAX_LENGTH):
    """Predictor PyTorch FP32 para un modelo guardado con save_pretrained."""
    import torch
    from transformers import AutoModelForSequenceClassification, AutoTokenizer

    tok = AutoTokenizer.from_pretrained(carpeta_modelo)
    modelo = AutoModelForSequenceClassification.from_pretrained(carpeta_modelo).eval()

    @torch.inference_mode()
    def predecir(textos):
        enc = tok(textos, padding=True, truncation=True, max_length=max_length, return_tensors="pt")
        return modelo(**enc).logits.argmax(-1).tolist()

    predecir.modelo = modelo
    predecir.tokenizer = tok
    return predecir


# ---------------------------------------------------------------- línea base común
def entrenar_linea_base(datos: dict, salida: str = "linea_base_distilbert",
                        base: str = "distilbert-base-uncased", epocas: int = 3,
                        lr: float = 5e-5, batch: int = 32, tokenizer=None, modelo=None) -> str:
    """Ajusta DistilBERT en Banking77. Se corre UNA vez (idealmente el profesor,
    en Colab con GPU) y se comparte la carpeta resultante con todos."""
    import torch
    from transformers import AutoModelForSequenceClassification, AutoTokenizer

    torch.manual_seed(SEED)
    dispositivo = "cuda" if torch.cuda.is_available() else "cpu"
    clases = datos["clases"]
    tok = tokenizer or AutoTokenizer.from_pretrained(base)
    if modelo is None:
        modelo = AutoModelForSequenceClassification.from_pretrained(
            base, num_labels=len(clases),
            id2label=dict(enumerate(clases)), label2id={c: i for i, c in enumerate(clases)})
    modelo.to(dispositivo)
    opt = torch.optim.AdamW(modelo.parameters(), lr=lr)
    textos, etiquetas = datos["train_textos"], datos["train_etiquetas"]
    pasos = epocas * ((len(textos) + batch - 1) // batch)
    sched = torch.optim.lr_scheduler.LambdaLR(opt, lambda s: max(0.0, 1 - s / pasos))
    rng = random.Random(SEED)
    for ep in range(epocas):
        orden = list(range(len(textos)))
        rng.shuffle(orden)
        modelo.train()
        perdida = 0.0
        for i in range(0, len(orden), batch):
            idx = orden[i:i + batch]
            enc = tok([textos[j] for j in idx], padding=True, truncation=True,
                      max_length=MAX_LENGTH, return_tensors="pt").to(dispositivo)
            y = torch.tensor([etiquetas[j] for j in idx], device=dispositivo)
            out = modelo(**enc, labels=y)
            out.loss.backward()
            opt.step(); sched.step(); opt.zero_grad()
            perdida += out.loss.item() * len(idx)
        print(f"época {ep + 1}/{epocas} · pérdida {perdida / len(orden):.4f}")
    modelo.eval().to("cpu")
    modelo.save_pretrained(salida)
    tok.save_pretrained(salida)
    print(f"Modelo guardado en {salida}/ ({tamano_mb(salida):.0f} MB)")
    return salida


def grafica_pareto(archivo: str = ARCHIVO_RESULTADOS, salida: str = "pareto_track_c.png"):
    """p95 contra accuracy; el área de cada punto es el tamaño en disco."""
    import matplotlib.pyplot as plt
    with open(archivo, newline="", encoding="utf-8") as f:
        filas = list(csv.DictReader(f))
    fig, ax = plt.subplots(figsize=(8, 5))
    for r in filas:
        x, y, s = float(r["p95_ms"]), float(r["accuracy"]) * 100, float(r["tamano_mb"])
        ax.scatter(x, y, s=max(20, s), alpha=0.6)
        ax.annotate(r["nombre"], (x, y), textcoords="offset points", xytext=(6, 4), fontsize=9)
    ax.set_xlabel("Latencia p95, batch 1 (ms)")
    ax.set_ylabel("Accuracy en test (%)")
    ax.set_title("Track C · frontera de Pareto (área = tamaño en disco)")
    ax.grid(alpha=0.3)
    fig.tight_layout()
    fig.savefig(salida, dpi=150)
    return fig
