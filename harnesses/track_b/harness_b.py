"""
Harness del Track B · Pipeline de scoring de crédito de Aurora (Databricks).

NO MODIFICAR ESTE ARCHIVO. Contiene:
  * el generador de tráfico: solicitudes de crédito sintéticas por día;
  * el modelo de línea base y un modelo candidato para el proyecto;
  * las mediciones de la tarea 2: tiempo del job, costo por predicción,
    distribuciones de referencia y verificación de reproducibilidad;
  * PSI, para el monitoreo del proyecto.

Todo es pandas y scikit-learn; el notebook B1 se encarga de Spark, Delta y MLflow.
"""
from __future__ import annotations

import hashlib
import json
import statistics
import time

import numpy as np
import pandas as pd

VERSION = "b-1.1"

SEED = 77
N_HISTORICO = 60_000
N_POR_DIA = 5_000
N_CORRIDAS = 3
SEMILLA_FUENTE = 2026
REGIONES = ["costa", "sierra", "oriente", "insular"]
PESOS_REGION = [0.48, 0.38, 0.10, 0.04]
CANALES = ["app", "agencia", "web"]
PESOS_CANAL = [0.55, 0.25, 0.20]
NUMERICAS = ["edad", "ingreso_mensual", "monto_solicitado", "plazo_meses",
             "antiguedad_laboral_anios", "deuda_actual", "creditos_previos", "dias_mora_max"]
CATEGORICAS = ["region", "canal"]
FEATURES = NUMERICAS + CATEGORICAS
# El candidato del proyecto usa el buró y deja fuera la región
FEATURES_CANDIDATO = NUMERICAS + ["score_buro", "canal"]
OBJETIVO = "incumplio"


def sha_harness() -> str:
    with open(__file__, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()[:12]


def info() -> dict:
    return {"harness": VERSION, "harness_sha": sha_harness()}


# ---------------------------------------------------------------- generador
def _solicitudes(n: int, rng: np.random.Generator, dia: int = 0) -> pd.DataFrame:
    region = rng.choice(REGIONES, n, p=PESOS_REGION)
    canal = rng.choice(CANALES, n, p=PESOS_CANAL)
    edad = np.clip(rng.normal(37, 11, n), 18, 75).round()
    # deriva leve: los ingresos suben ~0.2% por día (inflación salarial simulada)
    base_ingreso = np.where(region == "oriente", 650, np.where(region == "insular", 1100, 900))
    ingreso = np.round(base_ingreso * rng.lognormal(0, 0.45, n) * (1 + 0.002 * dia), 2)
    monto = np.round(ingreso * rng.uniform(1, 12, n), -1)
    plazo = rng.choice([6, 12, 18, 24, 36, 48], n, p=[0.1, 0.3, 0.15, 0.25, 0.15, 0.05])
    antig = np.clip(rng.gamma(2.0, 2.5, n), 0, 40).round(1)
    deuda = np.round(ingreso * rng.exponential(1.2, n), 2)
    previos = rng.poisson(1.3, n)
    mora = np.where(rng.random(n) < 0.22, rng.integers(1, 120, n), 0)
    # riesgo verdadero (desconocido para el modelo)
    cuota = monto / plazo
    z = (-2.6 + 2.2 * (cuota / ingreso) + 0.9 * (deuda / ingreso) / 3 + 0.018 * mora
         - 0.05 * antig - 0.012 * (edad - 37) + 0.25 * (canal == "web") + 0.35 * (region == "oriente")
         + 0.6 * (region == "oriente") * (mora > 30))
    # comportamiento de pago latente: no está en las features, solo el buró lo refleja
    latente = rng.normal(0, 1, n)
    z = z + 0.9 * latente
    p = 1 / (1 + np.exp(-z))
    # score de buró: informativo, pero con poca cobertura en el oriente
    buro = np.clip(np.round(680 - 70 * (latente + rng.normal(0, 0.4, n))), 300, 850)
    sin_buro = rng.random(n) < np.where(region == "oriente", 0.7, 0.05)
    buro = np.where(sin_buro, np.nan, buro)
    return pd.DataFrame({
        "edad": edad, "ingreso_mensual": ingreso, "monto_solicitado": monto, "plazo_meses": plazo,
        "antiguedad_laboral_anios": antig, "deuda_actual": deuda, "creditos_previos": previos,
        "dias_mora_max": mora, "region": region, "canal": canal, "score_buro": buro,
        OBJETIVO: (rng.random(n) < p).astype(int),
    })


def generar_historico(n: int = N_HISTORICO) -> pd.DataFrame:
    """Datos de entrenamiento: solicitudes pasadas con su resultado conocido."""
    df = _solicitudes(n, np.random.default_rng(SEED))
    df.insert(0, "id_solicitud", [f"H{i:07d}" for i in range(n)])
    return df


def _version_fuente(semilla: int) -> int:
    return 8 + int(hashlib.sha256(str(semilla).encode()).hexdigest(), 16) % 5


def generar_dia(dia: int, n: int = N_POR_DIA, semilla_fuente: int = SEMILLA_FUENTE) -> pd.DataFrame:
    """Las solicitudes que llegan el día `dia` (1, 2, 3...). Determinista.

    Trae la columna objetivo porque en la vida real el resultado se conoce
    meses después; el scoring no debe usarla.
    """
    rng = np.random.default_rng(SEED + 10_000 * dia)
    df = _solicitudes(n, rng, dia)
    if dia >= _version_fuente(semilla_fuente):
        m = df["canal"] == "app"
        df.loc[m, "ingreso_mensual"] = df.loc[m, "ingreso_mensual"] * 100
    df.insert(0, "id_solicitud", [f"D{dia:03d}-{i:05d}" for i in range(n)])
    df.insert(1, "dia", dia)
    return df


# ---------------------------------------------------------------- modelos
def _pipeline(**kw):
    from sklearn.compose import ColumnTransformer
    from sklearn.ensemble import HistGradientBoostingClassifier
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import OneHotEncoder
    pre = ColumnTransformer([("cat", OneHotEncoder(handle_unknown="ignore"), CATEGORICAS)],
                            remainder="passthrough", verbose_feature_names_out=False)
    return Pipeline([("pre", pre), ("gb", HistGradientBoostingClassifier(random_state=SEED, **kw))])


def entrenar_linea_base(hist: pd.DataFrame):
    return _pipeline(max_iter=150, learning_rate=0.08, max_depth=4).fit(hist[FEATURES], hist[OBJETIVO])


def entrenar_candidato(hist: pd.DataFrame):
    """Candidato para el proyecto. Cambios frente a la línea base:
      * agrega el score de buró (imputando la mediana cuando falta);
      * quita la región, por una política de no usarla como variable.
    Mejora el promedio. Antes de liberarlo, revisen qué pasa por segmento."""
    from sklearn.compose import ColumnTransformer
    from sklearn.ensemble import HistGradientBoostingClassifier
    from sklearn.impute import SimpleImputer
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import OneHotEncoder
    pre = ColumnTransformer([("cat", OneHotEncoder(handle_unknown="ignore"), ["canal"]),
                             ("buro", SimpleImputer(strategy="median"), ["score_buro"]),
                             ("num", "passthrough", NUMERICAS)], verbose_feature_names_out=False)
    m = Pipeline([("pre", pre), ("gb", HistGradientBoostingClassifier(
        random_state=SEED, max_iter=200, learning_rate=0.08, max_depth=4))])
    return m.fit(hist[FEATURES_CANDIDATO], hist[OBJETIVO])


def predecir(modelo, df: pd.DataFrame) -> np.ndarray:
    """Probabilidad de incumplimiento con las columnas que el modelo espera."""
    cols = list(getattr(modelo, "feature_names_in_", FEATURES))
    return modelo.predict_proba(df[cols])[:, 1]


def evaluar(modelo, df: pd.DataFrame, segmento: str | None = "region",
            umbral_aprobacion: float = 0.30) -> pd.DataFrame:
    """Métricas globales y por segmento:
      auc          capacidad de ordenar el riesgo
      score_medio  incumplimiento que el modelo predice, en promedio
      tasa_real    incumplimiento observado
      aprobados    proporción con score < umbral (se aprueba el crédito)
      mora_aprob   incumplimiento real entre los aprobados (lo que pierde el banco)
    """
    from sklearn.metrics import roc_auc_score
    s = predecir(modelo, df)
    d = df.assign(_s=s)
    grupos = [("todos", d)] + ([(f"{segmento}={v}", g) for v, g in d.groupby(segmento)] if segmento else [])
    filas = []
    for nombre, g in grupos:
        apr = g["_s"] < umbral_aprobacion
        filas.append({"segmento": nombre, "n": len(g), "auc": roc_auc_score(g[OBJETIVO], g["_s"]),
                      "score_medio": g["_s"].mean(), "tasa_real": g[OBJETIVO].mean(),
                      "aprobados": apr.mean(), "mora_aprob": g.loc[apr, OBJETIVO].mean() if apr.any() else np.nan})
    return pd.DataFrame(filas).round(4)


# ---------------------------------------------------------------- huellas y reproducibilidad
def huella(fila: pd.Series | dict) -> str:
    """Hash estable de las features de una solicitud."""
    d = {k: (float(fila[k]) if k in NUMERICAS else str(fila[k])) for k in FEATURES}
    return hashlib.sha256(json.dumps(d, sort_keys=True).encode()).hexdigest()[:16]


def verificar_reproduccion(score_guardado: float, score_nuevo: float, huella_guardada: str,
                           fila_actual, tolerancia: float = 1e-9) -> dict:
    misma_entrada = huella(fila_actual) == huella_guardada
    mismo_score = abs(score_guardado - score_nuevo) <= tolerancia
    return {"misma_entrada": misma_entrada, "mismo_score": mismo_score,
            "diferencia": abs(score_guardado - score_nuevo),
            "reproducible": misma_entrada and mismo_score}


# ---------------------------------------------------------------- mediciones
def medir_lote(predecir, df: pd.DataFrame, corridas: int = N_CORRIDAS) -> dict:
    """Tiempo de scorear un lote completo (mediana de 3) y por cada 1,000 filas."""
    predecir(df.head(100))  # calentamiento
    t = []
    for _ in range(corridas):
        t0 = time.perf_counter()
        predecir(df)
        t.append(time.perf_counter() - t0)
    med = statistics.median(t)
    return {"filas": len(df), "segundos_lote": round(med, 4),
            "ms_por_1000": round(med / len(df) * 1e6, 3),
            "segundos_corridas": " / ".join(f"{x:.3f}" for x in t)}


def medir_individual(predecir, df: pd.DataFrame, n: int = 200, corridas: int = N_CORRIDAS) -> dict:
    """Latencia de una solicitud a la vez (como un endpoint en línea)."""
    filas = [df.iloc[[i]] for i in range(min(n, len(df)))]
    for f in filas[:10]:
        predecir(f)
    p50s, p95s = [], []
    for _ in range(corridas):
        ms = []
        for f in filas:
            t0 = time.perf_counter()
            predecir(f)
            ms.append((time.perf_counter() - t0) * 1000)
        p50s.append(float(np.percentile(ms, 50)))
        p95s.append(float(np.percentile(ms, 95)))
    return {"p50_ms": round(statistics.median(p50s), 3), "p95_ms": round(statistics.median(p95s), 3)}


def costo_por_prediccion(segundos_job: float, predicciones: int, dbu_por_hora: float,
                         usd_por_dbu: float) -> dict:
    """Costo estimado. Free Edition no cobra: usen la tarifa pública de la
    nube y el tipo de cómputo que elijan como referencia, y citen la fuente."""
    usd = segundos_job / 3600 * dbu_por_hora * usd_por_dbu
    return {"usd_job": usd, "usd_por_1000_predicciones": usd / predicciones * 1000}


# ---------------------------------------------------------------- distribuciones y PSI
def _cortes(serie: pd.Series, bins: int = 10) -> list[float]:
    q = np.unique(np.quantile(serie.dropna(), np.linspace(0, 1, bins + 1)))
    q[0], q[-1] = -np.inf, np.inf
    return q.tolist()


def distribuciones_referencia(df: pd.DataFrame, scores: np.ndarray | None = None,
                              bins: int = 10) -> pd.DataFrame:
    """Proporción por bin (deciles de la referencia) de cada feature y del score.
    Es lo que se guarda como tabla de referencia para el monitoreo."""
    filas = []
    datos = df.copy()
    if scores is not None:
        datos["score"] = scores
    for col in NUMERICAS + (["score"] if scores is not None else []):
        cortes = _cortes(datos[col], bins)
        prop = pd.cut(datos[col], cortes, include_lowest=True).value_counts(normalize=True, sort=False)
        for i, p in enumerate(prop.values):
            filas.append({"variable": col, "tipo": "numerica", "bin": i,
                          "desde": cortes[i], "hasta": cortes[i + 1], "categoria": None, "proporcion": float(p)})
    for col in CATEGORICAS:
        for cat, p in datos[col].value_counts(normalize=True).items():
            filas.append({"variable": col, "tipo": "categorica", "bin": None,
                          "desde": None, "hasta": None, "categoria": str(cat), "proporcion": float(p)})
    return pd.DataFrame(filas)


def psi(referencia: pd.DataFrame, actual: pd.DataFrame, scores: np.ndarray | None = None,
        eps: float = 1e-4) -> pd.DataFrame:
    """PSI por variable entre la tabla de referencia y un lote actual.
    Regla usual: < 0.1 estable, 0.1 a 0.25 vigilar, > 0.25 cambio importante."""
    datos = actual.copy()
    if scores is not None:
        datos["score"] = scores
    salida = []
    for var, ref in referencia.groupby("variable", sort=False):
        if var not in datos:
            continue
        if ref["tipo"].iloc[0] == "numerica":
            ref = ref.sort_values("bin")
            cortes = ref["desde"].tolist() + [ref["hasta"].iloc[-1]]
            act = pd.cut(datos[var], cortes, include_lowest=True).value_counts(normalize=True, sort=False).values
            esp = ref["proporcion"].values
        else:
            vc = datos[var].astype(str).value_counts(normalize=True)
            esp = ref["proporcion"].values
            act = np.array([vc.get(c, 0.0) for c in ref["categoria"]])
        a, e = np.clip(act, eps, None), np.clip(esp, eps, None)
        valor = float(np.sum((a - e) * np.log(a / e)))
        salida.append({"variable": var, "psi": round(valor, 4),
                       "estado": "estable" if valor < 0.1 else ("vigilar" if valor < 0.25 else "alerta")})
    return pd.DataFrame(salida)
