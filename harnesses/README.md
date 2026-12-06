# Guía para usar el harness de medición

Cada track tiene un **harness**: un script de medición fijo (`harness_a.py`, `harness_b.py` o `harness_c.py`) y un notebook que lo usa. Con él miden dos veces:

* **El "antes"** (tarea 2): la línea base, tal como se las entregamos.
* **El "después"** (proyecto final): cada cambio que prueben, medido exactamente igual.

Como todos usan el mismo script, con las mismas cargas, semillas y repeticiones, sus números se pueden comparar entre ustedes y entre el antes y el después. Esa comparación es la evidencia de su proyecto.

## Archivos y versiones oficiales

| Track | Notebook | Harness | Versión | `harness_sha` oficial |
|---|---|---|---|---|
| A · Servir un LLM | [A1_servir_y_medir.ipynb](https://colab.research.google.com/github/carlos-ochoa/ai-in-production-mai-class/blob/main/harnesses/track_a/A1_servir_y_medir.ipynb) (abre en Colab) | [`harness_a.py`](track_a/harness_a.py) | a-1.1 | `fb183dae205e` |
| B · Operación | [B1_preparar_y_medir.ipynb](track_b/B1_preparar_y_medir.ipynb) (se sube a Databricks) | [`harness_b.py`](track_b/harness_b.py) | b-1.1 | `b93bd7ceb35b` |
| C · Edge e híbrido | [C1_medir.ipynb](https://colab.research.google.com/github/carlos-ochoa/ai-in-production-mai-class/blob/main/harnesses/track_c/C1_medir.ipynb) (abre en Colab) | [`harness_c.py`](track_c/harness_c.py) | c-1.0 | `25b868f8154c` |

En los tracks A y C el notebook descarga el harness de este repositorio. En el track B descarguen los dos archivos (botón *Download raw file* en GitHub) y súbanlos a la misma carpeta de su workspace.

---

## Las reglas (léanlas antes de empezar)

1. **No modifiquen el archivo `harness_*.py`.** Cada fila de resultados guarda el hash del archivo (`harness_sha`). Si el hash no coincide con el de la versión oficial, esa medición no cuenta.
2. **Lo que sí cambian** depende del track:
   * **A:** los argumentos del servidor (`args_extra`) o el modelo.
   * **B:** su propio código en el notebook: el job, el monitoreo, el gate de liberación.
   * **C:** la función `predecir`.
3. **Usen el entorno indicado** (GPU T4, Databricks Free Edition o CPU de Colab). Un número medido en otro hardware no se compara con nada.
4. **Midan el antes y el después en el mismo tipo de entorno**, y repitan cualquier medición cuyas 3 corridas sean muy distintas entre sí.
5. **Anoten todo lo que probaron, también lo que no funcionó.** Esa sección se evalúa en el proyecto.

---

## Track A · Servir un LLM (Colab con GPU T4)

**Archivos:** `A1_servir_y_medir.ipynb` y `harness_a.py`.

**Preparación**
1. Abran el notebook en Colab y elijan **Entorno de ejecución → Cambiar tipo → GPU T4**.
2. Corran la primera celda (instala vLLM). Si Colab pide reiniciar la sesión, reinicien y sigan desde la segunda celda.
3. La segunda celda descarga el harness y debe imprimir `Tesla T4`. Si dice `sin GPU visible`, el entorno no tiene GPU.

**El antes (tarea 2)**
1. `H.iniciar_vllm()` levanta el servidor. La primera vez tarda varios minutos.
2. `H.barrido("Línea base · vLLM FP16")` mide de 1 a 64 clientes concurrentes. Tarda de 15 a 25 minutos. **No toquen el notebook mientras corre.**
3. Las celdas siguientes muestran la tabla, el codo y la gráfica `curvas_track_a.png`.
4. En la celda de costo pongan los precios **de hoy** de una T4 en la nube y de una API comparable, y citen la fuente.

**El después (proyecto)**
Para cada palanca: detengan el servidor (`H.detener(servidor)`), levántenlo con la palanca (`H.iniciar_vllm(args_extra=[...])`) y repitan el barrido con otro `nombre`. Las curvas se superponen en la misma gráfica.

* Si cambian el modelo, pasen el mismo `modelo=` a `iniciar_vllm` y a `barrido`.
* Si miden prefix caching con `prefijo_compartido`, midan también la línea base con el mismo valor. Si no, la comparación no es justa.

**Entregan:** `resultados_track_a.csv`, `curvas_track_a.png` y la tabla de costo.

---

## Track B · Operación (Databricks Free Edition)

**Archivos:** `B1_preparar_y_medir.ipynb` y `harness_b.py`.

**Preparación**
1. Hagan primero el notebook guiado de Databricks.
2. Suban `harness_b.py` y `B1_preparar_y_medir.ipynb` a la **misma carpeta** de su workspace.
3. Usen cómputo serverless. La primera celda debe imprimir `{'harness': 'b-1.1', 'harness_sha': 'b93bd7ceb35b'}`.

**El antes (tarea 2)**
1. Corran el notebook en orden. Crea las tablas en `workspace.aurora_credito`, entrena la línea base y la registra en Unity Catalog con el alias `produccion`.
2. `scorear_dia(dia)` es el job diario. La tarea 2 usa **solo los días 1 a 7**.
3. La sección 5 mide el tiempo del job (ingesta, scoring y escritura), el scoring por lote y una solicitud a la vez, guarda las distribuciones de referencia, evalúa la calidad por región y reproduce una predicción pasada.
4. En la celda de costo pongan el consumo y el precio por DBU de un cómputo de referencia y citen la fuente.

**El después (proyecto)**
* Los días 8 en adelante se generan igual: `scorear_dia(8)`, `scorear_dia(9)`... Prográmenlo como un Job.
* `H.psi(referencia, lote, scores)` compara un día contra la referencia.
* `H.entrenar_candidato(hist)` es un modelo que alguien propone liberar. Su gate decide si pasa.
* `H.evaluar(modelo, datos)` da AUC, calibración, aprobación e incumplimiento entre aprobados, por región.

**Entregan:** las tablas `mediciones_linea_base`, `referencia` y `calidad_linea_base` (exportadas o en captura) y la verificación de reproducción.

---

## Track C · Edge e híbrido (Colab, solo CPU)

**Archivos:** `C1_medir.ipynb` y `harness_c.py`. El modelo de línea base ya viene entrenado: todos usan el mismo.

**Preparación**
1. Abran el notebook en Colab y elijan **Entorno de ejecución → Cambiar tipo → CPU**.
2. Corran las primeras celdas. Deben ver `Listo: True True` y `Harness c-1.0 (...) · hilos=2 · semilla=77`.
3. `H.configurar()` se corre **una sola vez** por entorno.

**El antes (tarea 2)**
1. La celda de la línea base mide accuracy sobre las 3,080 consultas de prueba, latencia con batch 1 (p50, p95 y p99), tamaño en disco y memoria.
2. **Antes** de probar cualquier técnica, llenen `predicciones` con lo que esperan que pase y por qué. Se evalúa el razonamiento, no acertar.

**El después (proyecto)**
Cada técnica es una función `predecir` nueva: recibe una lista de textos y devuelve una lista de índices de clase (0 a 76). Se mide así:

```python
H.medir(mi_predecir, nombre="Mi variante", ruta_modelo="ruta/al/modelo", datos=datos)
```

* `ruta_modelo` debe apuntar al archivo o carpeta que realmente usa su variante. De ahí sale el tamaño.
* El ejemplo de ONNX Runtime INT8 del notebook es una plantilla, no la respuesta.
* Si van a comparar memoria entre variantes, reinicien el entorno antes de cada una.

**Entregan:** `resultados_track_c.csv`, `predicciones_track_c.json` y `pareto_track_c.png`.

---

## Para todos los tracks

**Qué entregar además de los archivos:** el notebook ejecutado, con las salidas visibles, y el texto que pide cada tarea. No borren filas del CSV. Si una medición salió mal, márquenla en `notas` y repítanla.

**Cómo leer sus números**
* Cada medición tiene 3 corridas y se reporta la mediana. Las columnas `..._corridas` muestran las 3. Si una es muy distinta de las otras, repitan.
* Comparen siempre contra **su propia** línea base, medida en el mismo tipo de entorno.

## Problemas comunes

| Problema | Qué hacer |
|---|---|
| `ModuleNotFoundError: harness_...` | El archivo no está junto al notebook. En Colab, revisen el panel de archivos. En Databricks, revisen que estén en la misma carpeta. |
| El `harness_sha` de sus filas no coincide con el oficial | Están usando una copia modificada. Descarguen de nuevo el harness y repitan la medición. |
| Colab se desconectó a mitad de una medición | Vuelvan a correr desde el principio. Los CSV se guardan en la sesión, así que descárguenlos al terminar cada medición. |
| **A:** `El servidor terminó con código ...` | Abran `vllm.log` y busquen la última excepción. Avisen al profesor con ese error. |
| **A:** errores en el barrido o `goodput` en 0 | El servidor pudo caerse a mitad del barrido: revisen `vllm.log` y `primer_error` en la tabla. |
| **A:** el modelo del barrido no coincide con el del servidor | Pasen el mismo `modelo=` a `iniciar_vllm` y a `barrido`. |
| **B:** falla el registro en Unity Catalog | Revisen que el catálogo sea `workspace` y que estén en serverless. |
| **B:** la celda de costo falla con `AssertionError` | Es a propósito: llenen los dos precios. |
| **C:** el p95 varía mucho entre corridas | Colab comparte CPU con otros usuarios. Repitan la medición y anótenlo. |
| **C:** la accuracy de su variante cae a casi 0 | Lo más común es que el orden de clases o el tokenizer no coincidan con la línea base. Prueben su `predecir` con unos cuantos textos antes de medir. |

Si algo falla y no está en esta tabla, manden al profesor el error completo y la celda que lo produjo.
