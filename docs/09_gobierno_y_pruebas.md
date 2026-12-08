# 9. Gobierno, calidad y pruebas

> Proyecto: Cloud Provider Analytics · Minería de Datos II · ISTEA 2C 2026
> Versión: 2.0 · 09/12/2026 (v1.0 del 24/11/2026, preliminar) · Ver también: [04 · Data Lake](04_data_lake.md), [10 · Diccionario de datos](10_diccionario_datos.md) y [DECISIONS.md](../DECISIONS.md)

Acá anoto los controles de gobierno que están implementados en el notebook `01_pipeline.ipynb`: calidad, metadatos y linaje, responsabilidades, acceso, observabilidad, pruebas y manejo de errores. En el Parcial 2 era una versión preliminar; esta es la versión final.

## 9.1 Controles de calidad

| Dónde | Control | Cómo lo verifico |
|---|---|---|
| CSV → Bronze | Esquema explícito por tabla y deduplicación por clave natural | Conteo leídas vs. en Bronze |
| JSONL → Bronze | Esquema explícito, modo `PERMISSIVE` con `_corrupt_record`, dedupe por `event_id` | Conteo final: 43.200 |
| Bronze → Silver (eventos) | 4 reglas con motivo: registro corrupto, `event_id` nulo, costo negativo y `unit` nulo con `value` (D-07) | Quarantine + Silver = Bronze (2.244 + 40.956 = 43.200) · test 1 |
| Bronze → Silver (maestros) | NPS fuera de −100..100 y CSAT fuera de 1..5 pasan a null con flag (D-08) | 1 NPS y 40 CSAT marcados |
| Bronze → Silver (facturación) | Un solo tipo de cambio por moneda y mes, USD = 1 (D-01) | 240 facturas corregidas · test 2 |
| Silver → Gold | La agregación de eventos se recalcula por día completo | Conteo de Gold igual en cada corrida (11.050) |
| Gold (marts) | Los marts concilian con Silver: revenue por mes, tickets, SLA, abiertos y costo GenAI | Test 3 |
| Gold (anomalías) | Los spikes no se borran: se marcan con MAD por organización y servicio (D-10) | 143 anomalías sobre 11.050 filas |

## 9.2 Metadatos y linaje

Columnas que permiten seguir un dato hasta su origen o auditar una corrección:

| Columna | Capa | Para qué |
|---|---|---|
| `source_file` | Bronze y Silver | De qué archivo de Landing vino |
| `ingest_ts` | Bronze y Silver | Cuándo se cargó |
| `processed_ts` | Silver y Gold | Cuándo se procesó |
| `schema_version` | Bronze, Silver y `genai_tokens_by_org_date` | Si el dato es v1 o v2 (explica por qué faltan tokens o carbono) |
| `motivo` | Quarantine | Qué regla falló |
| `exchange_rate_original` · `fx_corregido_flag` | Silver billing | El tipo de cambio que vino y si se corrigió (D-01) |
| `nps_invalido_flag` · `csat_invalido_flag` | Silver customers y tickets | Si el valor original estaba fuera de rango (D-08) |
| `metodo` · `umbral` · `mediana_costo` · `mad_costo` | `cost_anomaly_mart` | Con qué regla se marcó la anomalía y contra qué se comparó |
| `modelo` | `org_segments` | Qué modelo asignó el segmento |

**Linaje de los eventos:** Landing (`events_part_XXXX.jsonl`) → Bronze (`source_file`) → Silver (`event_id`, `source_file`) → Gold (`org_id`, `usage_date`, `service`) → AstraDB (consultas 1, 2 y 5).

**Linaje de los maestros:** Landing (`billing_monthly.csv`, `support_tickets.csv`) → Bronze → Silver (`billing`, `support_tickets`) → Gold (`revenue_by_org_month`, `tickets_by_org_date`) → AstraDB (consultas 4 y 3).

El origen, el grano y la celda que genera cada tabla están en el [diccionario de datos](10_diccionario_datos.md).

## 9.3 Responsabilidades

Como el trabajo es individual, yo cumplo todos los roles. En un equipo real los separaría así:

| Rol | Responsabilidad |
|---|---|
| Ingeniero de datos | Ingesta, Bronze, Silver y Gold |
| Responsable de calidad | Reglas, revisión de quarantine y de los flags de Silver |
| Científico de datos | Detección de anomalías y modelo de segmentación |
| Dueño de datos FinOps | Validar costos, revenue, tipo de cambio (D-01) y anomalías |
| Dueño de datos Soporte | Validar tickets, SLA y CSAT |
| Dueño de datos Producto | Validar uso, tokens GenAI y carbono |
| Administrador de AstraDB | Tokens, tablas y accesos |

## 9.4 Acceso y seguridad

- El token de AstraDB **no está en el repo ni en el notebook**: se lee desde **Colab Secrets** (`userdata.get`).
- El token tiene rol *Database Administrator* solo porque necesito crear tablas; para consultar alcanzaría uno de solo lectura.
- `config/config.json` no tiene credenciales: solo rutas, umbrales y nombres de tablas.
- Revisé que el notebook subido no contenga el token.

## 9.5 Observabilidad

- Cada celda imprime conteos (filas leídas, en Bronze, en quarantine, en Silver, en Gold) y un chequeo contra la capa anterior.
- La query de Silver/Gold imprime cuántos días recalcula en cada micro-lote.
- La última celda guarda **12 archivos de evidencia** en `evidence/` y los comprime en `evidence.zip`:

| Archivo | Contenido |
|---|---|
| `conteos_e_idempotencia.txt` | Conteos CSV → Bronze y prueba de idempotencia |
| `conteos_final.txt` | Filas de Silver de maestros, de los 5 marts, de los segmentos y cantidad de anomalías |
| `quarantine_por_motivo.csv` · `quarantine_muestra.csv` | Quarantine resumida y una muestra de 20 registros |
| `rutas_y_tamanios.txt` | Tamaño de cada carpeta y cantidad de archivos Parquet |
| `consultas_astra.txt` | Resultado de las 5 consultas contra AstraDB |
| `ml_eleccion_k.csv` · `ml_curva_codo.png` | Elección de k (codo y silhouette) |
| `ml_perfil_segmentos.csv` · `ml_prediccion_ficticias.csv` | Perfil de los segmentos y prueba con orgs ficticias |
| `tests.txt` | Resultado de los tests |
| `config_usado.json` | La configuración con la que se corrió |

## 9.6 Pruebas

**Pruebas de la segunda entrega** (verificaciones con conteos):

| Prueba | Qué valida | Resultado |
|---|---|---|
| Conteos CSV → Bronze | No se pierden ni se duplican filas | 7 tablas iguales |
| Cierre Bronze = Quarantine + Silver | Ningún evento se pierde entre capas | 43.200 = 2.244 + 40.956 |
| Join con organizaciones | Todos los eventos tienen org | 0 eventos sin organización |
| Re-ejecución sin archivos nuevos | El checkpoint funciona | 0 filas nuevas |
| Re-entrega de un archivo ya procesado | La deduplicación funciona | 360 filas leídas, 0 agregadas |
| Recarga en AstraDB | El upsert no duplica | 156 filas de la org de ejemplo antes y después |
| Control de archivos chicos | `repartition` por día | 12.006 → 910 archivos |

**Tests automatizados del final** (Celda K, con `assert`: si alguno falla, la celda se corta y dice qué falló):

| Test | Qué valida | Cómo |
|---|---|---|
| 1 · Reglas de calidad | Que `validar_eventos()` asigne el motivo correcto | Un JSONL de 6 líneas, fuera de Landing: 2 eventos válidos (uno con `value` como texto), costo negativo, `unit` nulo, `event_id` nulo y una línea rota. Verifica cada motivo y que `"12.5"` se convierta a 12,5 |
| 2 · Tipo de cambio (D-01) | Un solo FX por moneda y mes, USD = 1, ninguna factura sin FX | Sobre Silver billing |
| 3 · Conciliación Gold–Silver | Que los marts no pierdan ni dupliquen datos | Revenue por mes, tickets, SLA incumplido, abiertos y costo GenAI iguales en Gold y Silver; `cost_anomaly_mart` con las mismas filas que el Gold diario |

Resultado: **3 de 3**, guardado en `evidence/tests.txt`. La celda no toca Landing ni el Data Lake, así que se puede correr las veces que se quiera.

**Lo que no cubren:** no son tests unitarios en un framework (como pytest) y no prueban la conexión con AstraDB. Quedaría como próximo paso.

## 9.7 Manejo de errores

- Líneas JSON rotas: no cortan el stream, quedan en `_corrupt_record` y van a quarantine.
- Valores no numéricos en `value`: `try_cast` los deja en null en lugar de cortar la ejecución.
- Campos fuera de rango en maestros (NPS, CSAT): pasan a null con flag, sin perder el registro (D-08).
- Datos que no existían en v1 (`genai_tokens`, `carbon_kg`): quedan en null y no en 0 (D-09).
- MAD = 0 en anomalías (todos los días con el mismo costo): el z queda en null y no se marca, en lugar de dividir por cero (D-10).
- K-Means inestable según dónde arranca: se corre con 10 semillas por k y se elige el mejor (D-12).
- Error temporal de AstraDB al cargar: se reintenta la celda; como es upsert, no duplica.
- Base de AstraDB hibernada (48 h sin uso): se reactiva con *Resume database* desde el portal (ver Quickstart del README).