# Registro de decisiones
## ARCHIVOS .md REALIZADOS CON AYUDA DE CLAUDE IA (especialmente tablas y enlaces a documentación)

Acá anoto las decisiones técnicas que voy tomando en el proyecto: qué decidí, por qué y qué alternativas descarté.
Cada una tiene un número (D-01, D-02, …) para poder citarla desde los otros documentos.

---

## D-01 · Tipo de cambio en la facturación

**Fecha:** 04/10/2026 · **Estado:** decidida (la decisión es mía y la justifico acá)

**Qué encontré:** en `billing_monthly.csv`, el campo `exchange_rate_to_usd` cambia de una factura a otra aunque sean de la misma moneda y el mismo mes. La variación es de ±10 % y aparece en las tres monedas:

- USD: entre 0,85 y 1,12 (y un dólar siempre vale 1 dólar).
- EUR: promedio cercano a 1,10.
- ARS: promedio cercano a 0,0015.

Es decir, el euro de junio no vale lo mismo para todos los clientes. Esto no pasa en la realidad: es ruido que agregó el generador del dataset sintético.

**Qué decidí:** usar **un solo tipo de cambio por moneda y por mes**, calculado como el promedio de ese mes. Para USD lo fijo en 1. El valor original lo guardo en otra columna (`exchange_rate_original`) para no perderlo y poder revisarlo.

**Alternativas que descarté:**

- Respetar el valor de cada factura y solo forzar USD = 1: el euro y el peso seguirían con ruido.
- Usar todo tal cual y solo marcar las filas: el revenue en USD saldría distorsionado.

**Impacto:** consulta 4 (revenue mensual en USD) y mart `revenue_by_org_month`.

**Implementación (final, 04/12/2026):**

- Supuestos que confirmé al implementarla:
  - `credits` y `taxes` vienen en la **misma moneda** que la factura, así que les aplico el mismo FX.
  - `credits` nulo significa que no hubo créditos: lo paso a 0 (supuesto S-04).
- Fórmula: `revenue_usd = (subtotal − credits + taxes) × fx_aplicado`.
- Columnas en Silver: `exchange_rate_original` (el valor que vino), `fx_aplicado` (el promedio del mes, o 1 para USD) y `fx_corregido_flag` (true si el original era distinto del aplicado).
- Resultado: 240 facturas, y **las 240 tenían el FX corregido** (confirma que el ruido estaba en todas). Revenue en USD: junio 60.541,74 · julio 53.855,29 · agosto 49.605,74.
- Verificación: el **test 2** (Celda K) comprueba que hay un solo FX por moneda y mes, que USD siempre es 1 y que ninguna factura quedó sin FX.

---

## D-02 · Patrón de arquitectura: Lambda

**Fecha:** 04/10/2026 · **Estado:** decidida

**Qué decidí:** usar el patrón **Lambda**, con dos caminos:

- **Batch:** para los CSV (clientes, usuarios, recursos, tickets, NPS y facturación). Se procesan una vez por día o por mes.
- **Streaming:** para los eventos de uso (`usage_events_stream/*.jsonl`), que llegan de a poco en micro-lotes.

Los dos caminos se juntan en la capa Gold.

**Por qué:**

- Los CSV son datos maestros que cambian poco (por ejemplo, 80 clientes y una facturación por mes). Tratarlos como stream no me aporta nada y complica el diseño.
- Los eventos sí llegan en forma continua, así que necesitan streaming.
- La consigna pide como mínimo "streaming de eventos y batch de maestros/facturación", que es justamente lo que propone Lambda.
- Es el patrón que mejor puedo explicar y defender.

**La desventaja (y cómo la manejo):** Lambda tiene dos caminos que mantener, y hay que cuidar que los datos coincidan cuando se unen. En mi caso el problema es menor, porque Spark usa la misma forma de trabajar (DataFrames) para batch y para Structured Streaming: son dos caminos, pero escritos con la misma herramienta.

**Alternativas que descarté:**

- **Kappa** (todo como stream): sirve cuando todas las fuentes ya son eventos, por ejemplo con Kafka. Acá los maestros son archivos CSV que llegan cada tanto.
- **Híbrido:** no encontré un motivo concreto que justifique mezclar los patrones.

**Evolución futura:** si el volumen creciera mucho, el paso siguiente sería una arquitectura **Lakehouse**, con Delta Lake o Iceberg sobre Parquet. Agrega transacciones, historial de versiones y actualizaciones sin duplicar, y permite procesar batch y streaming como si fueran un solo camino.

---

## D-03 · Particionar solo por fecha

**Fecha:** 04/10/2026 · **Estado:** decidida

**Qué decidí:** particionar las tablas grandes solo por fecha (`event_date`, `usage_date`, `date` o `month`, según la tabla). Los maestros chicos no se particionan.

**Por qué:** casi todas las consultas y subconsultas se hacen por fecha, así que esta partición debería ser la más eficiente. Las 5 consultas obligatorias filtran por fecha (rango, últimos 14 días, últimos 30 días, mes y día), y así Spark puede leer solo las carpetas necesarias (*partition pruning*).

**Alternativa que descarté:** particionar también por servicio. Con el volumen actual (43.200 eventos) quedarían 360 carpetas de unas 120 filas cada una: demasiados archivos chicos, que hacen más lento a Spark. La revisaría si el volumen creciera.

**Detalle:** ver [docs/04_data_lake.md](docs/04_data_lake.md).

---

## D-04 · Watermark amplio en el streaming

**Fecha:** 04/10/2026 · **Estado:** cerrada en el Parcial 2 (ver D-05)

**Qué encontré:** cada archivo JSONL trae eventos de los dos meses (julio y agosto) mezclados y desordenados.

**El problema:** el watermark descarta los eventos que llegan con más de cierto atraso. Con un valor típico (por ejemplo, 10 minutos), después del primer archivo Spark descartaría casi todos los eventos de julio por considerarlos tardíos.

**Qué decidí:**

- Usar un **watermark amplio**. El valor exacto lo defino en el Parcial 2, probándolo con los datos reales.
- No depender del watermark para que Gold quede correcto: en cada micro-lote (`foreachBatch`) recalculo los días que llegaron y reescribo esas particiones.

**Trade-off:** un watermark amplio hace que Spark guarde en memoria más estado para deduplicar. Con el volumen de este dataset no es un problema, pero con muchos más datos habría que revisarlo.

**Detalle:** ver [docs/05_flujos.md](docs/05_flujos.md).

---

## D-05 · Watermark de 60 días y deduplicación por event_id

**Fecha:** 24/11/2026 · **Estado:** decidida (cierra D-04)

**Qué decidí:**

- Watermark de **60 días** sobre `event_ts` (la fecha del evento, no la de carga).
- Deduplicación con `dropDuplicatesWithinWatermark(["event_id"])`.
- Lectura de **10 archivos por micro-lote** (`maxFilesPerTrigger = 10`), o sea 12 micro-lotes para los 120 archivos, con `trigger(availableNow=True)`.

**Por qué 60 días:** el dataset va del 03/07 al 31/08/2025 (unos 60 días) y cada archivo trae eventos de los dos meses mezclados. Con un watermark chico, después del primer micro-lote Spark daría por "tardíos" casi todos los eventos de julio y los descartaría. Con 60 días no se pierde ningún evento: entraron los 43.200.

**Late data:** aunque un evento llegue tarde, no rompe Gold. La segunda query (`foreachBatch`) recalcula **completos los días que aparecen en cada micro-lote**, leyendo de Bronze todos los eventos de esos días, y pisa solo esas particiones.

**Trade-off:** un watermark grande obliga a Spark a guardar más estado (los `event_id` vistos). Con este volumen el checkpoint ocupa 3 MB; con mucho más volumen habría que achicarlo.

**Evidencia:** prueba 2 de idempotencia: reenvié un archivo ya procesado con otro nombre; Spark leyó sus 360 filas y las descartó todas como duplicadas.

---

## D-06 · AstraDB: base vector, default_keyspace, Data API y claves de las tablas

**Fecha:** 24/11/2026 · **Estado:** decidida

**Qué decidí:**

- Base **Serverless (vector)**, que trae habilitada la Data API.
- Uso el keyspace **`default_keyspace`**: al intentar crear `cloud_analytics`, Astra me dijo que no tenía permisos con el plan gratuito.
- Me conecto desde Colab con **astrapy** (`DataAPIClient` + endpoint + token), como mostró el profesor en clase. El token va en Colab Secrets.
- Dos tablas **query-first**, una por consulta:

| Tabla | Clave primaria | Consulta que resuelve |
|---|---|---|
| `org_daily_usage_by_service` | `((org_id), usage_date, service)` | Costos y requests de una org en un rango de fechas |
| `top_services_14d` | `((org_id), cost_14d DESC, service)` | Top-N servicios por costo en los últimos 14 días |

**Por qué esas claves:** la partición es `org_id` porque todas las consultas son "de una organización" y así una consulta lee una sola partición (80 orgs, particiones acotadas). En la primera tabla el clustering por `usage_date` permite pedir un rango de fechas; en la segunda, el clustering por `cost_14d DESC` hace que Cassandra ya guarde los servicios ordenados de mayor a menor, así que el top-N es un `LIMIT` sin ordenar nada.

**Sobre el CQL:** esta base no tiene consola CQL en el portal. Dejé el CQL equivalente (CREATE TABLE y SELECT) en [cql/consultas.cql](cql/consultas.cql) y ejecuté las mismas consultas con la Data API (celda 15). El resultado está en [evidence/consultas_astra.txt](evidence/consultas_astra.txt).

**Idempotencia y errores:** `insert_many` en tablas funciona como **upsert** (pisa por clave primaria). Astra a veces devuelve un error temporal justo después de crear una tabla; como la carga es upsert, se puede reintentar sin duplicar.

**Alternativa que dejé para el final:** ejecutar el CQL real con `cassandra-driver` y el *Secure Connect Bundle* (ver BACKLOG).

---

## D-07 · Reglas de calidad, quarantine y control de archivos chicos

**Fecha:** 24/11/2026 · **Estado:** decidida

**Reglas de calidad** (entre Bronze y Silver; Bronze guarda todo, como dijo el profesor):

| Regla | Motivo en quarantine | Registros |
|---|---|---|
| La línea no se pudo leer | `registro_corrupto` | 0 |
| `event_id` no nulo | `event_id_nulo` | 0 |
| `cost_usd_increment >= -0.01` | `costo_negativo` | 211 |
| `unit` no nulo cuando hay `value` | `unit_nulo_con_value` | 2.033 |

- Marco en vez de descartar: cada registro guarda el **motivo** de la primera regla que falla.
- Las validaciones son null-safe (`coalesce(..., False)`), así un null no rompe la comparación.
- `value` llega a veces como texto: lo convierto con `try_cast`, que devuelve null en lugar de cortar el programa (Spark 4 tiene el modo ANSI activado).
- Los **spikes** (costos muy altos) no van a quarantine: son válidos. Su detección con MAD la hice en el final (ver D-10).

**Archivos chicos:** en la primera corrida el Data Lake quedó con **12.006 archivos Parquet** y Bronze ocupaba 72 MB (más que los 13 MB de JSONL originales). Pasaba porque cada micro-lote escribía un archivo por cada día × cada partición del shuffle (8). Lo corregí con `repartition("event_date")` antes de cada escritura (1 archivo por día):

| | Antes | Después |
|---|---|---|
| Archivos Parquet | 12.006 | 910 |
| Bronze eventos | 72 MB | 12 MB |
| Silver eventos | 62 MB | 3,3 MB |
| Quarantine | 21 MB | 1,2 MB |

**Evidencia:** [rutas_y_tamanios_ANTES.txt](evidence/rutas_y_tamanios_ANTES.txt) y [rutas_y_tamanios.txt](evidence/rutas_y_tamanios.txt).

---

## D-08 · Maestros: valores fuera de rango pasan a null con flag (no a quarantine)

**Fecha:** 04/12/2026 · **Estado:** decidida

**Qué encontré:** en `customers_orgs` hay una organización con NPS 101 (la escala va de −100 a 100), y en `support_tickets` hay 40 tickets con CSAT fuera de la escala de 1 a 5.

**Qué decidí:** en Silver, el valor fuera de rango **pasa a null** y lo marco en una columna aparte (`nps_invalido_flag` y `csat_invalido_flag`). Primero marco y después limpio, así no pierdo el registro de qué estaba mal.

**Por qué no a quarantine:** la organización y el ticket existen igual; lo único que está mal es un campo. Si los mandara a quarantine perdería un cliente o un ticket entero (y su SLA) por un dato secundario. Con null, los promedios (`avg`) los ignoran solos.

**Otros supuestos de Silver:** un ticket sin `resolved_at` está **abierto** (S-05); `dias_resolucion` se calcula solo para los resueltos.

**Resultado:** 80 orgs (11 con NPS nulo de origen y 1 fuera de rango); 1.000 tickets (40 CSAT inválidos, 240 abiertos).

---

## D-09 · GenAI: en v1 los tokens quedan en null, no en 0

**Fecha:** 04/12/2026 · **Estado:** decidida

**Qué encontré:** el servicio `genai` aparece desde el 03/07/2025, pero `genai_tokens` recién llega con el esquema v2, desde el **18/07/2025**. Entre el 03/07 y el 17/07 hay costo de GenAI pero no hay tokens.

**Qué decidí:** el mart `genai_tokens_by_org_date` incluye **todos los días** del servicio genai. En los días v1 los tokens quedan en **null**, y agrego la columna `schema_version` (1 o 2) para que se vea por qué. La fecha de corte no la escribo a mano: la saco de Silver (el primer día con `schema_version = 2`).

**Por qué null y no 0:** 0 sería decir que hubo uso sin consumo de tokens, y eso es falso: el dato no existía. Además, un 0 ensuciaría `costo_por_1k_tokens`, que solo calculo cuando hay tokens. Es el mismo criterio que uso en Silver para `carbon_kg` y `genai_tokens` en v1.

**Alternativa que descarté:** arrancar el mart el 18/07. Queda más limpio, pero pierdo USD 7.087,66 de costo GenAI (283 filas).

**Resultado:** 1.131 filas (283 v1 sin tokens, 848 v2 con tokens), 2.418.410 tokens y USD 28.290,10 de costo, igual que el Gold diario (verificado en el test 3).

---

## D-10 · Anomalías de costo: MAD por organización y servicio

**Fecha:** 04/12/2026 · **Estado:** decidida

**Qué decidí:** detectar anomalías en el costo diario con **MAD** (desvío absoluto mediano), comparando a **cada organización con su propio historial en cada servicio**:

- `z_mod = 0,6745 × (costo − mediana) / MAD`
- `anomaly_flag = z_mod > 3,5` (umbral clásico de Iglewicz y Hoaglin).
- Solo marco **picos hacia arriba**: en FinOps lo que preocupa es gastar de más.
- Si el MAD da 0 (todos los días iguales), el `z_mod` queda en null y no se marca (hoy no pasa en ningún caso).
- El mart guarda **todas** las filas (no solo las anómalas), con la mediana, el MAD, el método y el umbral, para que se entienda el contexto.

**Por qué MAD y no media y desvío:** los spikes que trae el dataset inflan la media y el desvío, y terminan escondiéndose a sí mismos. La mediana y el MAD casi no se mueven con valores extremos.

**Por qué por organización y servicio:** probé las dos líneas base:

| Línea base | Anomalías | Problema |
|---|---|---|
| Por servicio (todas las orgs juntas) | 262 | Una org grande en un día normal sale "anómala" solo porque gasta más que el promedio |
| **Por org + servicio** | **143** | Detecta "esta org gastó mucho más de lo que suele gastar en este servicio" |

Cada combinación tiene entre 24 y 60 días de historia (262 combinaciones), suficiente para la mediana y el MAD.

**Resultado:** 11.050 filas (igual que el Gold diario) y 143 anomalías. El caso más fuerte: Apex Cloud 34, compute, 09/07/2025, USD 311,26 contra una mediana de USD 12,67 (z = 43,2).

---

## D-11 · Astra: tablas de las consultas 3, 4 y 5

**Fecha:** 04/12/2026 · **Estado:** decidida (amplía D-06)

**Qué decidí:** tres tablas nuevas, una por consulta, con el mismo criterio query-first de D-06:

| Tabla | Clave primaria | Consulta que resuelve |
|---|---|---|
| `tickets_by_severity_day` | `((severity), ticket_date DESC)` | 3 · Tickets críticos y tasa de SLA breach por día, últimos 30 días |
| `revenue_by_org_month` | `((org_id), month DESC)` | 4 · Revenue mensual en USD con créditos e impuestos |
| `genai_tokens_by_org_date` | `((org_id), usage_date DESC)` | 5 · Tokens GenAI y costo por día, cuando existan |

**Consulta 3 como total:** la consigna no dice "por organización", así que la interpreto como la evolución **total** de todos los clientes. La tabla no se carga directo del mart `tickets_by_org_date`: primero sumo por severidad y día, y **recalculo la tasa con los totales** (no promedio las tasas de cada org, que daría mal). Con la partición por `severity`, la misma tabla sirve para pedir `high`, `medium` o `low`.

**Últimos 30 días:** igual que el top 14, los cuento **desde la última fecha con datos** (31/08/2025) y no desde hoy; si no, la ventana quedaría vacía.

**Resultado:** 364, 240 y 1.131 filas cargadas. En la consulta 3, los 15 días con tickets críticos de la ventana tienen tasa de SLA breach 0: en todo el dataset hay solo 2 tickets críticos con SLA incumplido y ninguno cae en esos 30 días. Es así el dato, no un error.

**Detalle:** CQL en [cql/consultas.cql](cql/consultas.cql) y salida en [evidence/consultas_astra.txt](evidence/consultas_astra.txt).

---

## D-12 · Machine Learning: K-Means con k = 3 y sin NPS

**Fecha:** 04/12/2026 · **Estado:** decidida (cierra el plan de ML del BACKLOG)

**Problema:** segmentar las 80 organizaciones por su perfil de consumo. Es **no supervisado**: no hay una etiqueta que diga a qué grupo pertenece cada una.

**Qué decidí:**

- **Features** (una fila por org, salen de Gold): costo total, requests, cpu_hours, storage_gb_hours, tokens GenAI, carbono, cantidad de servicios y tickets.
- **NPS fuera:** 12 de las 80 orgs lo tienen nulo (15 %). Imputarlo distorsiona los grupos y sacar esas orgs pierde clientes. Es un cambio respecto del plan del Parcial 2.
- **`log1p` antes de escalar:** los consumos están muy sesgados (costo de USD 80 a 4.185). Con log el silhouette de k = 2 sube de 0,52 a 0,64.
- **Pipeline MLlib:** `VectorAssembler` → `StandardScaler` (media 0, desvío 1) → `KMeans`.
- **10 semillas por cada k**, me quedo con el de menor WSSE (como `n_init` en sklearn). Con una sola corrida, K-Means caía en soluciones distintas según dónde arrancaba, y la curva del codo cambiaba.

**Por qué k = 3:** usé dos métodos, más el criterio de negocio:

| k | WSSE | Bajada | Silhouette |
|---|---|---|---|
| 1 | 632,0 | — | — |
| 2 | 347,2 | 284,8 | **0,635** |
| 3 | **264,2** | 83,0 | 0,475 |
| 4 | 220,7 | 43,5 | 0,485 |
| 5 | 181,0 | 39,7 | 0,508 |
| 6 | 152,7 | 28,3 | 0,521 |

- **Codo:** las dos primeras bajadas son grandes; desde k = 4 cada grupo nuevo baja poco y parecido. El quiebre está en 3.
- **Silhouette:** el máximo es k = 2, pero solo separa "chicas" de "grandes". De 3 a 6 queda casi igual (0,47 a 0,52): sumar grupos no separa mejor.
- **Negocio:** con 3 grupos cada segmento se explica solo:

| Segmento | Orgs | Costo promedio | Qué las distingue |
|---|---|---|---|
| GenAI intensivo | 24 | USD 2.748 | Las 24 usan GenAI; más servicios |
| Consumo medio | 36 | USD 1.682 | Ninguna usa GenAI |
| Chicas | 20 | USD 736 | Pocos servicios (2 en promedio) |

**Uso:** el segmento de cada org queda en `gold/org_segments`. La consigna no pide ML en Astra, así que no lo subo.

**Prueba con orgs ficticias (Celda J):** a tres orgs inventadas les aplico la **misma preparación ya ajustada** (no reajusto nada) y cada una cae en el segmento esperado, mucho más cerca de su centroide que de los otros.

**Limitaciones:** 80 orgs es poco para un modelo; el silhouette de k = 3 es moderado (0,475); los nombres de los segmentos los asigno yo mirando el perfil. El valor está en dejar el pipeline armado para cuando haya muchos más clientes.

**Evidencia:** [ml_eleccion_k.csv](evidence/ml_eleccion_k.csv), [ml_curva_codo.png](evidence/ml_curva_codo.png), [ml_perfil_segmentos.csv](evidence/ml_perfil_segmentos.csv) y [ml_prediccion_ficticias.csv](evidence/ml_prediccion_ficticias.csv).