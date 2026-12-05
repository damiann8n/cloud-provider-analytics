\# 10. Diccionario de datos



Acá describo las tablas de \*\*Silver\*\* y \*\*Gold\*\* que genera el notebook `notebooks/01\_pipeline.ipynb`: qué contiene cada una, de dónde sale y qué significa cada columna.

Los tipos son los de los Parquet que escribe Spark. Las decisiones citadas (D-xx) están en \[DECISIONS.md](../DECISIONS.md).



\*\*Columnas técnicas\*\* que se repiten en varias tablas (no las vuelvo a explicar en cada una):



| Columna | Tipo | Descripción |

|---|---|---|

| `ingest\_ts` | timestamp | Momento en que el registro entró a Bronze |

| `source\_file` | string | Archivo de Landing del que vino el registro (linaje) |

| `processed\_ts` | timestamp | Momento en que se generó la fila en Silver o Gold |



\*\*Resumen:\*\*



| Zona | Tabla | Filas | Grano | Partición |

|---|---|---|---|---|

| Silver | `customers` | 80 | una org | — |

| Silver | `billing` | 240 | una factura | `month` |

| Silver | `support\_tickets` | 1.000 | un ticket | — |

| Silver | `usage\_events` | 40.956 | un evento válido | `event\_date` |

| Gold | `org\_daily\_usage\_by\_service` | 11.050 | org + día + servicio | `usage\_date` |

| Gold | `top\_services\_14d` | 262 | org + servicio (ventana de 14 días) | — |

| Gold | `revenue\_by\_org\_month` | 240 | org + mes | `month` |

| Gold | `tickets\_by\_org\_date` | 984 | org + día + severidad | `ticket\_date` |

| Gold | `genai\_tokens\_by\_org\_date` | 1.131 | org + día | `usage\_date` |

| Gold | `cost\_anomaly\_mart` | 11.050 | org + día + servicio | `usage\_date` |

| Gold | `org\_segments` | 80 | una org | — |



\---



\## Silver



\### silver/customers



\- \*\*Ruta:\*\* `/content/datalake/silver/customers`

\- \*\*Grano:\*\* una fila por organización · \*\*Partición:\*\* ninguna (80 filas, un solo archivo)

\- \*\*Origen:\*\* `bronze/customers\_orgs` · \*\*Celda:\*\* A

\- \*\*Reglas:\*\* NPS fuera de −100..100 pasa a null y se marca (D-08)



| Columna | Tipo | Descripción |

|---|---|---|

| `org\_id` | string | Identificador de la organización (clave) |

| `org\_name` | string | Nombre de la organización |

| `industry` | string | Industria del cliente |

| `hq\_region` | string | Región de la casa central |

| `plan\_tier` | string | Plan contratado |

| `is\_enterprise` | boolean | Si es cliente enterprise |

| `signup\_date` | date | Fecha de alta |

| `sales\_rep` | string | Vendedor asignado |

| `lifecycle\_stage` | string | Etapa del cliente (por ejemplo, churned) |

| `marketing\_source` | string | Canal por el que llegó |

| `nps\_score` | double | NPS de −100 a 100. Null si vino vacío (11) o fuera de rango (1) |

| `nps\_invalido\_flag` | boolean | True si el NPS original estaba fuera de rango |

| `ingest\_ts`, `source\_file`, `processed\_ts` | | Columnas técnicas |



\### silver/billing



\- \*\*Ruta:\*\* `/content/datalake/silver/billing`

\- \*\*Grano:\*\* una fila por factura · \*\*Partición:\*\* `month`

\- \*\*Origen:\*\* `bronze/billing\_monthly` · \*\*Celda:\*\* B

\- \*\*Reglas:\*\* un solo FX por moneda y mes, USD = 1; credits nulo = 0 (D-01)



| Columna | Tipo | Descripción |

|---|---|---|

| `invoice\_id` | string | Identificador de la factura (clave) |

| `org\_id` | string | Organización facturada |

| `month` | date | Mes facturado (primer día del mes) |

| `currency` | string | Moneda de la factura (USD, EUR, ARS) |

| `subtotal` | double | Subtotal en la moneda original |

| `credits` | double | Créditos en la moneda original. Nulo de origen → 0 |

| `taxes` | double | Impuestos en la moneda original |

| `exchange\_rate\_original` | double | Tipo de cambio que vino en la factura (con ruido), se guarda para auditoría |

| `fx\_aplicado` | double | Tipo de cambio usado: promedio de la moneda en el mes, o 1 para USD |

| `fx\_corregido\_flag` | boolean | True si el original era distinto del aplicado |

| `subtotal\_usd` | double | `subtotal × fx\_aplicado` |

| `credits\_usd` | double | `credits × fx\_aplicado` |

| `taxes\_usd` | double | `taxes × fx\_aplicado` |

| `revenue\_usd` | double | `(subtotal − credits + taxes) × fx\_aplicado` |

| `ingest\_ts`, `source\_file`, `processed\_ts` | | Columnas técnicas |



\### silver/support\_tickets



\- \*\*Ruta:\*\* `/content/datalake/silver/support\_tickets`

\- \*\*Grano:\*\* una fila por ticket · \*\*Partición:\*\* ninguna (1.000 filas)

\- \*\*Origen:\*\* `bronze/support\_tickets` · \*\*Celda:\*\* C

\- \*\*Reglas:\*\* CSAT fuera de 1..5 pasa a null y se marca (D-08); sin `resolved\_at` = abierto (S-05)



| Columna | Tipo | Descripción |

|---|---|---|

| `ticket\_id` | string | Identificador del ticket (clave) |

| `org\_id` | string | Organización que abrió el ticket |

| `category` | string | Categoría (por ejemplo, performance) |

| `severity` | string | Severidad: low, medium, high, critical |

| `created\_at` | date | Fecha de creación |

| `resolved\_at` | date | Fecha de resolución. Null si sigue abierto |

| `csat` | double | Satisfacción de 1 a 5. Null si vino vacío o fuera de rango |

| `csat\_invalido\_flag` | boolean | True si el CSAT original estaba fuera de rango (40) |

| `sla\_breached` | boolean | True si se incumplió el SLA |

| `abierto` | boolean | True si no tiene `resolved\_at` |

| `dias\_resolucion` | int | Días entre creación y resolución. Null si está abierto |

| `ingest\_ts`, `source\_file`, `processed\_ts` | | Columnas técnicas |



\### silver/usage\_events



\- \*\*Ruta:\*\* `/content/datalake/silver/usage\_events`

\- \*\*Grano:\*\* una fila por evento válido · \*\*Partición:\*\* `event\_date`

\- \*\*Origen:\*\* `bronze/usage\_events` (streaming), solo los que pasan las reglas de calidad · \*\*Celda:\*\* streaming Bronze → Silver/Gold (`foreachBatch`)

\- \*\*Reglas:\*\* los que fallan van a quarantine con su motivo (D-07); compatibilidad v1/v2



| Columna | Tipo | Descripción |

|---|---|---|

| `event\_id` | string | Identificador del evento (clave, deduplicado con watermark, D-05) |

| `event\_ts` | timestamp | Fecha y hora del evento |

| `event\_date` | date | Día del evento (partición) |

| `org\_id` | string | Organización |

| `org\_name`, `industry`, `plan\_tier`, `is\_enterprise` | | Datos de la organización (join con el maestro) |

| `resource\_id` | string | Recurso cloud que generó el evento |

| `service` | string | compute, storage, database, networking, analytics o genai |

| `region` | string | Región del recurso |

| `metric` | string | Métrica medida: requests, cpu\_hours o storage\_gb\_hours |

| `value\_num` | double | Valor de la métrica, convertido con `try\_cast` (a veces llega como texto) |

| `unit` | string | Unidad del valor |

| `cost\_usd\_increment` | double | Costo en USD que suma este evento |

| `requests` | double | `value\_num` si la métrica es requests; si no, null |

| `cpu\_hours` | double | `value\_num` si la métrica es cpu\_hours; si no, null |

| `storage\_gb\_hours` | double | `value\_num` si la métrica es storage\_gb\_hours; si no, null |

| `genai\_tokens` | bigint | Tokens GenAI. Solo v2 y servicio genai; en v1 es null |

| `carbon\_kg` | double | Carbono emitido. Solo v2; en v1 es null |

| `schema\_version` | int | 1 o 2. La v2 empieza el 18/07/2025 |

| `source\_file`, `ingest\_ts`, `processed\_ts` | | Columnas técnicas |



\---



\## Gold



\### gold/org\_daily\_usage\_by\_service



\- \*\*Ruta:\*\* `/content/datalake/gold/org\_daily\_usage\_by\_service`

\- \*\*Grano:\*\* organización + día + servicio · \*\*Partición:\*\* `usage\_date`

\- \*\*Origen:\*\* `silver/usage\_events` · \*\*Celda:\*\* streaming (`foreachBatch`), recalcula los días de cada micro-lote

\- \*\*Serving:\*\* Astra, tabla `org\_daily\_usage\_by\_service` (consulta 1)



| Columna | Tipo | Descripción |

|---|---|---|

| `org\_id` | string | Organización |

| `org\_name` | string | Nombre de la organización |

| `usage\_date` | date | Día de uso (partición) |

| `service` | string | Servicio cloud |

| `daily\_cost\_usd` | double | Suma de `cost\_usd\_increment` del día |

| `requests` | double | Suma de requests del día |

| `cpu\_hours` | double | Suma de horas de CPU |

| `storage\_gb\_hours` | double | Suma de GB-hora de almacenamiento |

| `genai\_tokens` | bigint | Suma de tokens GenAI (null si no hay) |

| `carbon\_kg` | double | Suma de carbono (null en días v1) |

| `eventos` | bigint | Cantidad de eventos sumados |

| `processed\_ts` | timestamp | Columna técnica |



\### gold/top\_services\_14d



\- \*\*Ruta:\*\* `/content/datalake/gold/top\_services\_14d`

\- \*\*Grano:\*\* organización + servicio, para la ventana de 14 días · \*\*Partición:\*\* ninguna

\- \*\*Origen:\*\* `gold/org\_daily\_usage\_by\_service`, del 18/08 al 31/08/2025 (14 días hasta la última fecha con datos) · \*\*Celda:\*\* top 14

\- \*\*Serving:\*\* Astra, tabla `top\_services\_14d` (consulta 2)



| Columna | Tipo | Descripción |

|---|---|---|

| `org\_id` | string | Organización |

| `service` | string | Servicio |

| `cost\_14d` | double | Costo acumulado en los 14 días |

| `requests\_14d` | double | Requests acumulados en los 14 días |

| `window\_end` | date | Último día de la ventana (31/08/2025) |



\### gold/revenue\_by\_org\_month



\- \*\*Ruta:\*\* `/content/datalake/gold/revenue\_by\_org\_month`

\- \*\*Grano:\*\* organización + mes · \*\*Partición:\*\* `month`

\- \*\*Origen:\*\* `silver/billing` + nombre de `silver/customers` · \*\*Celda:\*\* D

\- \*\*Serving:\*\* Astra, tabla `revenue\_by\_org\_month` (consulta 4)



| Columna | Tipo | Descripción |

|---|---|---|

| `org\_id` | string | Organización |

| `org\_name` | string | Nombre de la organización |

| `month` | date | Mes (partición) |

| `currency` | string | Moneda en que facturó ese mes (puede cambiar de un mes a otro) |

| `fx\_aplicado` | double | Tipo de cambio usado (D-01) |

| `facturas` | bigint | Cantidad de facturas del mes (hoy siempre 1) |

| `subtotal\_usd` | double | Subtotal en USD |

| `credits\_usd` | double | Créditos en USD |

| `taxes\_usd` | double | Impuestos en USD |

| `revenue\_usd` | double | Revenue en USD con créditos e impuestos aplicados |

| `processed\_ts` | timestamp | Columna técnica |



\### gold/tickets\_by\_org\_date



\- \*\*Ruta:\*\* `/content/datalake/gold/tickets\_by\_org\_date`

\- \*\*Grano:\*\* organización + día + severidad · \*\*Partición:\*\* `ticket\_date`

\- \*\*Origen:\*\* `silver/support\_tickets` + nombre de `silver/customers` · \*\*Celda:\*\* E

\- \*\*Serving:\*\* se suma por severidad y día para la tabla de Astra `tickets\_by\_severity\_day` (consulta 3, D-11)



| Columna | Tipo | Descripción |

|---|---|---|

| `org\_id` | string | Organización |

| `org\_name` | string | Nombre de la organización |

| `ticket\_date` | date | Día de creación de los tickets (partición) |

| `severity` | string | Severidad |

| `tickets` | bigint | Cantidad de tickets |

| `sla\_breaches` | bigint | Tickets con SLA incumplido |

| `sla\_breach\_rate` | double | `sla\_breaches / tickets` |

| `csat\_promedio` | double | Promedio de CSAT válidos (los null no cuentan) |

| `abiertos` | bigint | Tickets todavía sin resolver |

| `dias\_resolucion\_prom` | double | Promedio de días de resolución (solo resueltos) |

| `processed\_ts` | timestamp | Columna técnica |



\### gold/genai\_tokens\_by\_org\_date



\- \*\*Ruta:\*\* `/content/datalake/gold/genai\_tokens\_by\_org\_date`

\- \*\*Grano:\*\* organización + día · \*\*Partición:\*\* `usage\_date`

\- \*\*Origen:\*\* `gold/org\_daily\_usage\_by\_service`, filtrando `service = 'genai'` · \*\*Celda:\*\* F

\- \*\*Serving:\*\* Astra, tabla `genai\_tokens\_by\_org\_date` (consulta 5)

\- \*\*Reglas:\*\* en días v1 los tokens quedan en null, no en 0 (D-09)



| Columna | Tipo | Descripción |

|---|---|---|

| `org\_id` | string | Organización |

| `org\_name` | string | Nombre de la organización |

| `usage\_date` | date | Día (partición) |

| `genai\_tokens` | bigint | Tokens consumidos. Null en días v1 (antes del 18/07/2025) |

| `costo\_genai\_usd` | double | Costo del servicio genai en el día |

| `costo\_por\_1k\_tokens` | double | `costo\_genai\_usd / genai\_tokens × 1000`. Null si no hay tokens |

| `eventos` | bigint | Cantidad de eventos del día |

| `schema\_version` | int | 1 o 2, según la fecha de corte que se toma de Silver |

| `processed\_ts` | timestamp | Columna técnica |



\### gold/cost\_anomaly\_mart



\- \*\*Ruta:\*\* `/content/datalake/gold/cost\_anomaly\_mart`

\- \*\*Grano:\*\* organización + día + servicio (igual que el Gold diario) · \*\*Partición:\*\* `usage\_date`

\- \*\*Origen:\*\* `gold/org\_daily\_usage\_by\_service` · \*\*Celda:\*\* G

\- \*\*Reglas:\*\* MAD por organización y servicio, umbral 3,5, solo picos hacia arriba (D-10)



| Columna | Tipo | Descripción |

|---|---|---|

| `org\_id` | string | Organización |

| `org\_name` | string | Nombre de la organización |

| `usage\_date` | date | Día (partición) |

| `service` | string | Servicio |

| `daily\_cost\_usd` | double | Costo del día |

| `mediana\_costo` | double | Mediana del costo diario de esa org en ese servicio |

| `mad\_costo` | double | Mediana de los desvíos absolutos a esa mediana |

| `z\_mod` | double | `0,6745 × (daily\_cost\_usd − mediana\_costo) / mad\_costo`. Null si el MAD es 0 |

| `anomaly\_flag` | boolean | True si `z\_mod > umbral` |

| `metodo` | string | Método usado ("MAD") |

| `umbral` | double | Umbral usado (3,5) |

| `processed\_ts` | timestamp | Columna técnica |



\### gold/org\_segments



\- \*\*Ruta:\*\* `/content/datalake/gold/org\_segments`

\- \*\*Grano:\*\* una fila por organización · \*\*Partición:\*\* ninguna (80 filas)

\- \*\*Origen:\*\* features calculadas de `gold/org\_daily\_usage\_by\_service` y `gold/tickets\_by\_org\_date` · \*\*Celda:\*\* I

\- \*\*Reglas:\*\* K-Means con k = 3, sobre `log1p` de las features estandarizadas (D-12)



| Columna | Tipo | Descripción |

|---|---|---|

| `org\_id` | string | Organización |

| `org\_name` | string | Nombre de la organización |

| `segment\_id` | int | Número de grupo que asignó K-Means (0, 1 o 2; es arbitrario) |

| `segmento` | string | Nombre del grupo: GenAI intensivo, Consumo medio o Chicas |

| `costo\_total` | double | Costo total del período |

| `requests` | double | Requests totales |

| `cpu\_hours` | double | Horas de CPU totales |

| `storage\_gb\_hours` | double | GB-hora totales |

| `genai\_tokens` | bigint | Tokens totales (0 si no usa GenAI) |

| `carbon\_kg` | double | Carbono total |

| `servicios` | bigint | Cantidad de servicios distintos que usa |

| `tickets` | bigint | Cantidad de tickets de soporte |

| `modelo` | string | Modelo que asignó el segmento ("KMeans k=3, mejor de 10 semillas") |

| `processed\_ts` | timestamp | Columna técnica |

