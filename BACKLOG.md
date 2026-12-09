# Backlog para el MVP final (09/12/2026)
## ARCHIVOS .md REALIZADOS CON AYUDA DE CLAUDE IA (especialmente tablas y enlaces a documentación)

Acá ordeno lo que me falta para la entrega final, como pide la consigna después de la segunda entrega: **obligatorio**, **deseable** y **fuera de alcance**.

**Actualización 09/12/2026:** todo el obligatorio está terminado: código, documentación, presentación y [video](https://drive.google.com/file/d/1ZKiSCXQvfHk9kzHNpj2zAkwy1NZkGgAw/view?usp=sharing).

## Obligatorio (lo pide la consigna para el final)

| # | Tarea | Para qué | Estado |
|---|---|---|---|
| 0 | Silver de `customers_orgs` (NPS fuera de −100..100 a null) | Completar "Silver de al menos un maestro" de la segunda entrega | ✅ Celda A · D-08 |
| 1 | Silver de `billing_monthly` con el tipo de cambio de D-01 | Mart `revenue_by_org_month` · consulta 4 | ✅ Celda B · D-01 |
| 2 | Silver de `support_tickets` (CSAT entre 1 y 5) | Mart `tickets_by_org_date` · consulta 3 | ✅ Celda C · D-08 |
| 3 | Mart `genai_tokens_by_org_date` | Consulta 5 | ✅ Celda F · D-09 |
| 4 | Detección de anomalías con **MAD por organización y servicio** (umbral 3,5) y mart `cost_anomaly_mart` | FinOps: costos raros sin borrarlos | ✅ Celda G · D-10 (al final quedó por org + servicio, no solo por servicio) |
| 5 | Tablas en AstraDB y CQL para las consultas 3, 4 y 5 | Las 5 consultas obligatorias | ✅ Celda H · D-11 · [cql/consultas.cql](cql/consultas.cql) |
| 6 | Componente de Machine Learning (ver abajo) | Analítica o ML integrado | ✅ Celdas I y J · D-12 |
| 7 | Diagrama final, diccionario de datos, presentación y video | Artefactos finales | ✅ Diagrama ([03](docs/03_arquitectura.md), 3.6), [diccionario](docs/10_diccionario_datos.md), [presentación](presentacion/Cloud_Provider_Analytics_Final.pptx) y [video](https://drive.google.com/file/d/1ZKiSCXQvfHk9kzHNpj2zAkwy1NZkGgAw/view?usp=sharing) |
| 8 | Tests chicos (JSONL de 5 líneas con casos buenos y malos, con `assert`) | Pruebas automatizadas | ✅ Celda K (3 tests: calidad, D-01 y conciliación Gold–Silver) |

Además de lo planificado sumé los marts `revenue_by_org_month` y `tickets_by_org_date` (Celdas D y E) y amplié la celda de evidencias.

## Plan de Machine Learning

**Estado:** ✅ implementado (Celdas I y J). El detalle y la justificación están en [D-12](DECISIONS.md).

En la clase del 18/11 empezamos ML sobre Spark y todavía no vimos MLlib en código, así que para el Parcial 2 dejé el plan (la consigna permite "una alternativa equivalente y su plan de cierre").

- **Problema:** segmentar las organizaciones por su perfil de consumo. Es **no supervisado** porque no tengo una etiqueta: no sé de antemano a qué grupo pertenece cada org.
- **Modelo:** **K-Means** de Spark MLlib.
- **Features (una fila por org):** costo total, requests, cpu_hours, storage_gb_hours, tokens GenAI, carbono, cantidad de servicios usados, tickets y NPS. Salen de Gold, que ya tengo.
- **Pipeline:** `VectorAssembler` → `StandardScaler` → `KMeans`, igual que el flujo de scikit-learn visto en clase pero traducido a MLlib.
- **Métrica:** *silhouette* para elegir la cantidad de grupos (k entre 2 y 6). No uso accuracy porque no hay etiqueta.
- **Uso:** guardar el segmento de cada org en Gold y en Astra, para que FinOps vea qué grupo gasta más.
- **Por qué Spark:** como vimos en clase, Spark aporta sobre todo en la preparación de features (agregar 43.200 eventos o muchos más) y en la inferencia batch. K-Means usa **paralelismo de datos**: cada worker calcula las distancias de su partición y después se combinan los centroides.
- **Limitación:** con 80 organizaciones el modelo es chico; el valor está en dejar el pipeline armado para cuando haya muchos más clientes.

**Qué cambió al implementarlo:**

| Plan | Implementación | Por qué |
|---|---|---|
| NPS como feature | **Sin NPS** | 12 de 80 orgs lo tienen nulo |
| Features escaladas | **`log1p`** y después escaladas | Los consumos están muy sesgados |
| Silhouette, k de 2 a 6 | **Codo + silhouette**, k de 2 a 8, mejor de 10 semillas por k | Una sola corrida daba resultados inestables |
| — | **k = 3**: GenAI intensivo (24), Consumo medio (36), Chicas (20) | Codo, silhouette razonable y grupos que se explican solos |
| Segmento en Gold y en Astra | **Solo en Gold** (`gold/org_segments`) | La consigna no pide ML en Astra |
| — | Prueba con 3 orgs ficticias (Celda J) | Mostrar cómo se usa el modelo con datos nuevos |

## Deseable (si me da el tiempo)

| # | Tarea |
|---|---|
| 1 | Ejecutar el CQL real desde Colab con `cassandra-driver` y el Secure Connect Bundle (D-06) |
| 2 | Experimento con un watermark chico para mostrar cuántos eventos descarta (D-05) |
| 3 | Pasar la configuración a leerse desde `config/config.json` del repo en lugar de la celda |
| 4 | Silver de `users` y `resources` |
| 5 | Preguntas complementarias QA, QB y QC del documento 01 |

## Fuera de alcance

- Kafka u otro broker (el profesor aclaró que no se exige; la fuente streaming es la carpeta de JSONL).
- Análisis de marketing y de recursos ociosos.
- Delta Lake / Iceberg (queda como evolución futura en D-02).
- Dashboards conectados a AstraDB.