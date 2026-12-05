# 3. Arquitectura

> Proyecto: Cloud Provider Analytics · Minería de Datos II · ISTEA 2C 2026
> Versión: 2.0 · 09/12/2026 (v1.0 del 04/10/2026, v1.1 del 24/11/2026) · Patrón elegido: **Lambda** (ver [D-02](../DECISIONS.md))
>
> La arquitectura final implementada está en la sección **3.6**. Las secciones 3.1 y 3.5 quedan como historia del diseño.

## 3.1 Diagrama general

```mermaid
flowchart LR
    subgraph FUENTES["Fuentes"]
        CSV["7 archivos CSV<br/>clientes, usuarios, recursos,<br/>tickets, NPS, marketing, facturación"]
        JSONL["usage_events_stream<br/>120 archivos JSONL"]
    end

    subgraph LAKE["Data Lake · Parquet"]
        LAND["Landing<br/>datos crudos, no se modifican"]
        BB["Bronze batch<br/>maestros tipados"]
        BS["Bronze streaming<br/>eventos tipados"]
        SIL["Silver<br/>limpieza, joins,<br/>unión v1/v2, features"]
        QUA["Quarantine<br/>registros inválidos"]
        GOLD["Gold<br/>marts FinOps,<br/>Soporte y Producto"]
    end

    CAS[("Cassandra / AstraDB<br/>tablas por consulta")]
    USR["Consumo<br/>FinOps · Soporte · Producto"]

    CSV --> LAND
    JSONL --> LAND
    LAND -- "Batch · Spark<br/>diario / mensual" --> BB
    LAND -- "Structured Streaming<br/>watermark + dedupe + checkpoint" --> BS
    BB --> SIL
    BS --> SIL
    SIL -. "no cumple reglas" .-> QUA
    SIL --> GOLD
    GOLD -- "carga desde Spark" --> CAS
    CAS --> USR

    TRANS["Capacidades transversales: calidad · metadatos y linaje · seguridad · observabilidad"]
    CAS ~~~ TRANS

    classDef batch fill:#dbeafe,stroke:#1d4ed8,color:#0f172a
    classDef stream fill:#ffedd5,stroke:#c2410c,color:#0f172a
    classDef serve fill:#dcfce7,stroke:#15803d,color:#0f172a
    classDef bad fill:#fee2e2,stroke:#b91c1c,color:#0f172a
    class CSV,BB batch
    class JSONL,BS stream
    class CAS,USR serve
    class QUA bad
    classDef trans fill:#f3f4f6,stroke:#6b7280,color:#0f172a,stroke-dasharray:4 3
    class TRANS trans
```

**Cómo leerlo:** lo azul es el camino **batch** (los CSV) y lo naranja es el camino **streaming** (los eventos). Los dos se juntan en Silver y Gold. Lo verde es lo que ve el usuario final.

## 3.2 Componentes

| Componente | Qué hace | Herramienta |
|---|---|---|
| Fuentes | Los archivos que nos da la cátedra: 7 CSV y 120 JSONL | Archivos en el repo (`data/`) |
| Landing | Guardo los archivos tal cual llegan. No se tocan nunca | Carpeta del Data Lake |
| Ingesta batch | Leo los CSV con un esquema definido y los paso a Parquet | PySpark (`spark.read`) |
| Ingesta streaming | Leo los eventos a medida que aparecen, descarto duplicados y tolero los que llegan tarde | Spark Structured Streaming |
| Bronze | Mismos datos que la fuente, pero con tipos correctos y dos columnas extra: cuándo se cargaron (`ingest_ts`) y de qué archivo vienen (`source_file`) | Parquet particionado |
| Silver | Limpio, convierto tipos, uno eventos con los maestros, unifico v1 y v2 y calculo features | PySpark |
| Quarantine | Lo que no pasa las reglas de calidad se separa acá, para revisarlo y no perderlo | Parquet |
| Gold | Tablas listas para responder las preguntas de negocio (marts) | Parquet |
| Serving | Cargo los marts en tablas pensadas para cada consulta | Cassandra / AstraDB |
| Consumo | FinOps, Soporte y Producto consultan los resultados | CQL / herramientas de visualización |

## 3.3 Cómo encaja con Lambda

| Capa de Lambda | En mi proyecto |
|---|---|
| **Capa batch** | Camino de los CSV: Landing → Bronze batch → Silver |
| **Capa de velocidad** (*speed layer*) | Camino de los eventos: Landing → Bronze streaming → Silver |
| **Capa de servicio** (*serving layer*) | Gold → Cassandra / AstraDB |

## 3.4 Capacidades transversales

Son cosas que atraviesan todo el pipeline, no una sola etapa:

- **Calidad:** reglas de validación en cada paso y quarantine para lo que falla.
- **Metadatos y linaje:** cada fila guarda de qué archivo vino y cuándo se cargó, así puedo rastrearla hasta el origen.
- **Seguridad:** sin contraseñas ni tokens en el repo; las credenciales de AstraDB van en Colab Secrets.
- **Observabilidad:** logs de cada ejecución con conteos (cuántos registros entraron, cuántos pasaron, cuántos fueron a quarantine).

El detalle de cada zona del Data Lake (formatos, particiones, nombres y retención) está en el documento 04.

## 3.5 Actualización Parcial 2: cómo quedó implementado

En la implementación (notebook `01_pipeline.ipynb`) ajusté algunas cosas del diseño v1:

```mermaid
flowchart LR
    CSV["7 CSV"] -- "spark.read + esquema" --> BB["Bronze batch<br/>7 tablas"]
    JSONL["120 JSONL"] -- "Query 1: readStream<br/>watermark 60 días<br/>dedupe event_id<br/>checkpoint" --> BS["Bronze eventos<br/>43.200"]
    BS -- "Query 2: foreachBatch<br/>recalcula días afectados" --> VAL{"Reglas de<br/>calidad"}
    VAL -- "no cumple" --> QUA["Quarantine<br/>2.244"]
    VAL -- "cumple" --> SIL["Silver eventos<br/>+ join organizaciones<br/>40.956"]
    BB -- "customers_orgs" --> SIL
    SIL --> GOLD["Gold<br/>org_daily_usage_by_service<br/>top_services_14d"]
    GOLD -- "astrapy (Data API)<br/>upsert" --> CAS[("AstraDB<br/>default_keyspace")]

    classDef batch fill:#dbeafe,stroke:#1d4ed8,color:#0f172a
    classDef stream fill:#ffedd5,stroke:#c2410c,color:#0f172a
    classDef serve fill:#dcfce7,stroke:#15803d,color:#0f172a
    classDef bad fill:#fee2e2,stroke:#b91c1c,color:#0f172a
    class CSV,BB batch
    class JSONL,BS stream
    class CAS serve
    class QUA bad
```

| Cambio respecto de v1 | Por qué |
|---|---|
| La calidad se valida **entre Bronze y Silver** (Bronze guarda todo) | El profesor indicó que Bronze no descarta nada |
| El streaming son **dos queries**: Landing → Bronze y Bronze → Silver/Gold | Cada query tiene su checkpoint; la segunda recalcula días completos (D-05) |
| La carga a Cassandra es con **astrapy** (Data API) y no con el conector Spark–Cassandra | Es como lo enseñó el profesor para AstraDB desde Colab (D-06) |
| Uso `default_keyspace` | No tuve permisos para crear otro keyspace en el plan gratuito (D-06) |
| `repartition` por fecha antes de escribir | Evita los archivos chicos (D-07) |

En el Parcial 2 quedaban pendientes los marts de Soporte, revenue, GenAI, anomalías y el ML: están implementados en el final (ver 3.6).

## 3.6 Arquitectura final (evaluación final)

```mermaid
flowchart LR
    subgraph FUENTES["Fuentes · Landing"]
        CSV["7 CSV<br/>maestros y facturación"]
        JSONL["120 JSONL<br/>eventos de uso"]
    end

    subgraph BATCH["Camino batch"]
        BB["Bronze batch<br/>7 tablas"]
        SM["Silver maestros<br/>customers (D-08)<br/>billing · FX (D-01)<br/>support_tickets (D-08)"]
    end

    subgraph STREAM["Camino streaming"]
        BS["Bronze eventos<br/>43.200<br/>watermark 60 días + dedupe"]
        VAL{"Reglas de<br/>calidad (D-07)"}
        QUA["Quarantine<br/>2.244"]
        SE["Silver eventos<br/>40.956"]
    end

    subgraph GOLD["Gold · marts"]
        GD["org_daily_usage_by_service<br/>11.050"]
        T14["top_services_14d"]
        GEN["genai_tokens_by_org_date<br/>(D-09)"]
        ANO["cost_anomaly_mart<br/>MAD (D-10)"]
        REV["revenue_by_org_month"]
        TK["tickets_by_org_date"]
        SEG["org_segments<br/>K-Means k=3 (D-12)"]
    end

    CAS[("AstraDB<br/>5 tablas query-first<br/>(D-06, D-11)")]
    USR["Consultas 1 a 5<br/>FinOps · Soporte · Producto"]

    CSV -- "spark.read + esquema" --> BB
    BB --> SM
    JSONL -- "Query 1: readStream<br/>checkpoint" --> BS
    BS -- "Query 2: foreachBatch" --> VAL
    VAL -- "no cumple" --> QUA
    VAL -- "cumple" --> SE
    BB -- "customers_orgs<br/>join organizaciones" --> SE
    SE --> GD
    GD --> T14
    GD --> GEN
    GD --> ANO
    SM -- "billing" --> REV
    SM -- "tickets" --> TK
    GD -- "features" --> SEG
    TK -- "features" --> SEG
    GD -- "astrapy · upsert" --> CAS
    T14 --> CAS
    REV --> CAS
    TK -- "suma por severidad y día" --> CAS
    GEN --> CAS
    CAS --> USR

    TRANS["Transversal: tests con assert (Celda K) · idempotencia · evidencias en evidence/ · linaje (ingest_ts, source_file) · secretos en Colab Secrets"]
    USR ~~~ TRANS

    classDef batch fill:#dbeafe,stroke:#1d4ed8,color:#0f172a
    classDef stream fill:#ffedd5,stroke:#c2410c,color:#0f172a
    classDef gold fill:#fef9c3,stroke:#a16207,color:#0f172a
    classDef serve fill:#dcfce7,stroke:#15803d,color:#0f172a
    classDef bad fill:#fee2e2,stroke:#b91c1c,color:#0f172a
    classDef trans fill:#f3f4f6,stroke:#6b7280,color:#0f172a,stroke-dasharray:4 3
    class CSV,BB,SM batch
    class JSONL,BS,SE stream
    class GD,T14,GEN,ANO,REV,TK,SEG gold
    class CAS,USR serve
    class QUA bad
    class TRANS trans
```

**Cómo leerlo:** igual que antes, lo azul es **batch**, lo naranja es **streaming** y lo verde es **serving**. Lo amarillo son los marts de Gold. Los dos caminos se juntan en Silver (los eventos se enriquecen con las organizaciones de Bronze) y en Gold.

| Cambio respecto del Parcial 2 | Dónde |
|---|---|
| **Silver de maestros:** organizaciones, facturación con un FX por moneda y mes, y tickets | Celdas A, B y C · D-01, D-08 |
| **4 marts Gold nuevos:** revenue, tickets, GenAI y anomalías | Celdas D a G · D-09, D-10 |
| **3 tablas nuevas en Astra** para las consultas 3, 4 y 5 | Celda H · D-11 |
| **ML:** segmentación de organizaciones con K-Means (MLlib) | Celdas I y J · D-12 |
| **Tests** con `assert`: reglas de calidad, D-01 y conciliación Gold contra Silver | Celda K |
| **Evidencias** de todas las capas, las 5 consultas, el ML y los tests | Última celda · `evidence/` |

Las tablas y sus columnas están en el [diccionario de datos](10_diccionario_datos.md).