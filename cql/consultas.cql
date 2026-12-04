-- Cloud Provider Analytics · Minería de Datos II · ISTEA 2C 2026
-- Serving en AstraDB (Cassandra). Keyspace: default_keyspace (ver D-06)
--
-- Modelo query-first: una tabla por consulta, sin joins, datos desnormalizados.
-- Las tablas se crean desde el notebook con astrapy: la 1 y la 2 en la celda 13,
-- la 3, la 4 y la 5 en la Celda H. Este es el CQL equivalente.

-- =====================================================================
-- Tabla 1: org_daily_usage_by_service
-- Consulta 1 de la consigna: costos y requests diarios por organizacion
-- y servicio en un rango de fechas.
-- Particion: org_id (cada consulta es de una sola org, 80 particiones acotadas).
-- Clustering: usage_date y service (permite pedir un rango de fechas ordenado).
-- =====================================================================
CREATE TABLE IF NOT EXISTS default_keyspace.org_daily_usage_by_service (
    org_id            text,
    usage_date        date,
    service           text,
    org_name          text,
    daily_cost_usd    double,
    requests          double,
    cpu_hours         double,
    storage_gb_hours  double,
    genai_tokens      bigint,
    carbon_kg         double,
    eventos           int,
    PRIMARY KEY ((org_id), usage_date, service)
) WITH CLUSTERING ORDER BY (usage_date ASC, service ASC);

-- Consulta 1: costos y requests de una organizacion entre dos fechas
SELECT usage_date, service, daily_cost_usd, requests
FROM default_keyspace.org_daily_usage_by_service
WHERE org_id = 'org_0lvsnujz'
  AND usage_date >= '2025-08-01' AND usage_date <= '2025-08-07';

-- =====================================================================
-- Tabla 2: top_services_14d
-- Consulta 2 de la consigna: top-N servicios por costo acumulado en los
-- ultimos 14 dias para una organizacion.
-- Particion: org_id. Clustering: cost_14d DESC, asi Cassandra guarda los
-- servicios ya ordenados de mayor a menor costo y el top-N es solo un LIMIT.
-- Se precalcula en Spark (Gold) para la ventana del 18/08 al 31/08/2025.
-- =====================================================================
CREATE TABLE IF NOT EXISTS default_keyspace.top_services_14d (
    org_id        text,
    cost_14d      double,
    service       text,
    requests_14d  double,
    window_end    date,
    PRIMARY KEY ((org_id), cost_14d, service)
) WITH CLUSTERING ORDER BY (cost_14d DESC, service ASC);

-- Consulta 2: top 3 servicios por costo en los ultimos 14 dias
SELECT service, cost_14d, requests_14d
FROM default_keyspace.top_services_14d
WHERE org_id = 'org_0lvsnujz'
LIMIT 3;

-- =====================================================================
-- Tabla 3: tickets_by_severity_day
-- Consulta 3 de la consigna: evolucion de tickets criticos y tasa de SLA
-- breach por dia durante los ultimos 30 dias.
-- Es el TOTAL de todas las organizaciones: se suma el mart tickets_by_org_date
-- por severidad y dia, y la tasa se recalcula con los totales (no se promedian tasas).
-- Particion: severity (4 particiones: critical, high, medium, low).
-- Clustering: ticket_date DESC, asi lo mas reciente sale primero y los
-- ultimos 30 dias son un rango sobre el clustering.
-- Los 30 dias se cuentan desde la ultima fecha con tickets (31/08/2025).
-- =====================================================================
CREATE TABLE IF NOT EXISTS default_keyspace.tickets_by_severity_day (
    severity         text,
    ticket_date      date,
    tickets          int,
    sla_breaches     int,
    sla_breach_rate  double,
    PRIMARY KEY ((severity), ticket_date)
) WITH CLUSTERING ORDER BY (ticket_date DESC);

-- Consulta 3: tickets criticos y tasa de SLA breach por dia, ultimos 30 dias
SELECT ticket_date, tickets, sla_breaches, sla_breach_rate
FROM default_keyspace.tickets_by_severity_day
WHERE severity = 'critical'
  AND ticket_date >= '2025-08-02';

-- =====================================================================
-- Tabla 4: revenue_by_org_month
-- Consulta 4 de la consigna: revenue mensual con creditos e impuestos
-- aplicados, normalizado a USD.
-- revenue_usd = (subtotal - credits + taxes) * fx_aplicado, con un solo FX
-- por moneda y mes (decision D-01).
-- Particion: org_id. Clustering: month DESC (el mes mas reciente primero).
-- =====================================================================
CREATE TABLE IF NOT EXISTS default_keyspace.revenue_by_org_month (
    org_id        text,
    month         date,
    org_name      text,
    currency      text,
    fx_aplicado   double,
    subtotal_usd  double,
    credits_usd   double,
    taxes_usd     double,
    revenue_usd   double,
    PRIMARY KEY ((org_id), month)
) WITH CLUSTERING ORDER BY (month DESC);

-- Consulta 4: revenue mensual en USD de una organizacion
SELECT month, currency, fx_aplicado, subtotal_usd, credits_usd, taxes_usd, revenue_usd
FROM default_keyspace.revenue_by_org_month
WHERE org_id = 'org_h2m5zja8';

-- =====================================================================
-- Tabla 5: genai_tokens_by_org_date
-- Consulta 5 de la consigna: tokens GenAI y costo estimado por dia,
-- cuando existan.
-- Los tokens llegan con schema_version 2 (desde el 18/07/2025). Antes hay
-- costo de GenAI pero genai_tokens queda en null (no en 0).
-- Particion: org_id. Clustering: usage_date DESC (permite pedir un rango de fechas).
-- =====================================================================
CREATE TABLE IF NOT EXISTS default_keyspace.genai_tokens_by_org_date (
    org_id               text,
    usage_date           date,
    org_name             text,
    genai_tokens         bigint,
    costo_genai_usd      double,
    costo_por_1k_tokens  double,
    schema_version       int,
    PRIMARY KEY ((org_id), usage_date)
) WITH CLUSTERING ORDER BY (usage_date DESC);

-- Consulta 5: tokens y costo de GenAI por dia, en un rango que cruza el cambio de esquema
SELECT usage_date, genai_tokens, costo_genai_usd, costo_por_1k_tokens, schema_version
FROM default_keyspace.genai_tokens_by_org_date
WHERE org_id = 'org_h2m5zja8'
  AND usage_date >= '2025-07-14' AND usage_date <= '2025-07-22';