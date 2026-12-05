-- =============================================================================
-- sql/04_cost_audit.sql -- de donde sale el costo de Snowflake
-- =============================================================================
-- Solo lecturas. Correr como ACCOUNTADMIN en una worksheet: las vistas de
-- SNOWFLAKE.ACCOUNT_USAGE no estan otorgadas al rol del pipeline.
--
-- ACCOUNT_USAGE tiene hasta 3 horas de demora (QUERY_HISTORY hasta 45 min):
-- lo de la ultima hora todavia no aparece.
--
-- Orden sugerido: 1 dice cuanto y de que tipo; 2 dice que warehouse; 3 dice
-- quien y que consultas; 4 dice cuantas veces se encendio; 5 es storage.
-- Correrlas tambien enciende un warehouse: usar AP_WH y dejar que suspenda.
-- =============================================================================

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE AP_WH;

-- -----------------------------------------------------------------------------
-- 1. Creditos por dia y por tipo de servicio (lo que se factura)
-- -----------------------------------------------------------------------------
-- credits_billed = computo + cloud services - ajuste. Cloud services solo se
-- cobra en la parte que supera el 10 % del computo del dia.
-- service_type distinto de WAREHOUSE_METERING (AUTO_CLUSTERING,
-- SERVERLESS_TASK, ...) es costo que el resource monitor no controla.
SELECT
    usage_date,
    service_type,
    ROUND(SUM(credits_used_compute), 4)                AS creditos_computo,
    ROUND(SUM(credits_used_cloud_services), 4)         AS creditos_cloud_services,
    ROUND(SUM(credits_adjustment_cloud_services), 4)   AS ajuste_cloud_services,
    ROUND(SUM(credits_billed), 4)                      AS creditos_facturados
FROM snowflake.account_usage.metering_daily_history
WHERE usage_date >= DATEADD(month, -2, CURRENT_DATE)
GROUP BY 1, 2
ORDER BY 1 DESC, 2;

-- Total por mes, para comparar con la factura. El precio por credito depende
-- de la edicion y la region (ver Admin > Cost Management en Snowsight).
SELECT
    DATE_TRUNC(month, usage_date)                      AS mes,
    ROUND(SUM(credits_billed), 4)                      AS creditos_facturados
FROM snowflake.account_usage.metering_daily_history
WHERE usage_date >= DATEADD(month, -3, CURRENT_DATE)
GROUP BY 1
ORDER BY 1 DESC;

-- -----------------------------------------------------------------------------
-- 2. Que warehouse consumio: AP_WH (pipeline) vs COMPUTE_WH u otros (Snowsight)
-- -----------------------------------------------------------------------------
SELECT
    warehouse_name,
    DATE_TRUNC(day, start_time)                        AS dia,
    ROUND(SUM(credits_used_compute), 4)                AS creditos_computo,
    ROUND(SUM(credits_used_cloud_services), 4)         AS creditos_cloud_services
FROM snowflake.account_usage.warehouse_metering_history
WHERE start_time >= DATEADD(month, -2, CURRENT_DATE)
GROUP BY 1, 2
ORDER BY 2 DESC, 1;

-- -----------------------------------------------------------------------------
-- 3. Quien y con que: usuario, rol, warehouse y tipo de consulta
-- -----------------------------------------------------------------------------
-- AP_PIPELINE_SVC es el pipeline (load, dbt, export, docs de Pages). Un
-- usuario humano en Snowsight tambien enciende warehouses.
SELECT
    user_name,
    role_name,
    warehouse_name,
    query_type,
    COUNT(*)                                           AS consultas,
    ROUND(SUM(execution_time) / 1000 / 60, 2)          AS minutos_ejecucion,
    ROUND(SUM(credits_used_cloud_services), 4)         AS creditos_cloud_services
FROM snowflake.account_usage.query_history
WHERE start_time >= DATEADD(day, -30, CURRENT_DATE)
GROUP BY 1, 2, 3, 4
ORDER BY minutos_ejecucion DESC
LIMIT 50;

-- Las 20 consultas mas largas del mes: si aparece algo que no es del pipeline,
-- ahi esta el costo inesperado.
SELECT
    start_time,
    user_name,
    warehouse_name,
    ROUND(total_elapsed_time / 1000, 1)                AS segundos,
    LEFT(query_text, 150)                              AS consulta
FROM snowflake.account_usage.query_history
WHERE start_time >= DATEADD(day, -30, CURRENT_DATE)
ORDER BY total_elapsed_time DESC
LIMIT 20;

-- -----------------------------------------------------------------------------
-- 4. Cuantas veces se encendio cada warehouse por dia
-- -----------------------------------------------------------------------------
-- Cada encendido cobra al menos 60 segundos, mas el AUTO_SUSPEND al final. Si
-- el pipeline enciende AP_WH 3 o 4 veces por dia (carga, dbt, export y docs de
-- Pages en otro workflow), cada uno paga su minimo y su cola de suspension.
SELECT
    warehouse_name,
    DATE_TRUNC(day, timestamp)                         AS dia,
    COUNT_IF(event_name = 'RESUME_WAREHOUSE')          AS encendidos,
    COUNT_IF(event_name = 'SUSPEND_WAREHOUSE')         AS apagados
FROM snowflake.account_usage.warehouse_events_history
WHERE timestamp >= DATEADD(day, -30, CURRENT_DATE)
GROUP BY 1, 2
ORDER BY 2 DESC, 1;

-- AUTO_SUSPEND actual de cada warehouse (columna auto_suspend, en segundos).
-- Un warehouse creado desde la UI arranca con 600: 10 minutos facturados de
-- mas en cada encendido. setup/snowflake_cost_guardrails.sql lo deja en 60.
SHOW WAREHOUSES;

-- Consumo del mes segun el resource monitor (used_credits / credit_quota).
SHOW RESOURCE MONITORS;

-- -----------------------------------------------------------------------------
-- 5. Storage: activo, time travel y fail-safe por dia
-- -----------------------------------------------------------------------------
-- Se cobra aunque no corra nada. Los full refresh y los DELETE dejan bytes en
-- time travel (1 dia) y fail-safe (7 dias). stage_bytes son los CSV del stage
-- interno, que no se borran por diseno (ADR-008).
SELECT
    usage_date,
    ROUND(storage_bytes  / POWER(1024, 3), 4)          AS gb_tablas,
    ROUND(stage_bytes    / POWER(1024, 3), 4)          AS gb_stages,
    ROUND(failsafe_bytes / POWER(1024, 3), 4)          AS gb_failsafe
FROM snowflake.account_usage.storage_usage
WHERE usage_date >= DATEADD(day, -30, CURRENT_DATE)
ORDER BY usage_date DESC;
