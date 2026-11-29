
-- Gold A - Consulta analitica 1
-- Tasa de vuelos con llegada demorada 15 minutos o mas,
-- por aerolinea y mes.
--
-- El denominador considera solamente vuelos evaluables:
-- no cancelados, no desviados y con retraso de llegada disponible.

SELECT
    d.year AS year,
    d.month AS month,
    a.airline_key AS airline_code,
    a.airline_name AS airline_name,

    COUNT(*) AS total_scheduled_flights,

    COUNT(f.is_arrival_delayed_15) AS evaluable_flights,

    SUM(
        CASE
            WHEN f.is_arrival_delayed_15 = TRUE THEN 1
            ELSE 0
        END
    ) AS delayed_flights,

    COUNT(*) - COUNT(f.is_arrival_delayed_15)
        AS non_evaluable_flights,

    ROUND(
        100.0 * SUM(
            CASE
                WHEN f.is_arrival_delayed_15 = TRUE THEN 1
                ELSE 0
            END
        ) / NULLIF(COUNT(f.is_arrival_delayed_15), 0),
        2
    ) AS delay_rate_pct

FROM gold.fact_flights AS f

INNER JOIN gold.dim_date AS d
    ON f.date_key = d.date_key

INNER JOIN gold.dim_airline AS a
    ON f.airline_key = a.airline_key

GROUP BY
    d.year,
    d.month,
    a.airline_key,
    a.airline_name

ORDER BY
    d.year,
    d.month,
    delay_rate_pct DESC,
    a.airline_key;
