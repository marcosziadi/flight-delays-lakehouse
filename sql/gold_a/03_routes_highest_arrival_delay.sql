
-- Gold A - Consulta analitica 3
-- Las 10 rutas con mayor retraso promedio de llegada,
-- considerando solamente rutas con al menos 1000
-- vuelos programados.
--
-- Para calcular el promedio se consideran solamente
-- vuelos completados con retraso de llegada disponible.

WITH route_statistics AS (

    SELECT
        o.airport_key AS origin_airport_code,
        d.airport_key AS destination_airport_code,

        COUNT(*) AS total_scheduled_flights,

        COUNT(f.is_arrival_delayed_15)
            AS evaluable_flights,

        COUNT(*) - COUNT(f.is_arrival_delayed_15)
            AS non_evaluable_flights,

        AVG(
            CASE
                WHEN f.is_arrival_delayed_15 IS NOT NULL
                    THEN f.arrival_delay_min
            END
        ) AS avg_arrival_delay_min

    FROM gold.fact_flights AS f

    INNER JOIN gold.dim_airport AS o
        ON f.origin_airport_key = o.airport_key

    INNER JOIN gold.dim_airport AS d
        ON f.destination_airport_key = d.airport_key

    WHERE
        o.airport_key <> '__UNKNOWN__'
        AND d.airport_key <> '__UNKNOWN__'

    GROUP BY
        o.airport_key,
        d.airport_key

    HAVING
        COUNT(*) >= 1000
        AND COUNT(f.is_arrival_delayed_15) > 0

)

SELECT
    origin_airport_code,
    destination_airport_code,
    total_scheduled_flights,
    evaluable_flights,
    non_evaluable_flights,

    ROUND(
        avg_arrival_delay_min,
        2
    ) AS avg_arrival_delay_min

FROM route_statistics AS r

ORDER BY
    r.avg_arrival_delay_min DESC,
    total_scheduled_flights DESC,
    origin_airport_code,
    destination_airport_code

LIMIT 10;
