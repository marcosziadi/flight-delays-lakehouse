
-- Gold A - Consulta analitica 2
-- Retraso promedio de salida segun las condiciones de
-- precipitacion y viento para los 10 aeropuertos de
-- origen con mayor cantidad de vuelos programados.

WITH top_10_airports AS (

    SELECT
        origin_airport_key,
        COUNT(*) AS total_airport_flights

    FROM gold.fact_flights

    WHERE origin_airport_key <> '__UNKNOWN__'

    GROUP BY
        origin_airport_key

    ORDER BY
        total_airport_flights DESC,
        origin_airport_key

    LIMIT 10

)

SELECT
    a.airport_key AS airport_code,

    t.total_airport_flights,

    w.precipitation_category,
    w.wind_category,

    COUNT(*) AS total_flights,

    COUNT(f.departure_delay_min)
        AS evaluable_flights,

    COUNT(*) - COUNT(f.departure_delay_min)
        AS non_evaluable_flights,

    ROUND(
        AVG(f.departure_delay_min),
        2
    ) AS avg_departure_delay_min

FROM gold.fact_flights AS f

INNER JOIN top_10_airports AS t
    ON f.origin_airport_key = t.origin_airport_key

INNER JOIN gold.dim_airport AS a
    ON f.origin_airport_key = a.airport_key

INNER JOIN gold.dim_weather AS w
    ON f.weather_key = w.weather_key

GROUP BY
    a.airport_key,
    t.total_airport_flights,
    w.precipitation_category,
    w.wind_category

ORDER BY
    t.total_airport_flights DESC,
    a.airport_key,
    avg_departure_delay_min DESC,
    w.precipitation_category,
    w.wind_category;
