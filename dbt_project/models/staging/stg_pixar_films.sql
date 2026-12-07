WITH source AS (
    SELECT * FROM {{ source('pixar_raw', 'PIXAR_FILMS') }}
),

deduped AS (
    SELECT
        MD5(LOWER(TRIM(FILM))) AS film_key,
        NUMBER::NUMBER AS film_number,
        TRIM(FILM)::VARCHAR AS film_title,
        TRY_TO_DATE(RELEASE_DATE::VARCHAR) AS release_date,
        RUN_TIME::NUMBER AS run_time_minutes,
        NULLIF(TRIM(FILM_RATING), '')::VARCHAR AS film_rating,
        NULLIF(TRIM(PLOT), '')::VARCHAR AS plot,
        _LOADED_AT::TIMESTAMP_TZ AS loaded_at,
        ROW_NUMBER() OVER (PARTITION BY LOWER(TRIM(FILM)) ORDER BY _LOADED_AT DESC) AS rn
    FROM source
    WHERE FILM IS NOT NULL
)

SELECT
    film_key,
    film_number,
    film_title,
    release_date,
    run_time_minutes,
    film_rating,
    plot,
    loaded_at
FROM deduped
WHERE rn = 1
