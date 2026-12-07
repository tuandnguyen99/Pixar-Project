SELECT
    MD5(LOWER(TRIM(FILM))) AS film_key,
    TRIM(FILM)::VARCHAR AS film_title,
    TRIM(CATEGORY)::VARCHAR AS genre_category,
    TRIM(VALUE)::VARCHAR AS genre_value,
    _LOADED_AT::TIMESTAMP_TZ AS loaded_at
FROM {{ source('pixar_raw', 'GENRES') }}
WHERE FILM IS NOT NULL
