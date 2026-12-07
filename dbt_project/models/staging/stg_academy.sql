SELECT
    MD5(LOWER(TRIM(FILM))) AS film_key,
    TRIM(FILM)::VARCHAR AS film_title,
    TRIM(AWARD_TYPE)::VARCHAR AS award_type,
    TRIM(STATUS)::VARCHAR AS award_status,
    _LOADED_AT::TIMESTAMP_TZ AS loaded_at
FROM {{ source('pixar_raw', 'ACADEMY') }}
WHERE FILM IS NOT NULL
