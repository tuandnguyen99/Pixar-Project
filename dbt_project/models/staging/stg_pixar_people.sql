SELECT
    MD5(LOWER(TRIM(FILM))) AS film_key,
    TRIM(FILM)::VARCHAR AS film_title,
    TRIM(ROLE_TYPE)::VARCHAR AS role_type,
    TRIM(NAME)::VARCHAR AS person_name,
    _LOADED_AT::TIMESTAMP_TZ AS loaded_at
FROM {{ source('pixar_raw', 'PIXAR_PEOPLE') }}
WHERE FILM IS NOT NULL
