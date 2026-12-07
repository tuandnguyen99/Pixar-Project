WITH source AS (
    SELECT * FROM {{ source('pixar_raw', 'BOX_OFFICE') }}
),

deduped AS (
    SELECT
        MD5(LOWER(TRIM(FILM))) AS film_key,
        TRIM(FILM)::VARCHAR AS film_title,
        BUDGET::FLOAT AS budget,
        BOX_OFFICE_US_CANADA::NUMBER AS box_office_us_canada,
        BOX_OFFICE_OTHER::NUMBER AS box_office_other,
        BOX_OFFICE_WORLDWIDE::NUMBER AS box_office_worldwide,
        _LOADED_AT::TIMESTAMP_TZ AS loaded_at,
        ROW_NUMBER() OVER (PARTITION BY LOWER(TRIM(FILM)) ORDER BY _LOADED_AT DESC) AS rn
    FROM source
    WHERE FILM IS NOT NULL
)

SELECT
    film_key,
    film_title,
    budget,
    box_office_us_canada,
    box_office_other,
    box_office_worldwide,
    loaded_at
FROM deduped
WHERE rn = 1
