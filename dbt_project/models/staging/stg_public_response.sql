WITH source AS (
    SELECT * FROM {{ source('pixar_raw', 'PUBLIC_RESPONSE') }}
),

deduped AS (
    SELECT
        MD5(LOWER(TRIM(FILM))) AS film_key,
        TRIM(FILM)::VARCHAR AS film_title,
        ROTTEN_TOMATOES_SCORE::FLOAT AS rotten_tomatoes_score,
        ROTTEN_TOMATOES_COUNTS::NUMBER AS rotten_tomatoes_counts,
        METACRITIC_SCORE::FLOAT AS metacritic_score,
        METACRITIC_COUNTS::NUMBER AS metacritic_counts,
        NULLIF(TRIM(CINEMA_SCORE), '')::VARCHAR AS cinema_score,
        IMDB_SCORE::FLOAT AS imdb_score,
        IMDB_COUNTS::NUMBER AS imdb_counts,
        _LOADED_AT::TIMESTAMP_TZ AS loaded_at,
        ROW_NUMBER() OVER (PARTITION BY LOWER(TRIM(FILM)) ORDER BY _LOADED_AT DESC) AS rn
    FROM source
    WHERE FILM IS NOT NULL
)

SELECT
    film_key,
    film_title,
    rotten_tomatoes_score,
    rotten_tomatoes_counts,
    metacritic_score,
    metacritic_counts,
    cinema_score,
    imdb_score,
    imdb_counts,
    loaded_at
FROM deduped
WHERE rn = 1
