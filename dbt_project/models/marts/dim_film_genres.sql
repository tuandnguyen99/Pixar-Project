SELECT
    film_key,
    film_title,
    genre_category,
    genre_value
FROM {{ ref('stg_genres') }}
