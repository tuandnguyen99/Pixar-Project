SELECT
    film_key,
    film_number,
    film_title,
    release_date,
    YEAR(release_date) AS release_year,
    run_time_minutes,
    film_rating,
    plot
FROM {{ ref('stg_pixar_films') }}
