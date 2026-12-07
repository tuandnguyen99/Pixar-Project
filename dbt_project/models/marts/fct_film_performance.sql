WITH academy_agg AS (
    SELECT
        film_key,
        COUNT(*) AS oscar_nominations,
        COUNT_IF(LOWER(award_status) LIKE '%won%') AS oscar_wins
    FROM {{ ref('stg_academy') }}
    GROUP BY film_key
)

SELECT
    f.film_key,
    f.film_number,
    f.film_title,
    f.release_date,
    YEAR(f.release_date) AS release_year,
    b.budget,
    b.box_office_us_canada,
    b.box_office_other,
    b.box_office_worldwide,
    (b.box_office_worldwide - b.budget) AS profit_worldwide,
    ROUND(b.box_office_worldwide / NULLIF(b.budget, 0), 2) AS roi_ratio,
    p.rotten_tomatoes_score,
    p.rotten_tomatoes_counts,
    p.metacritic_score,
    p.metacritic_counts,
    p.cinema_score,
    p.imdb_score,
    p.imdb_counts,
    COALESCE(a.oscar_nominations, 0) AS oscar_nominations,
    COALESCE(a.oscar_wins, 0) AS oscar_wins
FROM {{ ref('stg_pixar_films') }} f
LEFT JOIN {{ ref('stg_box_office') }} b
    ON f.film_key = b.film_key
LEFT JOIN {{ ref('stg_public_response') }} p
    ON f.film_key = p.film_key
LEFT JOIN academy_agg a
    ON f.film_key = a.film_key
