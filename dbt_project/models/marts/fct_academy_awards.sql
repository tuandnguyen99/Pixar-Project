SELECT
    film_key,
    film_title,
    award_type,
    award_status,
    CASE WHEN LOWER(award_status) LIKE '%won%' THEN TRUE ELSE FALSE END AS is_winner
FROM {{ ref('stg_academy') }}
