SELECT
    film_key,
    film_title,
    role_type,
    person_name
FROM {{ ref('stg_pixar_people') }}
