INSERT INTO source.customers
(
    customer_id,
    first_name,
    last_name,
    email,
    city,
    age,
    segment,
    monthly_income,
    customer_status,
    created_at,
    source_updated_at
)
SELECT
    generated_id AS customer_id,

    (
        ARRAY[
            'Emre',
            'Ayse',
            'Mehmet',
            'Elif',
            'Can',
            'Zeynep',
            'Mert',
            'Selin',
            'Burak',
            'Derya'
        ]
    )[((generated_id - 1) % 10) + 1]
        AS first_name,

    (
        ARRAY[
            'Peker',
            'Yilmaz',
            'Kaya',
            'Demir',
            'Sahin',
            'Celik',
            'Aydin',
            'Arslan',
            'Koc',
            'Kurt'
        ]
    )[((generated_id - 1) % 10) + 1]
        AS last_name,

    'customer_'
        || generated_id
        || '@example.com'
        AS email,

    CASE
        WHEN generated_id % 100 < 50
            THEN 'Istanbul'

        WHEN generated_id % 100 < 70
            THEN 'Ankara'

        WHEN generated_id % 100 < 82
            THEN 'Izmir'

        WHEN generated_id % 100 < 92
            THEN 'Bursa'

        ELSE 'Antalya'
    END AS city,

    18 + (generated_id % 48)
        AS age,

    CASE
        WHEN generated_id % 10 < 6
            THEN 'MASS'

        WHEN generated_id % 10 < 9
            THEN 'AFFLUENT'

        ELSE 'PREMIUM'
    END AS segment,

    (
        20000
        + (generated_id * 37) % 80000
    )::NUMERIC(12, 2)
        AS monthly_income,

    CASE
        WHEN generated_id % 10 = 0
            THEN 'INACTIVE'

        ELSE 'ACTIVE'
    END AS customer_status,

    CURRENT_TIMESTAMP
        - (generated_id % 1825) * INTERVAL '1 day'
        AS created_at,

    CURRENT_TIMESTAMP
        - (generated_id % 30) * INTERVAL '1 day'
        AS source_updated_at

FROM generate_series(
    1,
    100000
) AS generated_customers(generated_id);


ANALYZE source.customers;