CREATE SCHEMA IF NOT EXISTS source;
CREATE SCHEMA IF NOT EXISTS analytics;


CREATE TABLE source.customers
(
    customer_id BIGINT PRIMARY KEY,

    first_name VARCHAR(50) NOT NULL,
    last_name VARCHAR(50) NOT NULL,
    email VARCHAR(150) NOT NULL UNIQUE,

    city VARCHAR(50) NOT NULL,
    age SMALLINT NOT NULL,

    segment VARCHAR(30) NOT NULL,
    monthly_income NUMERIC(12, 2) NOT NULL,
    customer_status VARCHAR(20) NOT NULL,

    created_at TIMESTAMP NOT NULL,
    source_updated_at TIMESTAMP NOT NULL
);


CREATE INDEX idx_customers_city
    ON source.customers(city);


CREATE INDEX idx_customers_source_updated_at
    ON source.customers(source_updated_at);