-- Runs once, the first time the Postgres container starts with an empty volume.
-- (To run it again: docker compose down -v, which deletes all the data.)

-- One database per tool, so their tables never mix.
CREATE DATABASE airflow;    -- Airflow's metadata (DAG runs, task states)
CREATE DATABASE metabase;   -- Metabase's settings (users, questions, dashboards)
CREATE DATABASE warehouse;  -- the cleaned sales data the dashboards read

\connect warehouse

-- One row per order, loaded by the Airflow DAG.
CREATE TABLE sales (
    order_id        TEXT          PRIMARY KEY,         -- loading the same order twice is impossible
    order_date      DATE          NOT NULL,
    customer_id     TEXT          NOT NULL,
    product         TEXT          NOT NULL,
    category        TEXT          NOT NULL,
    region          TEXT          NOT NULL,
    quantity        INTEGER       NOT NULL CHECK (quantity > 0),
    unit_price      NUMERIC(10,2) NOT NULL CHECK (unit_price > 0),
    revenue         NUMERIC(12,2) NOT NULL,            -- quantity * unit_price
    payment_method  TEXT          NOT NULL,
    source_file     TEXT          NOT NULL,            -- which MinIO file the row came from
    loaded_at       TIMESTAMPTZ   NOT NULL DEFAULT now()
);
