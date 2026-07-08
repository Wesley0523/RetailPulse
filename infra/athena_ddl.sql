-- athena_ddl.sql
--
-- Hand-written Athena table definitions for the RetailPulse curated zone.
-- Run these in the Athena query editor (or via `aws athena start-query-execution`)
-- after curated orders/events CSVs exist in S3.
--
-- Hand-writing the DDL instead of relying on a Glue crawler keeps the MVP
-- deterministic — a crawler can mis-infer types from a handful of sample
-- rows. This becomes the source of truth now; swap in a crawler/Glue
-- Catalog later once the schema is stable.
--
-- IMPORTANT: Athena tables map to an S3 *prefix* (folder), not a single
-- object key. Curated files must live inside a folder matching LOCATION
-- below, e.g. s3://<bucket>/curated/orders/orders.csv — not directly at
-- s3://<bucket>/curated/orders.csv.

CREATE DATABASE IF NOT EXISTS retailpulse;

CREATE EXTERNAL TABLE IF NOT EXISTS retailpulse.orders (
    order_id            string,
    customer_id         string,
    order_date          string,
    product_id          string,
    product_name        string,
    quantity            int,
    unit_price          double,
    status              string,
    is_missing_customer boolean,
    line_total          double
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
LINES TERMINATED BY '\n'
LOCATION 's3://retailpulse-dev-yourname/curated/orders/'
TBLPROPERTIES ('skip.header.line.count'='1');

CREATE EXTERNAL TABLE IF NOT EXISTS retailpulse.events (
    event_id      string,
    event_type    string,
    customer_id   string,
    session_id    string,
    product_id    string,
    event_timestamp string,
    is_anonymous  boolean
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
LINES TERMINATED BY '\n'
LOCATION 's3://retailpulse-dev-yourname/curated/events/'
TBLPROPERTIES ('skip.header.line.count'='1');

-- Sanity-check queries once both tables exist:

-- SELECT COUNT(*) FROM retailpulse.orders;
-- SELECT COUNT(*) FROM retailpulse.events;
