#!/bin/bash
# Runs once on first start of the Postgres container.
set -e
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" <<SQL
CREATE DATABASE airflow;
CREATE DATABASE crm;
CREATE ROLE crm_reader LOGIN PASSWORD '${CRM_READER_PASSWORD:-crm_reader_pw}';
ALTER ROLE crm_reader SET default_transaction_read_only = on;
SQL
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname crm <<SQL
-- Demo CRM (synthetic) used by the read-only PostgreSQL source connector
CREATE TABLE accounts (account_id text PRIMARY KEY, customer_id text, company text, industry text, annual_value numeric, owner text, created_at timestamp);
INSERT INTO accounts
SELECT 'ACC-' || lpad(g::text, 4, '0'), 'C-' || lpad(((g * 7) % 500 + 1)::text, 4, '0'),
       'Synthetic Co ' || g, (ARRAY['retail','software','logistics','health','energy'])[1 + g % 5],
       round((1000 + random() * 50000)::numeric, 2), (ARRAY['maria','dev','sam','lin'])[1 + g % 4], now() - (g || ' days')::interval
FROM generate_series(1, 250) g;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT CONNECT ON DATABASE crm TO crm_reader;
GRANT USAGE ON SCHEMA public TO crm_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO crm_reader;
SQL
