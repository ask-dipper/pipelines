-- Create the DuckLake catalog: a login role and a database it owns, with the
-- password from the mounted file. Postgres runs this once, on an empty volume,
-- with ON_ERROR_STOP set.

-- psql quotes the variable (:'password'), so the password is never parsed as
-- SQL. Surrounding whitespace is trimmed, as the loaders and dbt trim it.
\set password `cat /run/secrets/ducklake_catalog_password`
SELECT btrim(:'password', E' \t\r\n') AS password \gset
SELECT :'password' = '' AS empty_password \gset
\if :empty_password
DO 'BEGIN RAISE EXCEPTION ''The DuckLake catalog password file is empty''; END';
\endif

CREATE ROLE ducklake LOGIN PASSWORD :'password';
CREATE DATABASE ducklake OWNER ducklake;
REVOKE ALL ON DATABASE ducklake FROM PUBLIC;
