-- Create the DuckLake catalog: a login role and a database it owns, with the
-- password from the mounted file, and a read-only login for readers outside
-- the stack, such as Cube, with the password from its own file. Postgres runs
-- this once, on an empty volume, with ON_ERROR_STOP set.

-- psql quotes the variables (:'password'), so a password is never parsed as
-- SQL. Surrounding whitespace is trimmed, as the loaders and dbt trim it.
\set password `cat /run/secrets/ducklake_catalog_password`
SELECT btrim(:'password', E' \t\r\n') AS password \gset
SELECT :'password' = '' AS empty_password \gset
\if :empty_password
DO 'BEGIN RAISE EXCEPTION ''The DuckLake catalog password file is empty''; END';
\endif

\set reader_password `cat /run/secrets/ducklake_reader_password`
SELECT btrim(:'reader_password', E' \t\r\n') AS reader_password \gset
SELECT :'reader_password' = '' AS empty_reader_password \gset
\if :empty_reader_password
DO 'BEGIN RAISE EXCEPTION ''The DuckLake reader password file is empty''; END';
\endif

CREATE ROLE ducklake LOGIN PASSWORD :'password';
CREATE ROLE ducklake_reader LOGIN PASSWORD :'reader_password';
CREATE DATABASE ducklake OWNER ducklake;
REVOKE ALL ON DATABASE ducklake FROM PUBLIC;
GRANT CONNECT ON DATABASE ducklake TO ducklake_reader;

-- The catalog tables live in the schema `lake`, which the loaders and dbt name
-- as the metadata schema. DuckLake adds tables to it as the lake grows, such
-- as one for inlined rows per lake table, and every read reads them, so the
-- reader gets SELECT on each table ducklake creates there from now on.
\connect ducklake
SET ROLE ducklake;
CREATE SCHEMA lake;
GRANT USAGE ON SCHEMA lake TO ducklake_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA lake GRANT SELECT ON TABLES TO ducklake_reader;
RESET ROLE;
