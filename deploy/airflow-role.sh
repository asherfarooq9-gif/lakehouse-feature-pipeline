#!/bin/sh
# Runs once, when the database volume is created. Airflow gets its own role that owns one database and
# nothing else: it is not a superuser and cannot create roles or databases.
set -eu
psql --set=ON_ERROR_STOP=1 --username "$POSTGRES_USER" --set=password="$AIRFLOW_DB_PASSWORD" <<'SQL'
CREATE ROLE airflow LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD :'password';
CREATE DATABASE airflow OWNER airflow;
SQL
