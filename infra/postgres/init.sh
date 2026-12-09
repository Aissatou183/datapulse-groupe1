#!/bin/bash
# Exécuté une seule fois, quand le volume PostgreSQL est vide
set -e
psql -v ON_ERROR_STOP=1 -U postgres <<SQL
CREATE USER airflow WITH PASSWORD '${AIRFLOW_DB_PASSWORD}';
CREATE DATABASE airflow OWNER airflow;
CREATE USER iceberg WITH PASSWORD '${ICEBERG_DB_PASSWORD}';
CREATE DATABASE iceberg OWNER iceberg;
SQL
