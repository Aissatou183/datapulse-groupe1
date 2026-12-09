#!/bin/bash
set -e
# Le mot de passe vient de l'environnement : il n'est jamais écrit dans le dépôt
conf=/opt/spark/conf/spark-defaults.conf
grep -q '^spark.sql.catalog.lake.jdbc.password' "$conf" ||
  printf '\nspark.sql.catalog.lake.jdbc.password %s\n' "$ICEBERG_DB_PASSWORD" >> "$conf"
exec /opt/spark/bin/spark-class "$@"
