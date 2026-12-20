#!/usr/bin/env bash
# Comparaison MapReduce (Hadoop Streaming) / Spark sur le meme indicateur :
# temperature moyenne par departement et par annee (lake.silver.era5_horaire).
# Usage : bash mapreduce/comparer.sh [annee_min]   (defaut 1990)
# Prerequis : postgres, namenode, datanode, spark-master et spark-worker demarres.
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
ANNEE_MIN="${1:-1990}"
SORTIE="mapreduce/resultats.txt"
LOG_MR="$(mktemp)"
LOG_VER="$(mktemp)"

loc() { cat "$@" | grep -cvE '^[[:space:]]*(#|$)' || true; }
val() { grep -h '^RESUME' "$1" | tr ' ' '\n' | grep "^$2=" | cut -d= -f2- || true; }

echo "== 1. Export de silver vers HDFS (annee >= ${ANNEE_MIN})"
docker compose exec -T spark-master /opt/spark/bin/spark-submit /opt/mapreduce/exporter_entree.py "$ANNEE_MIN"

echo "== 2. MapReduce (Hadoop Streaming, mode local)"
docker compose run --rm --no-deps -T mapreduce 2>&1 | tee "$LOG_MR"

echo "== 3. Spark"
t1=$(date +%s)
docker compose exec -T spark-master /opt/spark/bin/spark-submit /opt/mapreduce/comparaison_spark.py
t2=$(date +%s)
DUREE_SPARK=$((t2 - t1))

echo "== 4. Verification des sorties"
docker compose run --rm --no-deps -T mapreduce bash /opt/mapreduce/lancer_mr.sh verifier 2>&1 | tee "$LOG_VER"

LOC_MR=$(loc mapreduce/mapper.py mapreduce/reducer.py)
LOC_SP=$(loc mapreduce/comparaison_spark.py)
{
  echo "Comparaison MapReduce / Spark - $(date -u '+%Y-%m-%d %H:%M UTC')"
  echo "Indicateur : temperature moyenne par departement et par annee (silver.era5_horaire, annee >= ${ANNEE_MIN})"
  echo "Entree : $(val "$LOG_MR" lignes_entree) lignes, $(val "$LOG_MR" taille_entree) (TSV dans HDFS)"
  echo "Conditions : 1 NameNode + 1 DataNode, replication 1 ; MapReduce en mode local (Hadoop 3.4.3, Python 3, conteneur de 1 Go) ; Spark 3.5.10 (1 worker, 1 coeur, executeur de 768 Mo)"
  echo "Les durees incluent le demarrage de la JVM (hadoop jar / spark-submit)."
  echo
  echo "| Critere | MapReduce (Streaming, Python) | Spark (PySpark) |"
  echo "|---|---|---|"
  echo "| Temps d'execution | $(val "$LOG_MR" duree_s) s | ${DUREE_SPARK} s |"
  echo "| Lignes de code (hors commentaires et lignes vides) | ${LOC_MR} (mapper + reducer) | ${LOC_SP} |"
  echo "| Lignes en sortie | $(val "$LOG_VER" lignes_mr) | $(val "$LOG_VER" lignes_spark) |"
  echo
  echo "Lignes identiques entre les deux sorties : $(val "$LOG_VER" lignes_identiques) sur $(val "$LOG_VER" lignes_mr)"
} | tee "$SORTIE"