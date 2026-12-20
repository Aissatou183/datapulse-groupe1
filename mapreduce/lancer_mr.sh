#!/bin/bash
# Execute dans le conteneur "mapreduce" (image Hadoop, mode local).
# Sans argument : lance le job Hadoop Streaming et mesure sa duree.
# Argument "verifier" : compare les sorties MapReduce et Spark.
set -euo pipefail
ENTREE=/datalake/mapreduce/entree
SORTIE=/datalake/mapreduce/sortie_mr

if [ "${1:-}" = "verifier" ]; then
  hdfs dfs -cat /datalake/mapreduce/sortie_mr/part-* | sort > /tmp/mr.txt
  hdfs dfs -cat /datalake/mapreduce/sortie_spark/part-* | sort > /tmp/sp.txt
  echo "RESUME lignes_mr=$(wc -l < /tmp/mr.txt) lignes_spark=$(wc -l < /tmp/sp.txt) lignes_identiques=$(comm -12 /tmp/mr.txt /tmp/sp.txt | wc -l)"
  exit 0
fi

hdfs dfs -rm -r -f -skipTrash "$SORTIE" > /dev/null 2>&1 || true
debut=$(date +%s)
hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-*.jar \
  -input "$ENTREE" -output "$SORTIE" \
  -mapper "python3 /opt/mapreduce/mapper.py" \
  -reducer "python3 /opt/mapreduce/reducer.py"
fin=$(date +%s)
taille=$(hdfs dfs -du -s -h "$ENTREE" | awk '{print $1 $2}')
lignes_entree=$(hdfs dfs -cat "$ENTREE"/part-* | wc -l)
echo "RESUME duree_s=$((fin - debut)) taille_entree=$taille lignes_entree=$lignes_entree"