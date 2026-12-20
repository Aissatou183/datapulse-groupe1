"""Exporte lake.silver.era5_horaire vers HDFS en TSV (departement, annee, temperature).

Entree commune du MapReduce et du job Spark du comparatif.
Usage : spark-submit exporter_entree.py [annee_min]   (defaut 1990)
"""
import sys

from pyspark.sql import SparkSession

SORTIE = "hdfs://namenode:8020/datalake/mapreduce/entree"
annee_min = int(sys.argv[1]) if len(sys.argv) > 1 else 1990

spark = SparkSession.builder.appName("exporter_entree_mapreduce").getOrCreate()
(spark.table("lake.silver.era5_horaire")
      .where(f"annee >= {annee_min}")
      .select("departement", "annee", "temperature_2m")
      .write.mode("overwrite").option("sep", "\t").csv(SORTIE))
print(f"EXPORT termine : {SORTIE} (annee >= {annee_min})")