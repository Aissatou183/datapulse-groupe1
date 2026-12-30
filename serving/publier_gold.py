"""Publie une table gold du batch (indicateurs 1 à 3) dans Elasticsearch.

Usage : publier_gold.py <table> <index> <colonne_clé> [<colonne_clé> ...]
La combinaison des colonnes clés doit identifier une ligne de façon unique.
"""
import sys

from pyspark.sql import SparkSession, functions as F

from ecriture_es import ecrire
from index_es import creer_index

if __name__ == "__main__":
    if len(sys.argv) < 4:
        sys.exit(__doc__)
    table, index, cles = sys.argv[1], sys.argv[2], sys.argv[3:]
    # Crée l'index avec son mapping s'il n'existe pas encore (sans effet sinon), pour que
    # les dates et les nombres ne soient pas typés au hasard par Elasticsearch.
    creer_index()
    spark = SparkSession.builder.appName("publier_gold").getOrCreate()
    df = spark.table(table).withColumn("doc_id", F.concat_ws("|", *cles))
    ecrire(df, index)
    print("%d documents publiés dans %s" % (df.count(), index))
    spark.stop()
