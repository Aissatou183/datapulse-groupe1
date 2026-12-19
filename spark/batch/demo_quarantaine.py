"""Démo de la quarantaine gold : ajoute dans silver des lignes d'un département inconnu,
puis les retire. Les lignes de test ne servent qu'à montrer la table remplie.

Usage : spark-submit demo_quarantaine.py inserer|voir|nettoyer AAAA-MM-JJ
  inserer  : copie 3 lignes de silver (date donnée) sous un département inexistant
  voir     : affiche la table gold.quarantaine pour cette date
  nettoyer : supprime les lignes de test de silver et de gold.quarantaine
"""
import sys

from pyspark.sql import SparkSession, functions as F

DEPARTEMENT_TEST = "Departement_Inconnu_Test"


def main(action: str, date: str) -> None:
    spark = SparkSession.builder.appName("demo_quarantaine").getOrCreate()
    if action == "inserer":
        lignes = (spark.table("lake.silver.era5_horaire")
                  .filter((F.col("date_ingestion") == date) & (F.col("departement") == "Dakar"))
                  .limit(3)
                  .withColumn("departement", F.lit(DEPARTEMENT_TEST)))
        lignes.writeTo("lake.silver.era5_horaire").append()
        print("3 lignes de test ajoutées dans silver (département inconnu)")
    elif action == "voir":
        spark.sql(
            "SELECT departement, heure, motif_rejet, date_rejet FROM lake.gold.quarantaine "
            f"WHERE date_ingestion = DATE '{date}'").show(truncate=False)
    elif action == "nettoyer":
        spark.sql(f"DELETE FROM lake.silver.era5_horaire WHERE departement = '{DEPARTEMENT_TEST}'")
        spark.sql(f"DELETE FROM lake.gold.quarantaine WHERE departement = '{DEPARTEMENT_TEST}'")
        print("lignes de test supprimées de silver et de la quarantaine")
    else:
        sys.exit(__doc__)
    spark.stop()


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(sys.argv[1], sys.argv[2])
