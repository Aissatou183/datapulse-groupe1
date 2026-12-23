"""Controles qualite de lake.bronze.era5_horaire : unicite des cles, colonnes obligatoires non nulles, fraicheur.

Usage : python controles_qualite.py AAAA-MM-JJ
Code de sortie 1 si un controle echoue (le DAG Airflow echoue alors et declenche l'alerte).
"""
import sys

from charger_bronze import creer_session
import os
import re


def lake(texte):
    """Sur la plateforme partagée, lake.bronze devient lake.g1_bronze ; en local, rien ne change."""
    groupe = re.search(r"/groupes/(g\d)/", __file__)
    prefixe = os.getenv("ICEBERG_NAMESPACE_PREFIX") or (groupe.group(1) + "_" if groupe else "")
    return re.sub(r"\blake\.(?=bronze|silver|gold)", "lake." + prefixe, texte)


TABLE = lake("lake.bronze.era5_horaire")


def controler(date_execution):
    spark = creer_session()
    spark.sparkContext.setLogLevel("ERROR")
    resultats = []

    doublons = spark.sql(
        f"SELECT COUNT(*) AS n FROM (SELECT departement, heure_iso FROM {TABLE} "
        f"GROUP BY 1, 2 HAVING COUNT(*) > 1)").first()["n"]
    resultats.append(("unicite_cles", doublons == 0, f"{doublons} cle(s) en double"))

    nuls = spark.sql(
        f"SELECT COUNT(*) AS n FROM {TABLE} "
        f"WHERE departement IS NULL OR heure_iso IS NULL OR temperature_2m IS NULL").first()["n"]
    resultats.append(("colonnes_obligatoires", nuls == 0, f"{nuls} ligne(s) avec une valeur obligatoire nulle"))

    frais = spark.sql(
        f"SELECT COUNT(*) AS n FROM {TABLE} WHERE date_ingestion = '{date_execution}'").first()["n"]
    resultats.append(("fraicheur", frais > 0, f"{frais} ligne(s) ingeree(s) pour date={date_execution}"))

    spark.stop()
    for nom, ok, detail in resultats:
        print(f"[{'OK' if ok else 'ECHEC'}] {nom} : {detail}")
    if not all(ok for _, ok, _ in resultats):
        sys.exit(1)


if __name__ == "__main__":
    controler(sys.argv[1])
