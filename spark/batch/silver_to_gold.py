"""Job silver -> gold : schéma en étoile (faits + dimensions) et quarantaine des faits rejetés."""
import argparse
import csv
import sys
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window, functions as F
import os
import re


def lake(texte):
    """Sur la plateforme partagée, lake.bronze devient lake.g1_bronze ; en local, rien ne change."""
    groupe = re.search(r"/groupes/(g\d)/", __file__)
    prefixe = os.getenv("ICEBERG_NAMESPACE_PREFIX") or (groupe.group(1) + "_" if groupe else "")
    return re.sub(r"\blake\.(?=bronze|silver|gold)", "lake." + prefixe, texte)


REFERENTIEL = "/opt/ref/departements.csv"
MOTIF_DEPARTEMENT_INCONNU = "departement_inconnu"


def build_dim_temps(df: DataFrame) -> DataFrame:
    """Une ligne par heure distincte, avec ses attributs calendaires.

    Entrée : silver (colonne `heure`, de type timestamp).
    Hivernage (saison des pluies) : de juin à octobre.
    """
    h = F.col("heure")
    return (df.select("heure").distinct()
              .withColumn("date", F.to_date(h))
              .withColumn("annee", F.year(h))
              .withColumn("mois", F.month(h))
              .withColumn("jour", F.dayofmonth(h))
              .withColumn("heure_du_jour", F.hour(h))
              .withColumn("saison",
                          F.when(F.month(h).between(6, 10), "hivernage")
                           .otherwise("saison_seche")))


def lire_referentiel(spark) -> DataFrame:
    """Lit departements.csv (région, département, coordonnées)."""
    if "/groupes/" in __file__:
        # Plateforme : le fichier du dépôt est lu par le pilote (les exécuteurs n'y ont pas accès)
        chemin = Path(__file__).resolve().parents[2] / "ingestion" / "era5" / "departements.csv"
        with chemin.open(encoding="utf-8") as fichier:
            source = spark.createDataFrame(list(csv.DictReader(fichier)))
    else:
        source = spark.read.option("header", True).csv(REFERENTIEL)
    return (source
            .select("region", "departement",
                    F.col("latitude").cast("double").alias("latitude"),
                    F.col("longitude").cast("double").alias("longitude")))


def build_dim_region(ref: DataFrame) -> DataFrame:
    """Une ligne par région, avec une clé numérique (ordre alphabétique des noms).

    Limite : la clé vient d'un row_number() ; si une région est ajoutée, les identifiants se
    décalent. Avec 14 régions et 46 départements fixes, c'est sans effet (voir le bilan critique).
    """
    fenetre = Window.orderBy("nom_region")
    return (ref.select(F.col("region").alias("nom_region")).distinct()
               .withColumn("id_region", F.row_number().over(fenetre))
               .select("id_region", "nom_region"))


def build_dim_departement(ref: DataFrame, dim_region: DataFrame) -> DataFrame:
    """Une ligne par département, rattaché à sa région par id_region."""
    fenetre = Window.orderBy("nom_departement")
    return (ref.select(F.col("departement").alias("nom_departement"),
                       "latitude", "longitude",
                       F.col("region").alias("nom_region"))
               .join(dim_region, "nom_region")
               .withColumn("id_departement", F.row_number().over(fenetre))
               .select("id_departement", "nom_departement",
                       "latitude", "longitude", "id_region"))


def build_fait_meteo(silver: DataFrame, dim_departement: DataFrame) -> DataFrame:
    """Table de faits : une ligne par (département, heure).

    - id_departement : clé vers dim_departement (jointure sur le nom)
    - heure          : clé vers dim_temps
    Une ligne dont le département est inconnu de la dimension n'entre pas dans les faits :
    build_rejets_gold la place en quarantaine.
    """
    deps = dim_departement.select("id_departement", "nom_departement")
    return (silver.join(deps, silver["departement"] == deps["nom_departement"], "inner")
                  .select("id_departement", "heure", "annee",
                          "temperature_2m", "relative_humidity_2m", "precipitation",
                          "soil_moisture_0_to_7cm", "et0_fao_evapotranspiration"))


def build_rejets_gold(silver: DataFrame, dim_departement: DataFrame) -> DataFrame:
    """Lignes de silver absentes des faits (département inconnu), avec le motif du rejet.

    Anti-jointure : faits + rejets = silver, aucune ligne ne disparaît sans trace.
    """
    deps = dim_departement.select("nom_departement")
    return (silver.join(deps, silver["departement"] == deps["nom_departement"], "left_anti")
                  .select("departement", "heure", "annee", "date_ingestion",
                          F.lit(MOTIF_DEPARTEMENT_INCONNU).alias("motif_rejet"),
                          F.current_date().alias("date_rejet")))


def creer_tables(spark) -> None:
    """Crée, si besoin, le namespace gold, les tables alimentées par MERGE et la quarantaine."""
    spark.sql(lake("CREATE NAMESPACE IF NOT EXISTS lake.gold"))
    spark.sql(lake("""
        CREATE TABLE IF NOT EXISTS lake.gold.dim_temps (
            heure TIMESTAMP, date DATE, annee INT, mois INT, jour INT,
            heure_du_jour INT, saison STRING)
        USING iceberg"""))
    spark.sql(lake("""
        CREATE TABLE IF NOT EXISTS lake.gold.fait_meteo_horaire (
            id_departement INT, heure TIMESTAMP, annee INT,
            temperature_2m DOUBLE, relative_humidity_2m DOUBLE, precipitation DOUBLE,
            soil_moisture_0_to_7cm DOUBLE, et0_fao_evapotranspiration DOUBLE)
        USING iceberg
        PARTITIONED BY (annee)"""))
    spark.sql(lake("""
        CREATE TABLE IF NOT EXISTS lake.gold.quarantaine (
            departement STRING, heure TIMESTAMP, annee INT, date_ingestion DATE,
            motif_rejet STRING, date_rejet DATE)
        USING iceberg
        PARTITIONED BY (annee)"""))


def traiter(spark, date_execution: str) -> None:
    """Construit gold à partir des lignes de silver ingérées à cette date. Relançable."""
    datetime.strptime(date_execution, "%Y-%m-%d")  # erreur si le format est faux
    creer_tables(spark)

    # Dimensions géographiques : petites, on les réécrit entièrement à chaque passage
    ref = lire_referentiel(spark)
    dim_region = build_dim_region(ref)
    dim_dep = build_dim_departement(ref, dim_region)
    dim_region.writeTo(lake("lake.gold.dim_region")).createOrReplace()
    dim_dep.writeTo(lake("lake.gold.dim_departement")).createOrReplace()

    silver = (spark.table(lake("lake.silver.era5_horaire"))
              .filter(F.col("date_ingestion") == date_execution))

    # Dimension temps : on n'insère que les heures nouvelles
    build_dim_temps(silver).createOrReplaceTempView("temps_du_jour")
    spark.sql(lake("""
        MERGE INTO lake.gold.dim_temps t
        USING temps_du_jour s ON t.heure = s.heure
        WHEN NOT MATCHED THEN INSERT *"""))

    # Faits : MERGE, donc relancer la même date ne duplique rien
    build_fait_meteo(silver, dim_dep).createOrReplaceTempView("faits_du_jour")
    spark.sql(lake("""
        MERGE INTO lake.gold.fait_meteo_horaire t
        USING faits_du_jour s
        ON t.id_departement = s.id_departement AND t.heure = s.heure AND t.annee = s.annee
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *"""))

    # Quarantaine : on efface les rejets de cette date, puis on les réécrit (relançable)
    spark.sql(lake(f"DELETE FROM lake.gold.quarantaine WHERE date_ingestion = DATE '{date_execution}'"))
    build_rejets_gold(silver, dim_dep).writeTo(lake("lake.gold.quarantaine")).append()

    n_faits = spark.table(lake("lake.gold.fait_meteo_horaire")).count()
    n_rejets = (spark.table(lake("lake.gold.quarantaine"))
                .filter(F.col("date_ingestion") == date_execution).count())
    print(f"gold.fait_meteo_horaire : {n_faits} lignes ; "
          f"gold.quarantaine ({date_execution}) : {n_rejets} lignes")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Job silver -> gold")
    parser.add_argument("date", help="date d'ingestion à traiter, AAAA-MM-JJ")
    args = parser.parse_args()
    try:
        spark = (SparkSession.builder.appName("silver_to_gold")
                 .config("spark.sql.session.timeZone", "UTC")
                 .config("spark.sql.extensions",
                         "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                 .getOrCreate())
        traiter(spark, args.date)
        spark.stop()
    except Exception as erreur:
        print(f"ERREUR silver_to_gold ({args.date}) : {erreur}", file=sys.stderr)
        sys.exit(1)  # Airflow voit la tâche en échec
