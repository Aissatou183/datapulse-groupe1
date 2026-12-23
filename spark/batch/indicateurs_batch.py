"""Job gold -> indicateurs batch 1 à 3 (tables gold dédiées, chargées ensuite dans Elasticsearch).

Les trois tables sont calculées depuis le schéma en étoile (fait_meteo_horaire et ses
dimensions) et recalculées en entier à chaque passage : relancer ne duplique rien.

  gold.ind_temperature_mensuelle : indicateur 1, température moyenne par région et par mois,
                                   avec la normale historique (même mois, toutes années)
  gold.ind_pluie_hivernage       : indicateur 2, cumul de pluie de l'hivernage (juin à octobre)
                                   par région et par année, comparé à la moyenne historique
  gold.ind_forte_chaleur         : indicateur 3, jours de forte chaleur (maximum journalier de
                                   la température régionale >= 40 °C) par région et par décennie

Une valeur régionale est la moyenne des points des départements de la région.

Usage : spark-submit indicateurs_batch.py [AAAA-MM-JJ]
"""
import argparse
import sys
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession, Window, functions as F
import os
import re


def lake(texte):
    """Sur la plateforme partagée, lake.bronze devient lake.g1_bronze ; en local, rien ne change."""
    groupe = re.search(r"/groupes/(g\d)/", __file__)
    prefixe = os.getenv("ICEBERG_NAMESPACE_PREFIX") or (groupe.group(1) + "_" if groupe else "")
    return re.sub(r"\blake\.(?=bronze|silver|gold)", "lake." + prefixe, texte)


SEUIL_FORTE_CHALEUR = 40.0  # °C, seuil choisi par le groupe


def departement_region(dim_departement: DataFrame, dim_region: DataFrame) -> DataFrame:
    """Table de passage (id_departement, region)."""
    regions = dim_region.select("id_region", F.col("nom_region").alias("region"))
    return dim_departement.select("id_departement", "id_region").join(regions, "id_region") \
                          .select("id_departement", "region")


def build_ind_temperature_mensuelle(fait: DataFrame, dep_reg: DataFrame,
                                    dim_temps: DataFrame) -> DataFrame:
    """Indicateur 1 : température moyenne par (région, année, mois), normale et écart."""
    mois = dim_temps.select("heure", "mois")
    mensuel = (fait.join(dep_reg, "id_departement")
                   .join(F.broadcast(mois), "heure")
                   .groupBy("region", "annee", "mois")
                   .agg(F.avg("temperature_2m").alias("temp_moy")))
    meme_mois = Window.partitionBy("region", "mois")
    return (mensuel
            .withColumn("normale", F.avg("temp_moy").over(meme_mois))
            .withColumn("nb_annees", F.count(F.lit(1)).over(meme_mois).cast("int"))
            .withColumn("ecart", F.col("temp_moy") - F.col("normale"))
            .withColumn("periode", F.make_date(F.col("annee"), F.col("mois"), F.lit(1)))
            .select("region", "annee", "mois", "periode",
                    F.round("temp_moy", 2).alias("temp_moy"),
                    F.round("normale", 2).alias("normale"),
                    F.round("ecart", 2).alias("ecart"),
                    "nb_annees"))


def build_ind_pluie_hivernage(fait: DataFrame, dep_reg: DataFrame,
                              dim_temps: DataFrame) -> DataFrame:
    """Indicateur 2 : cumul de pluie de l'hivernage par (région, année), comparé à la moyenne."""
    hivernage = dim_temps.filter(F.col("saison") == "hivernage").select("heure")
    cumul = (fait.join(F.broadcast(hivernage), "heure")
                 .join(dep_reg, "id_departement")
                 .groupBy("region", "annee")
                 .agg((F.sum("precipitation") / F.countDistinct("id_departement"))
                      .alias("cumul_mm")))
    toutes_annees = Window.partitionBy("region")
    return (cumul
            .withColumn("moyenne_mm", F.avg("cumul_mm").over(toutes_annees))
            .withColumn("nb_annees", F.count(F.lit(1)).over(toutes_annees).cast("int"))
            .withColumn("ecart_mm", F.col("cumul_mm") - F.col("moyenne_mm"))
            .withColumn("ecart_pct", 100 * F.col("ecart_mm") / F.col("moyenne_mm"))
            .withColumn("debut", F.make_date(F.col("annee"), F.lit(6), F.lit(1)))
            .select("region", "annee", "debut",
                    F.round("cumul_mm", 1).alias("cumul_mm"),
                    F.round("moyenne_mm", 1).alias("moyenne_mm"),
                    F.round("ecart_mm", 1).alias("ecart_mm"),
                    F.round("ecart_pct", 1).alias("ecart_pct"),
                    "nb_annees"))


def build_ind_forte_chaleur(fait: DataFrame, dep_reg: DataFrame, dim_temps: DataFrame,
                            seuil: float = SEUIL_FORTE_CHALEUR) -> DataFrame:
    """Indicateur 3 : jours de forte chaleur par (région, décennie).

    On calcule d'abord la température horaire de la région (moyenne de ses départements),
    puis son maximum par jour, et on compte les jours où ce maximum atteint le seuil.
    `jours_par_an` ramène le compte à une année, car la dernière décennie est incomplète.
    """
    horaire = (fait.join(dep_reg, "id_departement")
                   .groupBy("region", "heure")
                   .agg(F.avg("temperature_2m").alias("t")))
    jours = (horaire.join(F.broadcast(dim_temps.select("heure", "date")), "heure")
                    .groupBy("region", "date")
                    .agg(F.max("t").alias("tmax")))
    return (jours
            .withColumn("decennie", (F.floor(F.year("date") / 10) * 10).cast("int"))
            .groupBy("region", "decennie")
            .agg(F.sum(F.when(F.col("tmax") >= seuil, 1).otherwise(0)).cast("int")
                  .alias("jours_forte_chaleur"),
                 F.count(F.lit(1)).cast("int").alias("jours_observes"))
            .withColumn("jours_par_an",
                        F.round(F.col("jours_forte_chaleur") * 365.25 / F.col("jours_observes"), 1))
            .withColumn("debut", F.make_date(F.col("decennie"), F.lit(1), F.lit(1))))


def traiter(spark, date_execution: str) -> None:
    """Recalcule les trois tables d'indicateurs. Relançable."""
    datetime.strptime(date_execution, "%Y-%m-%d")  # erreur si le format est faux
    fait = spark.table(lake("lake.gold.fait_meteo_horaire"))
    dim_temps = spark.table(lake("lake.gold.dim_temps"))
    dep_reg = departement_region(spark.table(lake("lake.gold.dim_departement")),
                                 spark.table(lake("lake.gold.dim_region")))
    tables = {
        "ind_temperature_mensuelle": build_ind_temperature_mensuelle(fait, dep_reg, dim_temps),
        "ind_pluie_hivernage": build_ind_pluie_hivernage(fait, dep_reg, dim_temps),
        "ind_forte_chaleur": build_ind_forte_chaleur(fait, dep_reg, dim_temps),
    }
    for nom, df in tables.items():
        df.writeTo(lake("lake.gold.") + nom).createOrReplace()
        print(lake(f"gold.{nom} : {spark.table(lake('lake.gold.') + nom).count()} lignes"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Job gold -> indicateurs batch 1 à 3")
    parser.add_argument("date", nargs="?", default=datetime.now().strftime("%Y-%m-%d"),
                        help="date d'exécution AAAA-MM-JJ (par défaut : aujourd'hui)")
    args = parser.parse_args()
    try:
        spark = (SparkSession.builder.appName("indicateurs_batch")
                 .config("spark.sql.session.timeZone", "UTC")
                 .getOrCreate())
        traiter(spark, args.date)
        spark.stop()
    except Exception as erreur:
        print(f"ERREUR indicateurs_batch ({args.date}) : {erreur}", file=sys.stderr)
        sys.exit(1)  # Airflow voit la tâche en échec
