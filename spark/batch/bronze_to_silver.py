"""Job bronze -> silver : typage, contrôles qualité, quarantaine."""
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



def cast_types(df: DataFrame) -> DataFrame:
    """Convertit les colonnes texte de bronze en vrais types.

    - heure_iso      ("2024-01-01T00:00") -> heure (timestamp)
    - date_ingestion ("2026-12-15")       -> date_ingestion (date)
    Une valeur illisible donne null (sans erreur) : elle sera rejetée plus tard.
    """
    return (df
            .withColumn("heure", F.to_timestamp("heure_iso", "yyyy-MM-dd'T'HH:mm"))
            .withColumn("date_ingestion", F.to_date("date_ingestion", "yyyy-MM-dd")))


def corriger_humidite_sol(df: DataFrame) -> DataFrame:
    """Ramène à 0 les humidités du sol entre -0,01 et 0 (artefact d'arrondi ERA5).

    Les valeurs plus négatives restent telles quelles : elles seront rejetées
    par le contrôle qualité.
    """
    sol = F.col("soil_moisture_0_to_7cm")
    return df.withColumn(
        "soil_moisture_0_to_7cm",
        F.when((sol < 0) & (sol >= -0.01), F.lit(0.0)).otherwise(sol))


def ajouter_motif_rejet(df: DataFrame) -> DataFrame:
    """Ajoute la colonne motif_rejet : null si la ligne est valide, sinon la 1re règle violée."""
    return df.withColumn(
        "motif_rejet",
        F.when(F.col("heure").isNull(), "heure_invalide")
         .when(F.col("temperature_2m").isNull()
               | F.col("relative_humidity_2m").isNull()
               | F.col("precipitation").isNull()
               | F.col("soil_moisture_0_to_7cm").isNull()
               | F.col("et0_fao_evapotranspiration").isNull(), "valeur_manquante")
         .when(~F.col("temperature_2m").between(-10, 60), "temperature_hors_plage")
         .when(~F.col("relative_humidity_2m").between(0, 100), "humidite_hors_plage")
         .when(F.col("precipitation") < 0, "pluie_negative")
         .when(~F.col("soil_moisture_0_to_7cm").between(0, 1), "humidite_sol_hors_plage")
         .when(F.col("et0_fao_evapotranspiration") < 0, "et0_negative"))


def dedoublonner(df: DataFrame) -> DataFrame:
    """Garde, pour chaque (departement, heure_iso), la ligne ingérée le plus récemment."""
    fenetre = (Window.partitionBy("departement", "heure_iso")
               .orderBy(F.col("date_ingestion").desc()))
    return (df.withColumn("rang", F.row_number().over(fenetre))
              .filter(F.col("rang") == 1)
              .drop("rang"))


def separer_valides_rejetes(df: DataFrame):
    """Sépare un DataFrame portant motif_rejet en (valides, rejetes).

    - valides : motif_rejet null ; la colonne motif_rejet est retirée (elle va dans silver)
    - rejetes : motif_rejet renseigné ; on ajoute la date du rejet (elle va en quarantaine)
    """
    valides = df.filter(F.col("motif_rejet").isNull()).drop("motif_rejet")
    rejetes = (df.filter(F.col("motif_rejet").isNotNull())
                 .withColumn("date_rejet", F.current_date()))
    return valides, rejetes


def creer_tables(spark) -> None:
    """Crée, si elles n'existent pas, le namespace silver, la table silver et la quarantaine."""
    spark.sql(lake("CREATE NAMESPACE IF NOT EXISTS lake.silver"))
    spark.sql(lake("""
        CREATE TABLE IF NOT EXISTS lake.silver.era5_horaire (
            departement STRING, latitude DOUBLE, longitude DOUBLE,
            heure TIMESTAMP,
            temperature_2m DOUBLE, relative_humidity_2m DOUBLE, precipitation DOUBLE,
            soil_moisture_0_to_7cm DOUBLE, et0_fao_evapotranspiration DOUBLE,
            fichier_source STRING, date_ingestion DATE, annee INT)
        USING iceberg
        PARTITIONED BY (annee)"""))
    spark.sql(lake("""
        CREATE TABLE IF NOT EXISTS lake.silver.quarantaine (
            departement STRING, latitude DOUBLE, longitude DOUBLE,
            heure_iso STRING,
            temperature_2m DOUBLE, relative_humidity_2m DOUBLE, precipitation DOUBLE,
            soil_moisture_0_to_7cm DOUBLE, et0_fao_evapotranspiration DOUBLE,
            fichier_source STRING, date_ingestion DATE, annee INT,
            motif_rejet STRING, date_rejet DATE)
        USING iceberg
        PARTITIONED BY (annee)"""))



COLONNES_SILVER = ["departement", "latitude", "longitude", "heure",
                   "temperature_2m", "relative_humidity_2m", "precipitation",
                   "soil_moisture_0_to_7cm", "et0_fao_evapotranspiration",
                   "fichier_source", "date_ingestion", "annee"]
COLONNES_QUARANTAINE = ["departement", "latitude", "longitude", "heure_iso",
                        "temperature_2m", "relative_humidity_2m", "precipitation",
                        "soil_moisture_0_to_7cm", "et0_fao_evapotranspiration",
                        "fichier_source", "date_ingestion", "annee",
                        "motif_rejet", "date_rejet"]


def traiter(spark, date_execution: str) -> None:
    """Traite les lignes de bronze ingérées à cette date. Relançable sans doublon."""
    datetime.strptime(date_execution, "%Y-%m-%d")  # lève une erreur si le format est faux
    creer_tables(spark)

    bronze = (spark.table(lake("lake.bronze.era5_horaire"))
              .filter(F.col("date_ingestion") == date_execution))
    brut = ajouter_motif_rejet(corriger_humidite_sol(cast_types(bronze)))
    valides, rejetes = separer_valides_rejetes(brut)
    valides = dedoublonner(valides).select(*COLONNES_SILVER)
    rejetes = rejetes.select(*COLONNES_QUARANTAINE)

    # Silver : MERGE (met à jour ou insère), donc relancer ne duplique rien
    valides.createOrReplaceTempView("valides_du_jour")
    spark.sql(lake("""
        MERGE INTO lake.silver.era5_horaire t
        USING valides_du_jour s
        ON t.departement = s.departement AND t.heure = s.heure AND t.annee = s.annee
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *"""))

    # Quarantaine : on efface les rejets de cette date, puis on les réécrit
    spark.sql(lake(f"DELETE FROM lake.silver.quarantaine WHERE date_ingestion = DATE '{date_execution}'"))
    rejetes.writeTo(lake("lake.silver.quarantaine")).append()

    n_silver = spark.table(lake("lake.silver.era5_horaire")).count()
    n_rejets = spark.table(lake("lake.silver.quarantaine")).count()
    print(f"silver.era5_horaire : {n_silver} lignes ; quarantaine : {n_rejets} lignes")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Job bronze -> silver")
    parser.add_argument("date", help="date d'ingestion à traiter, AAAA-MM-JJ")
    args = parser.parse_args()
    try:
        spark = (SparkSession.builder.appName("bronze_to_silver")
                 .config("spark.sql.session.timeZone", "UTC")
                 .config("spark.sql.extensions",
                         "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                 .getOrCreate())
        traiter(spark, args.date)
        spark.stop()
    except Exception as erreur:
        print(f"ERREUR bronze_to_silver ({args.date}) : {erreur}", file=sys.stderr)
        sys.exit(1)  # Airflow voit la tâche en échec