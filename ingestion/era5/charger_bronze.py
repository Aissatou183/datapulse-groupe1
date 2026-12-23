"""Charge les JSON bruts ERA5 d'un dossier HDFS date dans la table Iceberg lake.bronze.era5_horaire.

Les valeurs sont chargees telles quelles (une ligne par heure, sans nettoyage).
Idempotence : MERGE INTO sur (departement, heure_iso, annee) ; relancer la meme date ne cree aucun doublon.
Le nom de fichier est lu avec la colonne cachee _metadata.file_name (deterministe), car un MERGE
refuse les colonnes de jointure issues de input_file_name() ou de reflect().
"""
import os
import sys

from pyspark.sql import SparkSession, functions as F

JARS = "/opt/jars/iceberg-spark-runtime-3.5_2.12-1.10.2.jar,/opt/jars/postgresql-42.7.8.jar"
VARS = ["temperature_2m", "relative_humidity_2m", "precipitation",
        "soil_moisture_0_to_7cm", "et0_fao_evapotranspiration"]


def creer_session():
    return (SparkSession.builder.appName("bronze_era5").master("local[1]")
            .config("spark.driver.memory", "512m")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.jars", JARS)
            .config("spark.hadoop.dfs.replication", "1")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.lake.type", "jdbc")
            .config("spark.sql.catalog.lake.uri", "jdbc:postgresql://postgres:5432/iceberg")
            .config("spark.sql.catalog.lake.jdbc.user", "iceberg")
            .config("spark.sql.catalog.lake.jdbc.password", os.environ["ICEBERG_DB_PASSWORD"])
            .config("spark.sql.catalog.lake.warehouse", "hdfs://namenode:8020/datalake/warehouse")
            .config("spark.sql.defaultCatalog", "lake")
            .getOrCreate())


def creer_table(spark):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
    spark.sql("""
        CREATE TABLE IF NOT EXISTS lake.bronze.era5_horaire (
            departement STRING, latitude DOUBLE, longitude DOUBLE,
            heure_iso STRING,
            temperature_2m DOUBLE, relative_humidity_2m DOUBLE, precipitation DOUBLE,
            soil_moisture_0_to_7cm DOUBLE, et0_fao_evapotranspiration DOUBLE,
            fichier_source STRING, date_ingestion STRING, annee INT)
        USING iceberg
        PARTITIONED BY (annee)""")


def charger(date_execution):
    spark = creer_session()
    creer_table(spark)
    chemin = f"hdfs://namenode:8020/datalake/bronze/era5/date={date_execution}/*.json"
    brut = spark.read.option("multiLine", True).json(chemin)

    zip_cols = F.arrays_zip(F.col("hourly.time"), *[F.col(f"hourly.{v}") for v in VARS])
    nom = F.expr("url_decode(_metadata.file_name)")
    df = (brut.select(F.col("latitude"), F.col("longitude"),
                      nom.alias("fichier_source"), F.explode(zip_cols).alias("r"))
          .select(
              F.regexp_extract("fichier_source", r"^(.+)_\d{4}\.json$", 1).alias("d"),
              "latitude", "longitude",
              F.col("r.time").alias("heure_iso"),
              *[F.col(f"r.{v}").cast("double").alias(v) for v in VARS],
              "fichier_source")
          .withColumn("departement", F.regexp_replace("d", "_", " "))
          .withColumn("date_ingestion", F.lit(date_execution))
          .withColumn("annee", F.substring("heure_iso", 1, 4).cast("int"))
          .drop("d"))
    df.createOrReplaceTempView("source_era5")

    spark.sql("""
        MERGE INTO lake.bronze.era5_horaire t
        USING source_era5 s
        ON t.departement = s.departement AND t.heure_iso = s.heure_iso AND t.annee = s.annee
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")
    n = spark.sql("SELECT COUNT(*) AS n FROM lake.bronze.era5_horaire").first()["n"]
    print(f"Table bronze.era5_horaire : {n} lignes apres chargement de date={date_execution}")
    spark.stop()


if __name__ == "__main__":
    charger(sys.argv[1])