"""Job Spark Structured Streaming (étapes 5 et 6).

Kafka -> Iceberg bronze (brut), silver (valide), gold (agrégats) et Elasticsearch.
Une seule application Spark héberge toutes les requêtes (spark.cores.max = 1).
"""
import csv
import os
import sys
import time
from contextlib import contextmanager

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.streaming import StreamingQueryListener

sys.path.insert(0, "/opt/serving")

import calculs
import transformations as T
from ecriture_es import ecrire
from index_es import creer_index

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:19092")
CHECKPOINTS = os.getenv("STREAMING_CHECKPOINT_DIR",
                        "hdfs://namenode:8020/checkpoints/streaming").rstrip("/") + "/"
CSV_DEPARTEMENTS = os.getenv("CSV_DEPARTEMENTS", "/opt/ref/departements.csv")
TOPIC_CAPTEURS = os.getenv("TOPIC_CAPTEURS") or os.getenv("KAFKA_TOPIC") or "capteurs-parcelles"
TOPIC_PREVISIONS = os.getenv("TOPIC_PREVISIONS") or os.getenv("KAFKA_TOPIC") or "previsions-meteo"
PREFIXE = os.getenv("ICEBERG_NAMESPACE_PREFIX", "")   # "g1_" sur la plateforme partagée


def table_lake(nom):
    """lake.bronze.x -> lake.<préfixe>bronze.x"""
    return nom.replace("lake.", "lake." + PREFIXE, 1)


ERA5 = table_lake("lake.bronze.era5_horaire")
# Elasticsearch (vue du tableau de bord) est écrit à chaque lot ; le gold Iceberg, moins urgent,
# n'est fusionné qu'à cette période (secondes) pour ne pas retarder la vue.
PERIODE_GOLD = int(os.getenv("PERIODE_GOLD", "300"))

_FEN = "debut TIMESTAMP, fin TIMESTAMP"
_REG = "code_region STRING, region STRING"
TABLES = {
    "lake.bronze.kafka_brut": (
        "topic STRING, partition INT, offset BIGINT, cle STRING, value STRING, horodatage_kafka TIMESTAMP",
        "topic, days(horodatage_kafka)"),
    "lake.silver.capteurs": (T.SCHEMA_CAPTEUR, "days(horodatage)"),
    "lake.silver.previsions": (T.SCHEMA_PREVISION, "days(collecte)"),
    "lake.gold.humidite_parcelle_15min": (
        _FEN + ", id_parcelle STRING, " + _REG + ", humidite_moyenne DOUBLE, nb_mesures BIGINT, "
        "alerte_stress BOOLEAN, doc_id STRING", "days(debut)"),
    "lake.gold.humidite_region_15min": (
        _FEN + ", " + _REG + ", humidite_moyenne DOUBLE, nb_mesures BIGINT, doc_id STRING", "days(debut)"),
    "lake.gold.temperature_max_1h": (
        _FEN + ", " + _REG + ", temperature_max DOUBLE, nb_mesures BIGINT, doc_id STRING", "days(debut)"),
    "lake.gold.ecart_temperature": (
        _REG + ", heure_prevue TIMESTAMP, collecte TIMESTAMP, temperature_prevue DOUBLE, "
        "normale DOUBLE, ecart DOUBLE, nb_annees INT, doc_id STRING", "days(heure_prevue)"),
    "lake.gold.pluie_hivernage": (
        _REG + ", date_comparaison DATE, collecte TIMESTAMP, cumul_mm DOUBLE, moyenne_mm DOUBLE, "
        "ecart_mm DOUBLE, ecart_pct DOUBLE, situation STRING, nb_annees INT, complet BOOLEAN, "
        "doc_id STRING", "years(date_comparaison)"),
}


def creer_tables(spark):
    for espace in ("bronze", "silver", "gold"):
        spark.sql("CREATE NAMESPACE IF NOT EXISTS lake." + PREFIXE + espace)
    for nom, (colonnes, partition) in TABLES.items():
        spark.sql("CREATE TABLE IF NOT EXISTS %s (%s) USING iceberg PARTITIONED BY (%s)"
                  % (table_lake(nom), colonnes, partition))


def fusionner(df, table, cles):
    """MERGE idempotent : un lot rejoué après une panne met à jour au lieu de dupliquer."""
    vue = "lot_" + table.replace(".", "_")
    df.createOrReplaceTempView(vue)
    condition = " AND ".join("t.%s = s.%s" % (c, c) for c in cles)
    df.sparkSession.sql(
        "MERGE INTO %s t USING %s s ON %s WHEN MATCHED THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *" % (table_lake(table), vue, condition))


@contextmanager
def mesure(requete, etape):
    """Écrit dans les logs la durée d'une étape (lignes MESURE, voir README)."""
    debut = time.time()
    yield
    print("MESURE requete=%s etape=%s duree_s=%.1f" % (requete, etape, time.time() - debut), flush=True)


class Ecoute(StreamingQueryListener):
    """Une ligne MESURE par lot : durée totale, à comparer au délai de 60 s du sujet."""

    def onQueryStarted(self, event):
        pass

    def onQueryProgress(self, event):
        p = event.progress
        duree = (p.durationMs or {}).get("triggerExecution", 0) / 1000.0
        print("MESURE requete=%s lot=%d lignes=%d duree_s=%.1f%s"
              % (p.name, p.batchId, p.numInputRows, duree, " DEPASSE" if duree > 30 else ""), flush=True)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        pass


class TamponGold:
    """Garde la dernière valeur de chaque fenêtre et la fusionne dans Iceberg à période fixe.

    La dernière mise à jour d'une fenêtre contient déjà le cumul complet : sauter les mises à jour
    intermédiaires ne perd rien. Limite : en cas d'arrêt brutal, les lignes du tampon (au plus
    PERIODE_GOLD secondes) ne sont pas dans Iceberg, mais elles sont déjà dans Elasticsearch.
    """

    def __init__(self, table, periode=None):
        self.table = table
        self.periode = PERIODE_GOLD if periode is None else periode
        self.lignes, self.dernier = {}, time.time()

    def ajouter(self, lot):
        for r in lot.collect():  # quelques centaines de lignes par lot
            self.lignes[r["doc_id"]] = r
        if time.time() - self.dernier >= self.periode:
            self.vider(lot.sparkSession)

    def vider(self, spark):
        if self.lignes:
            df = spark.createDataFrame(list(self.lignes.values()), TABLES[self.table][0])
            fusionner(df, self.table, ["doc_id", "debut"])
            self.lignes = {}
        self.dernier = time.time()


class References:
    """Normales ERA5 gardées en mémoire du driver, recalculées une fois par jour."""

    def __init__(self):
        self.normales, self.pluie, self.charge_le = {}, {}, None

    def actualiser(self, spark):
        if self.charge_le and time.time() - self.charge_le < 86400:
            return
        if not spark.catalog.tableExists(ERA5):
            print("Table ERA5 absente : indicateurs croisés en attente.")
            return
        with open(CSV_DEPARTEMENTS, encoding="utf-8") as f:
            lignes = [(l["departement"], l["region"]) for l in csv.DictReader(f)]
        regions = spark.createDataFrame(lignes, "departement STRING, region STRING")
        era5 = spark.table(ERA5).join(F.broadcast(regions), "departement")
        annee = time.gmtime().tm_year

        normales = (era5.where(F.col("annee") < annee)
                    .groupBy("region", F.substring("heure_iso", 6, 2).alias("mois"),
                             F.substring("heure_iso", 12, 2).alias("heure"))
                    .agg(F.avg("temperature_2m").alias("normale"),
                         F.countDistinct("annee").alias("n")).collect())
        pluies = (era5.where(F.substring("heure_iso", 6, 5).between(
                      calculs.DEBUT_HIVERNAGE, calculs.FIN_HIVERNAGE))
                  .groupBy("region", "annee", F.substring("heure_iso", 6, 5).alias("jour"))
                  .agg((F.sum("precipitation") / F.countDistinct("departement")).alias("mm")).collect())

        self.normales = {(r["region"], int(r["mois"]), int(r["heure"])): (r["normale"], r["n"])
                         for r in normales}
        self.pluie = {}
        for r in pluies:
            if r["mm"] is not None:
                self.pluie.setdefault(r["region"], {}).setdefault(r["annee"], {})[r["jour"]] = r["mm"]
        if self.normales:
            self.charge_le = time.time()
        print("Références ERA5 chargées : %d normales" % len(self.normales))


references = References()


tampons = {"lake.gold.humidite_parcelle_15min": TamponGold("lake.gold.humidite_parcelle_15min"),
           "lake.gold.humidite_region_15min": TamponGold("lake.gold.humidite_region_15min"),
           "lake.gold.temperature_max_1h": TamponGold("lake.gold.temperature_max_1h")}


def _traiter(lot, requete, index, table):
    lot.persist()
    with mesure(requete, "elasticsearch"):   # d'abord Elasticsearch : c'est ce que lit Grafana
        ecrire(lot, index)
    with mesure(requete, "gold_iceberg"):
        tampons[table].ajouter(lot)
    lot.unpersist()


def traiter_parcelles(lot, _):
    _traiter(lot, "parcelles", "datapulse-parcelles", "lake.gold.humidite_parcelle_15min")


def traiter_humidite_region(lot, _):
    _traiter(lot, "humidite_region", "datapulse-humidite-region", "lake.gold.humidite_region_15min")


def traiter_temperature(lot, _):
    _traiter(lot, "temperature_1h", "datapulse-temperature-1h", "lake.gold.temperature_max_1h")


def traiter_croises(lot, _):
    """Silver des prévisions puis indicateurs 7 et 8."""
    spark = lot.sparkSession
    lot = lot.dropDuplicates(["code_region", "collecte"]).persist()
    lignes = sorted(lot.collect(), key=lambda r: r["collecte"])
    if not lignes:
        lot.unpersist()
        return
    fusionner(lot, "lake.silver.previsions", ["code_region", "collecte"])
    references.actualiser(spark)

    # une seule ligne par clé (la plus récente), sinon le MERGE échoue
    ecarts, pluies = {}, {}
    # collecte et heure_prevue sont des datetime locaux du driver (TZ=UTC dans compose)
    for r in lignes:
        region, heure = r["region"], r["heure_prevue"]
        normale, n = references.normales.get((region, heure.month, heure.hour), (None, 0))
        if normale is not None:
            cle = "%s|%s" % (r["code_region"], heure.strftime("%Y-%m-%dT%H"))
            ecarts[cle] = (r["code_region"], region, heure, r["collecte"], r["temperature_prevue"],
                           round(normale, 2),
                           calculs.ecart_temperature(r["temperature_prevue"], normale), n, cle)
        jour = r["collecte"].date()
        c = calculs.comparer_pluie(references.pluie.get(region, {}), jour.year,
                                   r["pluie_passee"] or {}, jour)
        if c:
            cle = "%s|%s" % (r["code_region"], c["date_comparaison"].isoformat())
            pluies[cle] = (r["code_region"], region, c["date_comparaison"], r["collecte"],
                           c["cumul_mm"], c["moyenne_mm"], c["ecart_mm"], c["ecart_pct"],
                           c["situation"], c["nb_annees"], c["complet"], cle)

    for valeurs, table, index in (
            (ecarts, "lake.gold.ecart_temperature", "datapulse-ecart-temperature"),
            (pluies, "lake.gold.pluie_hivernage", "datapulse-pluie-hivernage")):
        if valeurs:
            df = spark.createDataFrame(list(valeurs.values()), TABLES[table][0])
            ecrire(df, index)
            fusionner(df, table, ["doc_id"])
    lot.unpersist()


def source(spark, topics):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA)
            .option("subscribe", topics)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false")        # rétention Kafka de 24 h
            .option("maxOffsetsPerTrigger", 20000)
            .load())


def ajouter(df, nom, table):
    """Écriture Iceberg native (exactement une fois grâce au checkpoint)."""
    return (df.writeStream.queryName(nom).format("iceberg").outputMode("append")
            .option("fanout-enabled", "true")
            .option("checkpointLocation", CHECKPOINTS + nom)
            .trigger(processingTime="2 minutes").toTable(table_lake(table)))


def agreger(df, nom, fonction):
    return (df.writeStream.queryName(nom).outputMode("update").foreachBatch(fonction)
            .option("checkpointLocation", CHECKPOINTS + nom)
            .trigger(processingTime="30 seconds").start())


def superviser(demarreurs, pause=10, fenetre=600, maximum=5):
    """Relance seule la requête arrêtée, sans redémarrer les autres.

    Contournement du bug SPARK-55271 (Spark 4.1.1) : quand un lot inachevé est rejoué depuis
    le checkpoint, KafkaMicroBatchStream.metrics() lève une NullPointerException. Arrêter tout
    le job interrompait les autres requêtes en plein lot et entretenait une boucle de pannes.
    Au-delà de `maximum` échecs d'une requête en `fenetre` secondes, le job s'arrête.
    """
    requetes = {nom: demarrer() for nom, demarrer in demarreurs.items()}
    echecs = {nom: [] for nom in demarreurs}
    while True:
        time.sleep(pause)
        for nom, requete in list(requetes.items()):
            if requete.isActive:
                continue
            erreur = requete.exception()
            maintenant = time.time()
            echecs[nom] = [t for t in echecs[nom] if maintenant - t < fenetre] + [maintenant]
            if len(echecs[nom]) > maximum:
                raise RuntimeError("Requête %s : trop d'échecs, arrêt du job. %s" % (nom, erreur))
            print("RELANCE requete=%s echec=%d cause=%s"
                  % (nom, len(echecs[nom]), str(erreur).split("\n")[0][:300]), flush=True)
            requetes[nom] = demarreurs[nom]()


def main():
    spark = (SparkSession.builder.appName("datapulse_streaming").config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "3").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(Ecoute())
    creer_index()
    creer_tables(spark)

    brut = source(spark, ",".join(sorted({TOPIC_CAPTEURS, TOPIC_PREVISIONS}))).select(
        "topic", "partition", "offset", F.col("key").cast("string").alias("cle"),
        F.col("value").cast("string").alias("value"), F.col("timestamp").alias("horodatage_kafka"))
    capteurs = T.lire_capteurs(source(spark, TOPIC_CAPTEURS))
    previsions = T.lire_previsions(source(spark, TOPIC_PREVISIONS))

    superviser({
        "bronze": lambda: ajouter(brut, "bronze", "lake.bronze.kafka_brut"),
        "silver_capteurs": lambda: ajouter(capteurs, "silver_capteurs", "lake.silver.capteurs"),
        "parcelles": lambda: agreger(T.humidite_parcelle(capteurs), "parcelles", traiter_parcelles),
        "humidite_region": lambda: agreger(
            T.humidite_region(capteurs), "humidite_region", traiter_humidite_region),
        "temperature_1h": lambda: agreger(
            T.temperature_max(previsions), "temperature_1h", traiter_temperature),
        "croises": lambda: (previsions.writeStream.queryName("croises").foreachBatch(traiter_croises)
                            .option("checkpointLocation", CHECKPOINTS + "croises")
                            .trigger(processingTime="30 seconds").start()),
    })


if __name__ == "__main__":
    main()
