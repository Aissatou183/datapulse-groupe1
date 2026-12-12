"""Transformations Spark (DataFrame -> DataFrame), sans entrée ni sortie."""
from pyspark.sql import functions as F

SEUIL_STRESS = 0.11  # m3/m3, voir la fiche de cadrage (FAO-56)

SCHEMA_CAPTEUR = ("id_parcelle STRING, code_region STRING, region STRING, "
                  "horodatage TIMESTAMP, humidite_sol DOUBLE")
SCHEMA_PREVISION = ("code_region STRING, region STRING, collecte TIMESTAMP, heure_prevue TIMESTAMP, "
                    "temperature_prevue DOUBLE, precipitation_mm DOUBLE, "
                    "pluie_passee MAP<STRING, DOUBLE>")


def _lire_json(kafka_df, schema):
    return (kafka_df.select(F.from_json(F.col("value").cast("string"), schema).alias("m"))
            .select("m.*"))


def lire_capteurs(kafka_df):
    """Messages valides uniquement ; le brut complet reste en bronze."""
    return _lire_json(kafka_df, SCHEMA_CAPTEUR).where(
        "id_parcelle IS NOT NULL AND region IS NOT NULL AND horodatage IS NOT NULL "
        "AND humidite_sol BETWEEN 0 AND 0.6")


def lire_previsions(kafka_df):
    return _lire_json(kafka_df, SCHEMA_PREVISION).where(
        "region IS NOT NULL AND collecte IS NOT NULL AND heure_prevue IS NOT NULL "
        "AND temperature_prevue BETWEEN -10 AND 60")


def _fenetre(df, colonne, duree, retard, cles, *agregats):
    return (df.withWatermark(colonne, retard)
            .groupBy(F.window(colonne, duree).alias("f"), *cles)
            .agg(*agregats)
            .select(F.col("f.start").alias("debut"), F.col("f.end").alias("fin"), "*")
            .drop("f"))


def _identifiant(cle):
    return F.concat_ws("|", F.col(cle), F.date_format("debut", "yyyy-MM-dd'T'HH:mm"))


def humidite_parcelle(capteurs):
    """Indicateur 6 : humidité moyenne sur 15 min et alerte de stress hydrique."""
    df = _fenetre(capteurs, "horodatage", "15 minutes", "2 minutes",
                  ["id_parcelle", "code_region", "region"],
                  F.avg("humidite_sol").alias("humidite_moyenne"),
                  F.count(F.lit(1)).alias("nb_mesures"))
    return (df.withColumn("alerte_stress", F.col("humidite_moyenne") < SEUIL_STRESS)
            .withColumn("doc_id", _identifiant("id_parcelle")))


def humidite_region(capteurs):
    """Indicateur 5 : humidité du sol moyenne par région, fenêtre de 15 min."""
    df = _fenetre(capteurs, "horodatage", "15 minutes", "2 minutes", ["code_region", "region"],
                  F.avg("humidite_sol").alias("humidite_moyenne"),
                  F.count(F.lit(1)).alias("nb_mesures"))
    return df.withColumn("doc_id", _identifiant("code_region"))


def temperature_max(previsions):
    """Indicateur 4 : température prévue maximale par région, fenêtre de 1 h."""
    df = _fenetre(previsions, "collecte", "1 hour", "30 minutes", ["code_region", "region"],
                  F.max("temperature_prevue").alias("temperature_max"),
                  F.count(F.lit(1)).alias("nb_mesures"))
    return df.withColumn("doc_id", _identifiant("code_region"))
