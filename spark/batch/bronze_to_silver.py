"""Job bronze -> silver : typage, contrôles qualité, quarantaine."""
from pyspark.sql import DataFrame, functions as F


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
    """Garde une seule ligne par couple (departement, heure_iso)."""
    return df.dropDuplicates(["departement", "heure_iso"])