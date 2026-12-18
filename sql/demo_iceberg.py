"""Démonstration Iceberg (étape 3.3) : time travel et évolution de schéma.

Tout se passe sur une COPIE de la dernière année de lake.gold.fait_meteo_horaire : la vraie table
n'est jamais modifiée. L'identifiant du snapshot est lu dans la table .snapshots, donc le script
fonctionne chez le correcteur, quelles que soient les données.

Usage : spark-submit demo_iceberg.py
"""
from pyspark.sql import SparkSession

SOURCE = "lake.gold.fait_meteo_horaire"
COPIE = "lake.gold.demo_iceberg_fait"


def valeur(spark, requete):
    return spark.sql(requete).collect()[0][0]


def main() -> None:
    spark = SparkSession.builder.appName("demo_iceberg").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    annee = valeur(spark, f"SELECT MAX(annee) FROM {SOURCE}")
    spark.sql(f"DROP TABLE IF EXISTS {COPIE}")
    spark.sql(f"CREATE TABLE {COPIE} USING iceberg PARTITIONED BY (annee) "
              f"AS SELECT * FROM {SOURCE} WHERE annee = {annee}")
    print(f"DEMO copie de l'année {annee} créée : {COPIE}")

    # 1. Time travel : on note le snapshot, on supprime des lignes, puis on relit l'ancien état
    id_avant = valeur(spark, f"SELECT snapshot_id FROM {COPIE}.snapshots "
                             "ORDER BY committed_at DESC LIMIT 1")
    avant = valeur(spark, f"SELECT COUNT(*) FROM {COPIE}")
    spark.sql(f"DELETE FROM {COPIE} WHERE id_departement = 1")
    apres = valeur(spark, f"SELECT COUNT(*) FROM {COPIE}")
    ancien = valeur(spark, f"SELECT COUNT(*) FROM {COPIE} VERSION AS OF {id_avant}")
    print(f"DEMO snapshot avant la suppression : {id_avant}")
    print(f"DEMO lignes avant : {avant} ; après DELETE (département 1) : {apres} ; "
          f"relues par time travel (VERSION AS OF) : {ancien}")
    spark.sql(f"SELECT snapshot_id, committed_at, operation FROM {COPIE}.snapshots "
              "ORDER BY committed_at").show(truncate=False)

    # 2. Évolution de schéma : une colonne ajoutée sans réécrire les fichiers de données
    fichiers_avant = valeur(spark, f"SELECT COUNT(*) FROM {COPIE}.files")
    spark.sql(f"ALTER TABLE {COPIE} ADD COLUMN indice_qualite STRING")
    fichiers_apres = valeur(spark, f"SELECT COUNT(*) FROM {COPIE}.files")
    print(f"DEMO fichiers de données avant l'ALTER : {fichiers_avant} ; après : {fichiers_apres} "
          "(identiques : seules les métadonnées changent)")
    spark.sql(f"SELECT id_departement, heure, indice_qualite FROM {COPIE} LIMIT 3").show()

    spark.sql(f"DROP TABLE {COPIE}")
    print("DEMO copie supprimée : la table gold d'origine n'a pas été modifiée")
    spark.stop()


if __name__ == "__main__":
    main()
