"""Detecte les departements qui partagent la meme maille ERA5 (series identiques).

La temperature d'Open-Meteo est ajustee a l'altitude de chaque point : deux departements d'une
meme maille peuvent donc avoir des temperatures differentes. L'humidite relative
suit la temperature ajustee et differe un peu aussi. La pluie et l'humidite du sol ne sont
pas ajustees : une serie identique sur ces deux variables prouve la meme maille.

Usage (depuis la racine du depot) :
    docker compose exec airflow python /opt/airflow/ingestion/era5/verifier_mailles.py
"""
from charger_bronze import creer_session

TABLE = "lake.bronze.era5_horaire"

spark = creer_session()
spark.sparkContext.setLogLevel("ERROR")

print("1. Dakar contre Pikine, heure par heure (identiques = meme maille) :")
spark.sql(f"""
    SELECT COUNT(*) AS heures,
           SUM(CASE WHEN a.precipitation = b.precipitation THEN 1 ELSE 0 END) AS pluie_identique,
           SUM(CASE WHEN a.soil_moisture_0_to_7cm = b.soil_moisture_0_to_7cm THEN 1 ELSE 0 END) AS sol_identique,
           SUM(CASE WHEN a.relative_humidity_2m = b.relative_humidity_2m THEN 1 ELSE 0 END) AS humidite_identique,
           SUM(CASE WHEN a.temperature_2m = b.temperature_2m THEN 1 ELSE 0 END) AS temperature_identique
    FROM {TABLE} a JOIN {TABLE} b ON a.heure_iso = b.heure_iso
    WHERE a.departement = 'Dakar' AND b.departement = 'Pikine'
""").show(truncate=False)

print("2. Empreinte par departement (pluie + humidite du sol) : meme empreinte = meme maille.")
empreintes = spark.sql(f"""
    WITH par_dep AS (
        SELECT departement,
               ROUND(SUM(precipitation), 3) AS somme_pluie,
               ROUND(SUM(soil_moisture_0_to_7cm), 4) AS somme_sol,
               COUNT(*) AS heures
        FROM {TABLE} GROUP BY departement)
    SELECT somme_pluie, somme_sol, heures,
           COUNT(*) AS nb_departements,
           CONCAT_WS(', ', SORT_ARRAY(COLLECT_LIST(departement))) AS departements
    FROM par_dep
    GROUP BY somme_pluie, somme_sol, heures
    HAVING COUNT(*) > 1
    ORDER BY nb_departements DESC""")
groupes = empreintes.collect()
total = spark.sql(f"SELECT COUNT(DISTINCT departement) AS n FROM {TABLE}").first()["n"]
if not groupes:
    print(f"Aucun groupe : les {total} departements ont des series distinctes.")
else:
    print(f"{len(groupes)} groupe(s) de departements a series identiques (sur {total} departements) :")
    for g in groupes:
        print(f"  {g['nb_departements']} departements : {g['departements']}")
    mailles = total - sum(g["nb_departements"] - 1 for g in groupes)
    print(f"=> {mailles} mailles distinctes pour {total} departements.")
spark.stop()
