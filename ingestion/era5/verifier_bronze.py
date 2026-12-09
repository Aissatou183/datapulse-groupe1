"""Verifie le contenu de lake.bronze.era5_horaire apres un chargement."""
from charger_bronze import creer_session

spark = creer_session()
spark.sparkContext.setLogLevel("ERROR")
t = "lake.bronze.era5_horaire"

print("Lignes, departements, periode :")
spark.sql(f"SELECT COUNT(*) AS lignes, COUNT(DISTINCT departement) AS departements, "
          f"MIN(heure_iso) AS debut, MAX(heure_iso) AS fin FROM {t}").show(truncate=False)

print("Cles (departement, heure_iso) en double :")
spark.sql(f"SELECT COUNT(*) AS cles_en_double FROM "
          f"(SELECT departement, heure_iso FROM {t} GROUP BY 1, 2 HAVING COUNT(*) > 1)").show()

print("Valeurs nulles :")
spark.sql(f"SELECT SUM(CASE WHEN temperature_2m IS NULL THEN 1 ELSE 0 END) AS temp_nulles, "
          f"SUM(CASE WHEN precipitation IS NULL THEN 1 ELSE 0 END) AS pluie_nulles, "
          f"SUM(CASE WHEN soil_moisture_0_to_7cm IS NULL THEN 1 ELSE 0 END) AS sol_nulles FROM {t}").show()

print("Dakar contre Pikine (series identiques ?) :")
spark.sql(f"SELECT COUNT(*) AS heures, "
          f"SUM(CASE WHEN a.temperature_2m = b.temperature_2m THEN 1 ELSE 0 END) AS temp_identiques "
          f"FROM {t} a JOIN {t} b ON a.heure_iso = b.heure_iso "
          f"WHERE a.departement = 'Dakar' AND b.departement = 'Pikine'").show()
spark.stop()
