-- Requêtes analytiques sur la zone gold (schéma en étoile) : fait_meteo_horaire
-- et ses dimensions dim_temps, dim_departement, dim_region.
-- Une valeur régionale est la moyenne des points des départements de la région.

-- Q1 (indicateur 1) : température moyenne par région et par mois,
-- avec la normale historique (moyenne du même mois sur toutes les années) et l'écart.
WITH mensuel AS (
  SELECT r.nom_region, t.annee, t.mois, AVG(f.temperature_2m) AS temp_moy
  FROM lake.gold.fait_meteo_horaire f
  JOIN lake.gold.dim_departement d ON f.id_departement = d.id_departement
  JOIN lake.gold.dim_region r ON d.id_region = r.id_region
  JOIN lake.gold.dim_temps t ON f.heure = t.heure
  GROUP BY r.nom_region, t.annee, t.mois)
SELECT nom_region, annee, mois,
       ROUND(temp_moy, 2) AS temp_moy,
       ROUND(AVG(temp_moy) OVER (PARTITION BY nom_region, mois), 2) AS normale,
       ROUND(temp_moy - AVG(temp_moy) OVER (PARTITION BY nom_region, mois), 2) AS ecart
FROM mensuel
ORDER BY nom_region, annee, mois;

-- Q2 (indicateur 2) : cumul de pluie de l'hivernage (juin à octobre) par région et par année.
-- On divise la somme par le nombre de départements pour obtenir la moyenne régionale.
SELECT r.nom_region, t.annee,
       ROUND(SUM(f.precipitation) / COUNT(DISTINCT d.id_departement), 1) AS cumul_pluie_mm
FROM lake.gold.fait_meteo_horaire f
JOIN lake.gold.dim_departement d ON f.id_departement = d.id_departement
JOIN lake.gold.dim_region r ON d.id_region = r.id_region
JOIN lake.gold.dim_temps t ON f.heure = t.heure
WHERE t.saison = 'hivernage'
GROUP BY r.nom_region, t.annee
ORDER BY r.nom_region, t.annee;

-- Q3 (indicateur 3) : jours de forte chaleur par région et par décennie.
-- Un jour est de forte chaleur si la température maximale de la région atteint 40 °C
-- (seuil choisi par le groupe).
WITH jour AS (
  SELECT r.nom_region, t.date AS jour_date, MAX(f.temperature_2m) AS tmax
  FROM lake.gold.fait_meteo_horaire f
  JOIN lake.gold.dim_departement d ON f.id_departement = d.id_departement
  JOIN lake.gold.dim_region r ON d.id_region = r.id_region
  JOIN lake.gold.dim_temps t ON f.heure = t.heure
  GROUP BY r.nom_region, t.date)
SELECT nom_region,
       FLOOR(YEAR(jour_date) / 10) * 10 AS decennie,
       SUM(CASE WHEN tmax >= 40 THEN 1 ELSE 0 END) AS jours_forte_chaleur,
       COUNT(*) AS jours_observes
FROM jour
GROUP BY nom_region, FLOOR(YEAR(jour_date) / 10) * 10
ORDER BY nom_region, decennie;

-- Q4 : classement des régions de la plus chaude à la moins chaude, pour chaque année
-- (fonction de fenêtre RANK).
WITH annuel AS (
  SELECT r.nom_region, t.annee, AVG(f.temperature_2m) AS temp_moy
  FROM lake.gold.fait_meteo_horaire f
  JOIN lake.gold.dim_departement d ON f.id_departement = d.id_departement
  JOIN lake.gold.dim_region r ON d.id_region = r.id_region
  JOIN lake.gold.dim_temps t ON f.heure = t.heure
  GROUP BY r.nom_region, t.annee)
SELECT annee, nom_region, ROUND(temp_moy, 2) AS temp_moy,
       RANK() OVER (PARTITION BY annee ORDER BY temp_moy DESC) AS rang
FROM annuel
ORDER BY annee, rang;

-- Q5 : part des heures où l'humidité du sol passe sous le seuil de stress hydrique
-- (0,11 m3/m3, calculé selon FAO-56 dans la fiche de cadrage), par région et par mois.
SELECT r.nom_region, t.mois,
       COUNT(*) AS heures,
       SUM(CASE WHEN f.soil_moisture_0_to_7cm < 0.11 THEN 1 ELSE 0 END) AS heures_sous_seuil,
       ROUND(100.0 * SUM(CASE WHEN f.soil_moisture_0_to_7cm < 0.11 THEN 1 ELSE 0 END) / COUNT(*), 1) AS pct_sous_seuil
FROM lake.gold.fait_meteo_horaire f
JOIN lake.gold.dim_departement d ON f.id_departement = d.id_departement
JOIN lake.gold.dim_region r ON d.id_region = r.id_region
JOIN lake.gold.dim_temps t ON f.heure = t.heure
GROUP BY r.nom_region, t.mois
ORDER BY r.nom_region, t.mois;