-- Démonstration de deux fonctions Iceberg sur lake.gold.fait_meteo_horaire (étape 3.3 du sujet)

-- 1. Liste des instantanés (un par écriture sur la table)
SELECT snapshot_id, committed_at, operation
FROM lake.gold.fait_meteo_horaire.snapshots;

-- 2. TIME TRAVEL : relire la table telle qu'elle était à un instant passé.
-- On supprime l'année 2026, puis on compare la version actuelle à l'ancienne.
DELETE FROM lake.gold.fait_meteo_horaire WHERE annee = 2026;
SELECT COUNT(*) FROM lake.gold.fait_meteo_horaire;                                   -- 404064
SELECT COUNT(*) FROM lake.gold.fait_meteo_horaire VERSION AS OF 8337772118448168290; -- 772800
-- Restauration : relancer silver_to_gold.py (idempotent, le MERGE réinsère 2026).

-- 3. ÉVOLUTION DE SCHÉMA : ajouter une colonne sans réécrire les données.
-- Seules les métadonnées changent : les 772800 lignes existantes ne sont pas touchées.
ALTER TABLE lake.gold.fait_meteo_horaire ADD COLUMN indice_qualite STRING;
SELECT id_departement, heure, indice_qualite FROM lake.gold.fait_meteo_horaire LIMIT 3;  -- NULL
-- Retour au schéma d'origine (la colonne n'est pas alimentée par le job).
ALTER TABLE lake.gold.fait_meteo_horaire DROP COLUMN indice_qualite;