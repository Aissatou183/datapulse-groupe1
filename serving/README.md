# Elasticsearch : index, requêtes du tableau de bord et mapping

Les index sont créés au démarrage du job par `index_es.py` (1 shard, 0 réplique : un seul nœud).
Chaque document a un `doc_id` (identifiant Elasticsearch) : réécrire un lot remplace le document,
il n'y a donc jamais de doublon, même après une reprise.

## Quel index répond à quelle question

| Question métier | Indicateur | Index | Clé `doc_id` | Requête type (Grafana, source Elasticsearch, champ de temps indiqué) |
|---|---|---|---|---|
| 3. Quelles parcelles risquent un stress ? | 6 | `datapulse-parcelles` | parcelle + début de fenêtre | Temps `debut` ; filtre `alerte_stress:true` ; métrique *Unique count* de `id_parcelle` (nombre de parcelles en alerte) ou tableau trié par `humidite_moyenne` |
| 3 (contexte) | 5 | `datapulse-humidite-region` | région + début de fenêtre | Temps `debut` ; métrique *Average* de `humidite_moyenne`, regroupée par `region` |
| 1. Température prévue normale ? | 4 | `datapulse-temperature-1h` | région + début de fenêtre | Temps `debut` ; métrique *Max* de `temperature_max`, regroupée par `region` |
| 1. Température prévue normale ? | 7 | `datapulse-ecart-temperature` | région + heure prévue | Temps `heure_prevue` ; valeur `ecart` (écart à la normale), regroupée par `region` ; `normale` et `temperature_prevue` pour la comparaison |
| 2. Hivernage en avance ou en retard ? | 8 | `datapulse-pluie-hivernage` | région + date de comparaison | Temps `collecte` ; valeurs `cumul_mm`, `moyenne_mm`, `ecart_pct` ; le champ `situation` vaut `en_avance`, `normal` ou `en_retard` |

Les indicateurs 1 à 3 (batch) sont publiés par `publier_gold.py`, lancé par le DAG `g1_batch_quotidien`
après `indicateurs_batch` (une tâche par table) :

| Indicateur | Table gold | Index | Clé `doc_id` | Champ de temps |
|---|---|---|---|---|
| 1. Température mensuelle | `ind_temperature_mensuelle` | `datapulse-batch-temperature-mensuelle` | région + année + mois | `periode` |
| 2. Pluie de l'hivernage | `ind_pluie_hivernage` | `datapulse-batch-pluie-hivernage` | région + année | `debut` |
| 3. Jours de forte chaleur | `ind_forte_chaleur` | `datapulse-batch-forte-chaleur` | région + décennie | `debut` |

Sur la plateforme partagée, `datapulse-` devient `g1-` (par exemple `g1-batch-forte-chaleur`).

À savoir pour les panneaux :
- Une fenêtre de 15 min est **mise à jour à chaque lot** (toutes les 30 s) tant qu'elle est ouverte :
  `nb_mesures` augmente et la moyenne bouge. Pour « l'état actuel », prendre la fenêtre la plus
  récente (`debut` = dernière valeur), pas toutes les fenêtres.
- Les noms de panneaux exacts sont à aligner avec Ndeye Maty (Grafana).

## Pourquoi ce mapping

| Choix | Raison |
|---|---|
| `region`, `code_region`, `id_parcelle`, `situation`, `doc_id` en `keyword` | Servent à filtrer et regrouper, jamais à chercher dans du texte. Un `keyword` donne des agrégations exactes ; un champ `text` découperait « Saint-Louis » en deux mots. |
| `debut`, `fin`, `heure_prevue`, `collecte`, `date_comparaison` en `date` | Axe temporel de Grafana et filtres de période. |
| Mesures (`humidite_moyenne`, `temperature_max`, `ecart`, `cumul_mm`…) en `double` | Moyennes et sommes sans arrondi. Une humidité de 0,1099 doit rester sous le seuil de 0,11. |
| `alerte_stress`, `complet` en `boolean` | Filtres directs (`alerte_stress:true`). |
| `nb_mesures`, `nb_annees` en `integer` | Indiquent la fiabilité : fenêtre incomplète, ou référence calculée sur peu d'années d'historique. |
| Un index par indicateur | Chaque index a son champ de temps et sa clé ; pas de champs vides ni de confusion entre fenêtres de 15 min et de 1 h. |
| 1 shard, 0 réplique | Un seul nœud et 1,5 Go de mémoire : des réplicas resteraient non attribués (statut jaune) sans aucun gain. Les volumes (300 parcelles × 96 fenêtres par jour) sont faibles. |
| `doc_id` = identifiant métier + début de fenêtre | Mise à jour du même document à chaque lot : pas de doublon à la reprise. |

Le mapping n'est pas en mode strict : un champ ajouté plus tard serait indexé automatiquement
(type déduit). Pour un nouveau champ, mieux vaut le déclarer dans `index_es.py`.
