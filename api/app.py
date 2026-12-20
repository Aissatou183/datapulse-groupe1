"""API REST DataPulse (bonus) : expose 3 indicateurs lus dans Elasticsearch, avec /api/health.

Routes :
  GET /api/health                           etat de l'API et d'Elasticsearch (200 ou 503)
  GET /api/indicateurs/temperature-prevue   indicateur 4 : temperature prevue maximale par region (fenetre de 1 h)
  GET /api/indicateurs/parcelles-en-alerte  indicateur 6 : parcelles en stress hydrique (fenetre de 15 min la plus recente)
  GET /api/indicateurs/pluie-hivernage      indicateur 8 : pluie de l'hivernage comparee a la moyenne historique
"""
import os

import requests
from flask import Flask, jsonify

ES_URL = os.environ.get("ES_URL", "http://elasticsearch:9200")
ES_AUTH = ("elastic", os.environ.get("ELASTIC_PASSWORD", ""))
DELAI_S = 5
MAX_PARCELLES = 20

app = Flask(__name__)


def es(methode, chemin, corps=None):
    """Appelle Elasticsearch et renvoie la reponse JSON (leve une exception en cas d'erreur)."""
    reponse = requests.request(methode, ES_URL + chemin, json=corps, auth=ES_AUTH, timeout=DELAI_S)
    reponse.raise_for_status()
    return reponse.json()


def derniere_valeur_par_region(index, champ_temps, champs):
    """Dernier document de chaque region (tri sur le champ de temps)."""
    corps = {"size": 0, "aggs": {"regions": {
        "terms": {"field": "region", "size": 50},
        "aggs": {"derniere": {"top_hits": {"size": 1, "sort": [{champ_temps: "desc"}],
                                           "_source": champs}}}}}}
    resultat = es("POST", f"/{index}/_search", corps)
    lignes = [b["derniere"]["hits"]["hits"][0]["_source"]
              for b in resultat["aggregations"]["regions"]["buckets"]]
    return sorted(lignes, key=lambda ligne: ligne["region"])


@app.errorhandler(requests.RequestException)
def elasticsearch_indisponible(_erreur):
    return jsonify(erreur="Elasticsearch indisponible"), 503


@app.get("/api/health")
def health():
    try:
        statut = es("GET", "/_cluster/health")["status"]
    except requests.RequestException:
        return jsonify(api="ok", elasticsearch="indisponible"), 503
    return jsonify(api="ok", elasticsearch=statut)


@app.get("/api/indicateurs/temperature-prevue")
def temperature_prevue():
    lignes = derniere_valeur_par_region(
        "datapulse-temperature-1h", "debut", ["region", "debut", "fin", "temperature_max"])
    return jsonify(indicateur="temperature_prevue_max_par_region", unite="degres Celsius", regions=lignes)


@app.get("/api/indicateurs/parcelles-en-alerte")
def parcelles_en_alerte():
    dernier = es("POST", "/datapulse-parcelles/_search",
                 {"size": 1, "sort": [{"debut": "desc"}], "_source": ["debut", "fin"]})
    hits = dernier["hits"]["hits"]
    if not hits:
        return jsonify(indicateur="parcelles_en_alerte_de_stress_hydrique", fenetre=None,
                       nb_parcelles_en_alerte=0, parcelles=[])
    fenetre = hits[0]["_source"]
    corps = {"size": MAX_PARCELLES, "track_total_hits": True,
             "query": {"bool": {"filter": [{"term": {"debut": fenetre["debut"]}},
                                           {"term": {"alerte_stress": True}}]}},
             "sort": [{"humidite_moyenne": "asc"}],
             "_source": ["id_parcelle", "region", "humidite_moyenne"]}
    resultat = es("POST", "/datapulse-parcelles/_search", corps)
    return jsonify(indicateur="parcelles_en_alerte_de_stress_hydrique", seuil="humidite moyenne < 0,11 m3/m3",
                   fenetre=fenetre, nb_parcelles_en_alerte=resultat["hits"]["total"]["value"],
                   parcelles=[h["_source"] for h in resultat["hits"]["hits"]])


@app.get("/api/indicateurs/pluie-hivernage")
def pluie_hivernage():
    lignes = derniere_valeur_par_region(
        "datapulse-pluie-hivernage", "collecte",
        ["region", "date_comparaison", "cumul_mm", "moyenne_mm", "ecart_pct", "situation", "nb_annees"])
    return jsonify(indicateur="pluie_hivernage_en_cours_vs_moyenne_historique", regions=lignes)
