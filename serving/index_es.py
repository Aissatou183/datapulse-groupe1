"""Étape 6 : création des index Elasticsearch (sans effet s'ils existent déjà)."""
import base64
import json
import os
import time
import urllib.error
import urllib.request

URL = os.getenv("ELASTICSEARCH_URL") or os.getenv("ES_URL", "http://elasticsearch:9200")
PREFIXE = os.getenv("ES_INDEX_PREFIX", "datapulse-")   # "g1-" sur la plateforme partagée


def nom_index(nom):
    return nom.replace("datapulse-", PREFIXE, 1)


def entetes():
    utilisateur = os.getenv("ES_USERNAME", "elastic")
    secret = os.getenv("ES_PASSWORD") or os.environ["ELASTIC_PASSWORD"]
    jeton = base64.b64encode((utilisateur + ":" + secret).encode()).decode()
    return {"Authorization": "Basic " + jeton, "Content-Type": "application/json"}

_K = {"type": "keyword"}
_D = {"type": "date"}
_N = {"type": "double"}
_I = {"type": "integer"}
_B = {"type": "boolean"}
_REGION = {"doc_id": _K, "code_region": _K, "region": _K}
_FENETRE = {"debut": _D, "fin": _D, "nb_mesures": _I}
# Indicateurs batch : un document par région et par période, publiés depuis les tables gold
_BATCH = {"doc_id": _K, "region": _K}

INDEX = {
    "datapulse-parcelles": dict(_REGION, id_parcelle=_K, humidite_moyenne=_N,
                                alerte_stress=_B, **_FENETRE),
    "datapulse-humidite-region": dict(_REGION, humidite_moyenne=_N, **_FENETRE),
    "datapulse-temperature-1h": dict(_REGION, temperature_max=_N, **_FENETRE),
    "datapulse-ecart-temperature": dict(_REGION, heure_prevue=_D, collecte=_D, temperature_prevue=_N,
                                        normale=_N, ecart=_N, nb_annees=_I),
    "datapulse-pluie-hivernage": dict(_REGION, date_comparaison=_D, collecte=_D, cumul_mm=_N,
                                      moyenne_mm=_N, ecart_mm=_N, ecart_pct=_N, situation=_K,
                                      nb_annees=_I, complet=_B),
    # Indicateur 1 : température moyenne par région et par mois, avec la normale historique
    "datapulse-batch-temperature-mensuelle": dict(_BATCH, annee=_I, mois=_I, periode=_D,
                                                  temp_moy=_N, normale=_N, ecart=_N,
                                                  nb_annees=_I),
    # Indicateur 2 : cumul de pluie de l'hivernage par région et par année
    "datapulse-batch-pluie-hivernage": dict(_BATCH, annee=_I, debut=_D, cumul_mm=_N,
                                            moyenne_mm=_N, ecart_mm=_N, ecart_pct=_N,
                                            nb_annees=_I),
    # Indicateur 3 : jours de forte chaleur par région et par décennie
    "datapulse-batch-forte-chaleur": dict(_BATCH, decennie=_I, debut=_D,
                                          jours_forte_chaleur=_I, jours_observes=_I,
                                          jours_par_an=_N),
}


def _requete(methode, chemin, corps=None):
    req = urllib.request.Request(
        URL + chemin, method=methode,
        data=json.dumps(corps).encode() if corps else None, headers=entetes())
    with urllib.request.urlopen(req, timeout=30) as r:
        return r.status


def creer_index(essais=60):
    for essai in range(essais):
        try:
            _requete("GET", "/_cluster/health")
            break
        except urllib.error.HTTPError as e:
            if e.code == 403:        # compte de groupe sans droit sur le cluster : le serveur répond
                break
            raise
        except (urllib.error.URLError, OSError):
            if essai == essais - 1:
                raise
            time.sleep(5)
    for nom, champs in INDEX.items():
        try:
            _requete("PUT", "/" + nom_index(nom), {
                "settings": {"number_of_shards": 1, "number_of_replicas": 0},
                "mappings": {"properties": champs}})
            print("Index créé : " + nom)
        except urllib.error.HTTPError as e:
            if b"resource_already_exists_exception" not in e.read():
                raise


if __name__ == "__main__":
    creer_index()
