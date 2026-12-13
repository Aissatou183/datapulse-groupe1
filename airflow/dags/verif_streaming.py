"""Verifie que le streaming alimente Elasticsearch avec des donnees recentes (etape 7).

Python pur, sans Airflow : testable par pytest.
"""
import base64
import json
import os
import urllib.request
from datetime import datetime, timezone

URL = "http://elasticsearch:9200"

# index : (champ de temps, age maximal en minutes)
ATTENDUS = {
    "datapulse-humidite-region": ("debut", 30),    # fenetres de 15 min
    "datapulse-parcelles": ("debut", 30),          # fenetres de 15 min
    "datapulse-temperature-1h": ("debut", 90),     # fenetres de 1 h
    "datapulse-ecart-temperature": ("collecte", 45),  # prevision toutes les 15 min
    "datapulse-pluie-hivernage": ("collecte", 45),
}


def index_a_verifier(maintenant):
    """Avant le 1er juin, l'indicateur de pluie de l'hivernage n'est pas recalcule."""
    attendus = dict(ATTENDUS)
    if maintenant.month < 6:
        del attendus["datapulse-pluie-hivernage"]
    return attendus


def dernier_horodatage(index, champ):
    """Date la plus recente de l'index (millisecondes depuis 1970), None s'il est vide."""
    jeton = base64.b64encode(("elastic:" + os.environ["ELASTIC_PASSWORD"]).encode()).decode()
    corps = {"size": 0, "aggs": {"dernier": {"max": {"field": champ}}}}
    requete = urllib.request.Request(
        "%s/%s/_search" % (URL, index), data=json.dumps(corps).encode(),
        headers={"Authorization": "Basic " + jeton, "Content-Type": "application/json"})
    with urllib.request.urlopen(requete, timeout=30) as reponse:
        return json.load(reponse)["aggregations"]["dernier"]["value"]


def verifier(maintenant=None, lire=dernier_horodatage):
    """Affiche l'age de chaque index ; leve RuntimeError si l'un est vide, perime ou illisible."""
    maintenant = maintenant or datetime.now(timezone.utc)
    problemes = []
    for index, (champ, maximum) in index_a_verifier(maintenant).items():
        try:
            valeur = lire(index, champ)
        except OSError as e:  # Elasticsearch arrete, index absent, mot de passe refuse
            problemes.append("%s illisible (%s)" % (index, e))
            continue
        if valeur is None:
            problemes.append("%s vide" % index)
            continue
        age = (maintenant.timestamp() - valeur / 1000) / 60
        etat = "OK" if age <= maximum else "PERIME"
        print("[%s] %s : %.0f min (maximum %d)" % (etat, index, age, maximum))
        if age > maximum:
            problemes.append("%s perime (%.0f min)" % (index, age))
    if problemes:
        raise RuntimeError("Streaming : " + " ; ".join(problemes))
