"""Ingestion ERA5 (Open-Meteo) : téléchargement d'un (département, année) puis dépôt brut dans HDFS.

Adapté du script telecharger_era5.py du groupe. Différences : fonctions réutilisables
par Airflow (exceptions au lieu de sys.exit) et écriture dans HDFS via WebHDFS au lieu
du disque local. Les JSON sont déposés sans aucune transformation.
"""
import csv
import json
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

import requests

CSV_DEPARTEMENTS = Path(__file__).with_name("departements.csv")
API = "https://archive-api.open-meteo.com/v1/archive"
VARIABLES = ("temperature_2m,relative_humidity_2m,precipitation,"
             "soil_moisture_0_to_7cm,et0_fao_evapotranspiration")
FIN = "2026-11-30"          # dernière date de la série (comme dans le script d'origine)
WEBHDFS = "http://namenode:9870/webhdfs/v1"
HDFS_USER = "hadoop"
RACINE_BRONZE = "/datalake/bronze/era5"


class QuotaJournalier(Exception):
    """Quota Open-Meteo atteint : Airflow relancera la tâche plus tard."""


def lire_departements():
    with CSV_DEPARTEMENTS.open(encoding="utf-8") as f:
        lignes = list(csv.DictReader(f))
    manquants = [l["departement"] for l in lignes if not l["latitude"] or not l["longitude"]]
    if len(lignes) != 46 or manquants:
        raise ValueError(f"departements.csv incomplet ({len(lignes)} lignes, sans coordonnées : {manquants})")
    return lignes


def nom_fichier(departement, annee):
    return f"{departement.replace(' ', '_')}_{annee}.json"


def _appeler_api(params):
    url = API + "?" + urllib.parse.urlencode(params)
    for essai in range(6):
        try:
            with urllib.request.urlopen(url, timeout=60) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            message = e.read().decode(errors="replace")
            if e.code == 429 and "daily" in message.lower():
                raise QuotaJournalier(message)
            if e.code != 429 and e.code < 500:
                raise RuntimeError(f"Erreur API {e.code} : {message}")
            attente = 3600 if "hourly" in message.lower() else 60 * (essai + 1)
        except (urllib.error.URLError, TimeoutError):
            attente = 30 * (essai + 1)
        print(f"  nouvel essai dans {attente} s")
        time.sleep(attente)
    raise RuntimeError("Échec répété de l'API Open-Meteo")


def telecharger_json(ligne, annee):
    """Retourne le JSON brut (bytes) d'un département pour une année."""
    return _appeler_api({
        "latitude": ligne["latitude"], "longitude": ligne["longitude"],
        "start_date": f"{annee}-01-01", "end_date": min(f"{annee}-12-31", FIN),
        "hourly": VARIABLES, "models": "era5", "timezone": "GMT"})


# ---------- WebHDFS ----------
def _url(chemin, op, **extra):
    q = urllib.parse.urlencode({"op": op, "user.name": HDFS_USER, **extra})
    return f"{WEBHDFS}{urllib.parse.quote(chemin)}?{q}"


def hdfs_existe(chemin):
    r = requests.get(_url(chemin, "GETFILESTATUS"), timeout=30)
    return r.status_code == 200


def hdfs_ecrire(chemin, contenu):
    """Création en deux temps (le NameNode redirige vers le DataNode)."""
    r = requests.put(_url(chemin, "CREATE", overwrite="true"), allow_redirects=False, timeout=30)
    if r.status_code != 307:
        raise RuntimeError(f"WebHDFS CREATE {chemin} : {r.status_code} {r.text}")
    r2 = requests.put(r.headers["Location"], data=contenu, timeout=120)
    if r2.status_code != 201:
        raise RuntimeError(f"WebHDFS écriture {chemin} : {r2.status_code} {r2.text}")


def dossier_bronze(date_execution):
    return f"{RACINE_BRONZE}/date={date_execution}"


def deposer_annee(annee, date_execution):
    """Télécharge les 46 départements d'une année et les dépose dans HDFS.

    Idempotent : un fichier déjà présent dans date=<date_execution>/ est ignoré.
    """
    lignes = lire_departements()
    dossier = dossier_bronze(date_execution)
    nouveaux = 0
    for l in lignes:
        cible = f"{dossier}/{nom_fichier(l['departement'], annee)}"
        if hdfs_existe(cible):
            continue
        hdfs_ecrire(cible, telecharger_json(l, annee))
        nouveaux += 1
        print(cible)
        time.sleep(2)  # ménage le quota de l'API
    print(f"Année {annee} : {nouveaux} fichier(s) déposé(s), {len(lignes) - nouveaux} déjà présent(s).")
    return nouveaux
