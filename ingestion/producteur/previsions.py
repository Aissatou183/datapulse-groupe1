"""Prévisions Open-Meteo : un appel pour les 46 départements, un message par région.

La valeur d'une région est la moyenne de ses départements (même règle que pour ERA5).
"""
import csv
import json
import urllib.parse
import urllib.request
from datetime import datetime, timezone

from simulation import CODES

API = "https://api.open-meteo.com/v1/forecast"


def lire_departements(chemin):
    with open(chemin, encoding="utf-8") as f:
        return list(csv.DictReader(f))


def appeler_api(departements):
    params = {
        "latitude": ",".join(d["latitude"] for d in departements),
        "longitude": ",".join(d["longitude"] for d in departements),
        "hourly": "temperature_2m,precipitation",
        "daily": "precipitation_sum",
        "past_days": 7, "forecast_days": 2, "timezone": "GMT"}
    with urllib.request.urlopen(API + "?" + urllib.parse.urlencode(params), timeout=60) as r:
        return json.load(r)


def _moyenne(valeurs):
    valeurs = [v for v in valeurs if v is not None]
    return round(sum(valeurs) / len(valeurs), 2) if valeurs else None


def messages_par_region(departements, reponses, maintenant=None):
    """`reponses` est dans le même ordre que `departements`."""
    maintenant = maintenant or datetime.now(timezone.utc)
    heure = maintenant.strftime("%Y-%m-%dT%H:00")
    aujourd_hui = maintenant.strftime("%Y-%m-%d")
    par_region = {}
    for d, rep in zip(departements, reponses):
        par_region.setdefault(d["region"], []).append(rep)

    messages = []
    for region, reps in sorted(par_region.items()):
        temperatures, pluies, passe = [], [], {}
        for rep in reps:
            h = rep["hourly"]
            i = h["time"].index(heure)
            temperatures.append(h["temperature_2m"][i])
            pluies.append(h["precipitation"][i])
            for jour, mm in zip(rep["daily"]["time"], rep["daily"]["precipitation_sum"]):
                if jour < aujourd_hui:
                    passe.setdefault(jour, []).append(mm)
        pluie_passee = {j: _moyenne(v) for j, v in passe.items()}
        messages.append({
            "code_region": CODES[region], "region": region,
            "collecte": maintenant.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "heure_prevue": heure + ":00Z",
            "temperature_prevue": _moyenne(temperatures),
            "precipitation_mm": _moyenne(pluies),
            "pluie_passee": {j: v for j, v in pluie_passee.items() if v is not None}})
    return messages
