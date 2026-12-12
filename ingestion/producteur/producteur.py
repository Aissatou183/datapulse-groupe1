"""Producteur Kafka (étape 2) : capteurs simulés (15 msg/s) et prévisions (toutes les 15 min)."""
import json
import os
import random
import signal
import threading
import time
from datetime import datetime, timezone

from confluent_kafka import Producer

import previsions
import simulation

SERVEURS = os.getenv("KAFKA_SERVEURS", "kafka:19092")
NB_PARCELLES = int(os.getenv("NB_PARCELLES", "300"))
PERIODE_CAPTEUR = 20          # secondes entre deux mesures d'une parcelle
PERIODE_PREVISION = 900
ACCELERATION = float(os.getenv("ACCELERATION", "24"))  # 1 h réelle = 1 jour simulé
IRRIGATION = os.getenv("IRRIGATION", "1") == "1"
DEPARTEMENTS = os.getenv("CSV_DEPARTEMENTS", "/opt/ref/departements.csv")

pluie_par_region = {}         # mm/h, mis à jour par les prévisions, lu par les capteurs
arret = threading.Event()


def erreur_livraison(erreur, message):
    if erreur is not None:
        print("Échec d'envoi vers %s : %s" % (message.topic(), erreur), flush=True)


def envoyer(producteur, topic, cle, valeur):
    producteur.produce(topic, key=cle, value=json.dumps(valeur, ensure_ascii=False).encode("utf-8"),
                       on_delivery=erreur_livraison)
    producteur.poll(0)


def boucle_previsions(producteur):
    departements = previsions.lire_departements(DEPARTEMENTS)
    while not arret.is_set():
        attente = PERIODE_PREVISION
        try:
            messages = previsions.messages_par_region(departements, previsions.appeler_api(departements))
            for m in messages:
                pluie_par_region[m["region"]] = m["precipitation_mm"] or 0.0
                envoyer(producteur, "previsions-meteo", m["code_region"], m)
            print("Prévisions envoyées : %d régions" % len(messages), flush=True)
        except Exception as e:  # réseau, quota, réponse inattendue : on réessaie
            print("Prévisions indisponibles : %s" % e, flush=True)
            attente = 120
        arret.wait(attente)


def boucle_capteurs(producteur):
    parcelles = simulation.creer_parcelles(NB_PARCELLES)
    alea = random.Random()
    par_seconde = max(1, NB_PARCELLES // PERIODE_CAPTEUR)
    position, envoyes, prochain = 0, 0, time.monotonic()
    while not arret.is_set():
        for _ in range(par_seconde):
            p = parcelles[position % len(parcelles)]
            position += 1
            humidite = simulation.avancer(p, PERIODE_CAPTEUR, pluie_par_region.get(p.region, 0.0),
                                          ACCELERATION, IRRIGATION, alea)
            envoyer(producteur, "capteurs-parcelles", p.id, {
                "id_parcelle": p.id, "code_region": p.code_region, "region": p.region,
                "horodatage": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                "humidite_sol": humidite})
            envoyes += 1
        if envoyes % (par_seconde * 60) == 0:
            print("Capteurs : %d messages envoyés" % envoyes, flush=True)
        prochain += 1
        arret.wait(max(0.0, prochain - time.monotonic()))


def main():
    producteur = Producer({"bootstrap.servers": SERVEURS, "enable.idempotence": True,
                           "linger.ms": 100})
    for s in (signal.SIGINT, signal.SIGTERM):
        signal.signal(s, lambda *_: arret.set())
    threading.Thread(target=boucle_previsions, args=(producteur,), daemon=True).start()
    boucle_capteurs(producteur)
    producteur.flush(10)


if __name__ == "__main__":
    main()
