"""Simulation de l'humidité du sol de 300 parcelles (données synthétiques).

L'humidité (m3/m3) baisse sans pluie, remonte avec la pluie prévue, reste bornée
par la capacité au champ (0,15). Le temps est accéléré pour que la démo soit visible.
"""
import random

CODES = {"Dakar": "DK", "Diourbel": "DB", "Fatick": "FK", "Kaffrine": "KA", "Kaolack": "KL",
         "Kédougou": "KE", "Kolda": "KD", "Louga": "LG", "Matam": "MT", "Saint-Louis": "SL",
         "Sédhiou": "SE", "Tambacounda": "TC", "Thiès": "TH", "Ziguinchor": "ZG"}

CAPACITE_CHAMP = 0.15
MINIMUM = 0.04
EVAPO_MM_JOUR = 5.0
PROFONDEUR_MM = 200.0


class Parcelle:
    def __init__(self, numero, region, alea):
        self.id = "P%03d" % numero
        self.region = region
        self.code_region = CODES[region]
        self.humidite = alea.uniform(0.09, 0.15)
        self.vitesse = alea.uniform(0.7, 1.3)  # sols plus ou moins drainants


def creer_parcelles(nombre=300, graine=42):
    alea = random.Random(graine)
    regions = sorted(CODES)
    return [Parcelle(i + 1, regions[i % len(regions)], alea) for i in range(nombre)]


def avancer(parcelle, secondes, pluie_mm_h, acceleration, irrigation, alea):
    """Fait évoluer la parcelle de `secondes` réelles et renvoie la mesure bruitée."""
    jours = secondes * acceleration / 86400.0
    perte = EVAPO_MM_JOUR * parcelle.vitesse * jours / PROFONDEUR_MM
    apport = pluie_mm_h * 24 * jours / PROFONDEUR_MM
    h = parcelle.humidite - perte + apport
    # irrigation aléatoire : sans elle, toutes les parcelles sont en alerte en saison sèche
    if irrigation and h < 0.09 and alea.random() < 0.02:
        h = 0.14
    parcelle.humidite = min(max(h, MINIMUM), CAPACITE_CHAMP)
    mesure = parcelle.humidite + alea.gauss(0, 0.002)
    return round(min(max(mesure, 0.0), CAPACITE_CHAMP), 4)
