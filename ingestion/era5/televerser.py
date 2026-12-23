"""Envoie dans HDFS des JSON ERA5 déjà téléchargés (évite de rejouer le quota de l'API).

Usage, dans un terminal JupyterHub :
    python ingestion/era5/televerser.py <dossier_local> <g1> <AAAA-MM-JJ>
Lancer ensuite le DAG g1_batch_quotidien avec {"depot": "AAAA-MM-JJ"}.
"""
import sys
from pathlib import Path

import telecharger


def televerser(dossier, groupe, date):
    telecharger.RACINE_BRONZE = f"/datalake/{groupe}/bronze/era5"
    telecharger.HDFS_USER = groupe
    fichiers = sorted(Path(dossier).rglob("*.json"))
    for numero, fichier in enumerate(fichiers, 1):
        cible = f"{telecharger.dossier_bronze(date)}/{fichier.name}"
        if not telecharger.hdfs_existe(cible):
            telecharger.hdfs_ecrire(cible, fichier.read_bytes())
        if numero % 100 == 0 or numero == len(fichiers):
            print(f"{numero}/{len(fichiers)} fichiers")


if __name__ == "__main__":
    if len(sys.argv) != 4:
        sys.exit(__doc__)
    televerser(*sys.argv[1:])
