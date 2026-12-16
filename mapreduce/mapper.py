#!/usr/bin/env python3
"""Mapper : pour chaque ligne (departement, annee, temperature),
émet la paire (departement|annee, temperature)."""
import sys

for ligne in sys.stdin:
    champs = ligne.rstrip("\n").split("\t")
    if len(champs) == 3:
        departement, annee, temperature = champs
        print(f"{departement}|{annee}\t{temperature}")