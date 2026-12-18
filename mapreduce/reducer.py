#!/usr/bin/env python3
"""Reducer : reçoit les paires triées par clé et calcule la moyenne par clé."""
import sys

cle_courante, somme, nombre = None, 0.0, 0
for ligne in sys.stdin:
    cle, valeur = ligne.rstrip("\n").split("\t")
    if cle != cle_courante:
        if cle_courante is not None:
            print(f"{cle_courante}\t{somme / nombre:.2f}")
        cle_courante, somme, nombre = cle, 0.0, 0
    somme += float(valeur)
    nombre += 1
if cle_courante is not None:
    print(f"{cle_courante}\t{somme / nombre:.2f}")