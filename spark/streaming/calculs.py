"""Indicateurs croisés (7 et 8) en Python pur : aucune dépendance, faciles à tester."""
from datetime import date, timedelta

DEBUT_HIVERNAGE = "06-01"
FIN_HIVERNAGE = "10-31"


def ecart_temperature(prevue, normale):
    if prevue is None or normale is None:
        return None
    return round(prevue - normale, 2)


def date_limite(jour):
    """Dernier jour comparé pour la saison de `jour` ; None avant le 1er juin."""
    if jour.strftime("%m-%d") < DEBUT_HIVERNAGE:
        return None
    return min(jour, date(jour.year, 10, 31))


def comparer_pluie(historique, annee_courante, passe_prevision, jour):
    """Compare le cumul de l'hivernage courant à la moyenne à la même date.

    historique      : {annee: {"MM-JJ": mm}} pour une région (ERA5)
    annee_courante  : année de `jour`
    passe_prevision : {"AAAA-MM-JJ": mm}, jours récents absents d'ERA5 (API de prévision)
    Renvoie None si la comparaison est impossible.
    """
    limite = date_limite(jour)
    courant = historique.get(annee_courante, {})
    if limite is None or not courant:
        return None
    fin = limite.strftime("%m-%d")

    def cumul(jours):
        return sum(mm for j, mm in jours.items() if DEBUT_HIVERNAGE <= j <= fin)

    # seules les années passées qui couvrent toute la période comptent
    passees = [cumul(j) for a, j in historique.items()
               if a < annee_courante and DEBUT_HIVERNAGE in j and fin in j]
    if not passees:
        return None

    total = float(cumul(courant))
    dernier = max(courant)
    complet = True
    d = date(annee_courante, int(dernier[:2]), int(dernier[3:])) + timedelta(days=1)
    d = max(d, date(annee_courante, 6, 1))
    while d <= limite:
        mm = passe_prevision.get(d.isoformat())
        if mm is None:
            complet = False
        else:
            total += mm
        d += timedelta(days=1)

    moyenne = sum(passees) / len(passees)
    ecart = total - moyenne
    pct = round(100 * ecart / moyenne, 1) if moyenne > 0 else None
    if pct is None or abs(pct) <= 10:
        situation = "normal"
    else:
        situation = "en_avance" if pct > 0 else "en_retard"
    return {"date_comparaison": limite, "cumul_mm": round(total, 1), "moyenne_mm": round(moyenne, 1),
            "ecart_mm": round(ecart, 1), "ecart_pct": pct, "situation": situation,
            "nb_annees": len(passees), "complet": complet}
