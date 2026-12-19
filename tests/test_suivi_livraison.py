import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingestion" / "producteur"))

from suivi_livraison import SuiviLivraison  # noqa: E402


class Horloge:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


def test_premier_echec_journalise_sans_bloquer():
    h = Horloge()
    suivi = SuiviLivraison(horloge=h)
    h.t = 5
    bloque, ligne = suivi.echec("timeout")
    assert bloque is False
    assert ligne is not None


def test_blocage_detecte_apres_le_delai_sans_livraison():
    h = Horloge()
    suivi = SuiviLivraison(delai_blocage=60, horloge=h)
    h.t = 61
    bloque, ligne = suivi.echec("timeout")
    assert bloque is True
    assert ligne is not None


def test_une_livraison_reussie_remet_le_compteur_a_zero():
    h = Horloge()
    suivi = SuiviLivraison(delai_blocage=60, horloge=h)
    h.t = 50
    suivi.livraison_reussie()
    h.t = 100
    bloque, _ = suivi.echec("timeout")
    assert bloque is False


def test_les_logs_sont_limites_a_une_ligne_par_intervalle():
    h = Horloge()
    suivi = SuiviLivraison(delai_blocage=1000, intervalle_log=60, horloge=h)
    h.t = 1
    assert suivi.echec("x")[1] is not None
    for t in range(2, 12):
        h.t = t
        assert suivi.echec("x")[1] is None
    h.t = 62
    ligne = suivi.echec("x")[1]
    assert ligne is not None and "11" in ligne


def test_le_blocage_n_est_signale_qu_une_seule_fois():
    h = Horloge()
    suivi = SuiviLivraison(delai_blocage=60, horloge=h)
    h.t = 61
    assert suivi.echec("x")[0] is True
    h.t = 62
    assert suivi.echec("x") == (False, None)
