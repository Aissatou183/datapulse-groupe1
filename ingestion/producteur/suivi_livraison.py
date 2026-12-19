"""Suivi des livraisons Kafka : detecte un producteur bloque et limite le bruit des logs."""
import threading
import time


class SuiviLivraison:
    """Appele depuis le callback on_delivery (thread de poll), donc protege par un verrou."""

    def __init__(self, delai_blocage=60.0, intervalle_log=60.0, horloge=time.monotonic):
        self._horloge = horloge
        self.delai_blocage = delai_blocage
        self.intervalle_log = intervalle_log
        self._verrou = threading.Lock()
        self._dernier_succes = horloge()
        self._dernier_log = None
        self._echecs_en_attente = 0
        self._signale = False

    def livraison_reussie(self):
        with self._verrou:
            self._dernier_succes = self._horloge()

    def echec(self, detail=""):
        """Enregistre un echec. Retourne (bloque, ligne_de_log ou None)."""
        with self._verrou:
            if self._signale:
                return False, None
            maintenant = self._horloge()
            self._echecs_en_attente += 1
            sans_succes = maintenant - self._dernier_succes
            bloque = sans_succes > self.delai_blocage
            self._signale = bloque
            a_journaliser = (bloque or self._dernier_log is None
                             or maintenant - self._dernier_log >= self.intervalle_log)
            if not a_journaliser:
                return False, None
            ligne = "%d échec(s) de livraison Kafka, aucune livraison réussie depuis %.0f s (%s)" % (
                self._echecs_en_attente, sans_succes, detail)
            self._echecs_en_attente = 0
            self._dernier_log = maintenant
            return bloque, ligne
