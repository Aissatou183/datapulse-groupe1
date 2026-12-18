"""Tests de publier_es_bulk : documents, corps _bulk et envoi vers un faux Elasticsearch."""
import datetime
import decimal
import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

RACINE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(RACINE / "spark" / "batch"))

import publier_es_bulk as pub  # noqa: E402


def test_doc_id_joint_les_cles_et_convertit_les_dates():
    ligne = {"region": "Kolda", "decennie": 2020, "debut": datetime.date(2020, 1, 1),
             "jours_par_an": decimal.Decimal("69.5")}
    doc_id, doc = pub.construire_document(ligne, ["region", "decennie"])
    assert doc_id == "Kolda|2020"
    assert doc["doc_id"] == "Kolda|2020"
    assert doc["debut"] == "2020-01-01"
    assert doc["jours_par_an"] == 69.5


def test_corps_bulk_alterne_action_et_document():
    corps = pub.corps_bulk("idx", [("a|1", {"x": 1}), ("a|2", {"x": 2})]).decode().splitlines()
    assert len(corps) == 4
    assert json.loads(corps[0]) == {"index": {"_index": "idx", "_id": "a|1"}}
    assert json.loads(corps[3]) == {"x": 2}


class _FauxES(BaseHTTPRequestHandler):
    recus = []
    erreur = False

    def do_POST(self):
        corps = self.rfile.read(int(self.headers["Content-Length"])).decode().splitlines()
        actions = [json.loads(l) for l in corps[::2]]
        type(self).recus.append((self.path, self.headers["Authorization"], actions))
        items = [{"index": ({"error": {"reason": "mapping"}} if type(self).erreur else {"status": 200})}
                 for _ in actions]
        reponse = json.dumps({"errors": type(self).erreur, "items": items}).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(reponse)))
        self.end_headers()
        self.wfile.write(reponse)

    def log_message(self, *args):
        pass


@pytest.fixture
def faux_es(monkeypatch):
    monkeypatch.setenv("ELASTIC_PASSWORD", "motdepasse-de-test")
    _FauxES.recus, _FauxES.erreur = [], False
    serveur = HTTPServer(("127.0.0.1", 0), _FauxES)
    threading.Thread(target=serveur.serve_forever, daemon=True).start()
    yield "http://127.0.0.1:%d" % serveur.server_port
    serveur.shutdown()


def test_publier_envoie_par_lots_avec_authentification(faux_es, monkeypatch):
    monkeypatch.setattr(pub, "TAILLE_LOT", 2)
    lignes = ({"region": "R", "annee": a} for a in range(5))
    assert pub.publier(lignes, "idx", ["region", "annee"], faux_es) == 5
    assert [len(r[2]) for r in _FauxES.recus] == [2, 2, 1]
    assert all(r[0] == "/_bulk" and r[1].startswith("Basic ") for r in _FauxES.recus)


def test_publier_leve_une_erreur_si_elasticsearch_rejette(faux_es):
    _FauxES.erreur = True
    with pytest.raises(RuntimeError):
        pub.publier([{"region": "R", "annee": 1}], "idx", ["region", "annee"], faux_es)
