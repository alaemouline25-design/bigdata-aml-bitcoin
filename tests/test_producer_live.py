"""Tests hors ligne de la boucle du producteur direct, avec un faux réseau."""
import time
from collections import OrderedDict

import requests

from producer import producer_live as pl
from tests.test_champs import PARENT_1, TX, tx_type

TX2, TX3 = "d4" * 32, "e5" * 32
LISTE = f"{pl.BASE}/mempool/recent"


class Reponse:
    def __init__(self, statut=200, donnees=None, entetes=None):
        self.status_code, self._donnees, self.headers = statut, donnees, entetes or {}

    def json(self):
        return self._donnees


class FausseSession:
    """Une route peut être une réponse, une exception, ou une liste jouée dans l'ordre
    (la dernière valeur se répète)."""
    def __init__(self, routes):
        self.routes = routes

    def get(self, url, headers=None, timeout=None):
        reponse = self.routes[url]
        if isinstance(reponse, list):
            reponse = reponse.pop(0) if len(reponse) > 1 else reponse[0]
        if isinstance(reponse, Exception):
            raise reponse
        return reponse


class Collecteur:
    def __init__(self):
        self.messages = []

    def envoyer(self, txid, message):
        assert txid == message["txid"]
        self.messages.append(message)


class Banc:
    def __init__(self, routes, monkeypatch):
        monkeypatch.setattr(pl, "attendre", lambda s: None)
        self.session, self.col = FausseSession(routes), Collecteur()
        self.vus, self.echecs, self.stats = OrderedDict(), {}, pl.nouvelles_stats()
        self.frein, self.val = pl.Frein(), pl.charger_validateur()

    def tour(self):
        pl.un_tour(self.session, self.col, self.vus, self.echecs, self.stats,
                   self.val, self.frein, time.monotonic() + 60, 0)


def liste(*txids):
    return Reponse(200, [{"txid": t, "fee": 1, "vsize": 1, "value": 1} for t in txids])


def detail(txid):
    tx = tx_type()
    tx["txid"] = txid
    return Reponse(200, tx)


def test_deux_tours_pas_de_doublon_et_404_compte(monkeypatch):
    b = Banc({LISTE: liste(TX, TX2, TX3),
              f"{pl.BASE}/tx/{TX}": detail(TX), f"{pl.BASE}/tx/{TX2}": detail(TX2),
              f"{pl.BASE}/tx/{TX3}": Reponse(404)}, monkeypatch)
    b.tour()
    b.tour()                         # même liste : rien de nouveau
    assert [m["txid"] for m in b.col.messages] == [TX, TX2]
    assert b.stats["introuvables"] == 1 and b.stats["tours"] == 2


def test_transaction_en_echec_est_reessayee(monkeypatch):
    b = Banc({LISTE: liste(TX),
              f"{pl.BASE}/tx/{TX}": [requests.ConnectionError("coupé"), detail(TX)]}, monkeypatch)
    b.tour()
    assert b.col.messages == [] and TX not in b.vus and b.stats["erreurs_reseau"] == 1
    assert b.frein.attente == pl.Frein.APRES_ERREUR
    b.tour()                         # le réseau est revenu : la même transaction passe
    assert [m["txid"] for m in b.col.messages] == [TX] and TX in b.vus


def test_abandon_apres_trois_echecs(monkeypatch):
    b = Banc({LISTE: liste(TX), f"{pl.BASE}/tx/{TX}": Reponse(500)}, monkeypatch)
    for _ in range(pl.MAX_ECHECS):
        b.tour()
    assert b.stats["abandonnees"] == 1 and TX in b.vus and b.col.messages == []


def test_429_attente_croissante_puis_retour_a_la_normale(monkeypatch):
    b = Banc({LISTE: [Reponse(429), Reponse(429), Reponse(429, None, {"Retry-After": "7"}),
                      liste()]}, monkeypatch)
    attentes = []
    for _ in range(3):
        b.tour()
        attentes.append(b.frein.attente)
        b.frein.attente = 0
    assert attentes == [30, 60, 7] and b.stats["trop_de_requetes"] == 3
    b.tour()                         # réponse réussie : le compteur repart de zéro
    assert b.frein.prochain_refus == pl.Frein.DEPART


def test_plafond_de_l_attente_429():
    f = pl.Frein()
    for _ in range(10):
        f.refus()
    assert f.attente == pl.Frein.PLAFOND


def test_erreur_reseau_sur_la_liste(monkeypatch):
    b = Banc({LISTE: requests.ConnectionError("coupé")}, monkeypatch)
    b.tour()
    assert b.stats["erreurs_reseau"] == 1 and b.col.messages == []


def test_detail_inutilisable_est_ignore_et_non_reessaye(monkeypatch):
    b = Banc({LISTE: liste(TX), f"{pl.BASE}/tx/{TX}": Reponse(200, {"txid": TX})}, monkeypatch)
    b.tour()
    b.tour()
    assert b.stats["ignorees"] == 1 and TX in b.vus and b.col.messages == []
