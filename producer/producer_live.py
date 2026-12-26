"""Producteur direct : sonde mempool.space, enrichit chaque nouvelle transaction et émet un
message conforme au contrat (docs/schema_messages.md).

    python -m producer.producer_live --sortie fichier --duree 300
    python -m producer.producer_live --sortie kafka --duree 180
"""
import argparse
import json
import time
from collections import OrderedDict
from pathlib import Path

import requests
from jsonschema.validators import validator_for

from producer.champs import construire_message
from producer.emetteur_fichier import EmetteurFichier

BASE = "https://mempool.space/api"
ENTETES = {"User-Agent": "ensias-bigdata-projet/0.1"}
SCHEMA = Path("docs/schema_message_tx.json")
MAX_VUS = 50_000          # mémoire bornée : on oublie les plus anciens identifiants
MAX_ECHECS = 3            # après 3 échecs de détail, une transaction est abandonnée
INTROUVABLE = object()    # repère : la transaction n'existe plus (confirmée ou expulsée)

attendre = time.sleep      # remplaçable dans les tests


class Frein:
    """Attente imposée avant le prochain appel.

    Après un 429, l'attente double à chaque refus consécutif (30 s, 60 s, ... plafond 300 s)
    et revient à 30 s après une réponse réussie. Si l'API envoie Retry-After, on l'écoute."""
    DEPART, PLAFOND, APRES_ERREUR = 30, 300, 5

    def __init__(self):
        self.prochain_refus = self.DEPART
        self.attente = 0                      # secondes à attendre avant le prochain appel

    def refus(self, retry_after=None):
        delai = retry_after if retry_after else self.prochain_refus
        self.prochain_refus = min(self.prochain_refus * 2, self.PLAFOND)
        self.attente = max(self.attente, min(delai, self.PLAFOND))

    def erreur(self):
        self.attente = max(self.attente, self.APRES_ERREUR)

    def succes(self):
        self.prochain_refus = self.DEPART


def nouvelles_stats():
    return dict.fromkeys(["tours", "messages", "introuvables", "ignorees", "abandonnees",
                          "trop_de_requetes", "erreurs_reseau", "erreurs_http"], 0)


def charger_validateur(chemin=SCHEMA):
    schema = json.loads(Path(chemin).read_text(encoding="utf-8"))
    return validator_for(schema)(schema)


def lire(session, url, stats, frein):
    """Un appel GET. Renvoie le JSON, INTROUVABLE (404) ou None (échec compté, frein réglé)."""
    try:
        reponse = session.get(url, headers=ENTETES, timeout=15)
    except requests.RequestException:
        stats["erreurs_reseau"] += 1
        frein.erreur()
        return None
    if reponse.status_code == 429:
        stats["trop_de_requetes"] += 1
        try:
            frein.refus(int(reponse.headers.get("Retry-After", 0)))
        except ValueError:
            frein.refus()
        return None
    if reponse.status_code == 404:
        frein.succes()
        return INTROUVABLE
    if reponse.status_code != 200:
        stats["erreurs_http"] += 1
        frein.erreur()
        return None
    try:
        donnees = reponse.json()
    except ValueError:
        stats["erreurs_http"] += 1
        frein.erreur()
        return None
    frein.succes()
    return donnees


def _memoriser(vus, txid):
    vus[txid] = True
    while len(vus) > MAX_VUS:
        vus.popitem(last=False)


def un_tour(session, emetteur, vus, echecs, stats, validateur, frein, fin, pause_detail):
    """Un sondage. Une transaction n'est marquée « vue » que lorsqu'elle est réglée
    (émise, introuvable, inutilisable ou abandonnée) ; un échec passager la laisse à refaire."""
    stats["tours"] += 1
    liste = lire(session, f"{BASE}/mempool/recent", stats, frein)
    if not isinstance(liste, list):
        return
    for element in liste:
        txid = element.get("txid") if isinstance(element, dict) else None
        if not isinstance(txid, str) or txid in vus:
            continue
        if time.monotonic() >= fin:
            return
        detail = lire(session, f"{BASE}/tx/{txid}", stats, frein)
        if detail is None:                                    # échec passager
            echecs[txid] = echecs.get(txid, 0) + 1
            if echecs[txid] < MAX_ECHECS:
                return                                        # on s'arrête, le prochain tour réessaie
            del echecs[txid]
            stats["abandonnees"] += 1
            _memoriser(vus, txid)
            continue
        echecs.pop(txid, None)
        _memoriser(vus, txid)
        attendre(pause_detail)
        if detail is INTROUVABLE:
            stats["introuvables"] += 1
            continue
        try:
            message = construire_message(detail)
        except (KeyError, TypeError, ValueError):
            stats["ignorees"] += 1
            continue
        if not validateur.is_valid(message):
            stats["ignorees"] += 1
            continue
        emetteur.envoyer(message["txid"], message)
        stats["messages"] += 1


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--sortie", choices=["fichier", "kafka"], default="fichier")
    p.add_argument("--chemin", default="data/sorties/live.jsonl")
    p.add_argument("--duree", type=float, default=300, help="secondes")
    p.add_argument("--pause", type=float, default=5, help="secondes entre deux sondages")
    p.add_argument("--pause-detail", type=float, default=0.5, help="secondes après chaque détail")
    a = p.parse_args()

    if a.sortie == "kafka":
        from producer.emetteur_kafka import EmetteurKafka
        emetteur = EmetteurKafka()
    else:
        emetteur = EmetteurFichier(a.chemin)

    validateur = charger_validateur()
    stats, vus, echecs, frein = nouvelles_stats(), OrderedDict(), {}, Frein()
    fin = time.monotonic() + a.duree
    session = requests.Session()
    try:
        while time.monotonic() < fin:
            un_tour(session, emetteur, vus, echecs, stats, validateur, frein, fin, a.pause_detail)
            pause = max(a.pause, frein.attente)
            frein.attente = 0
            attendre(max(0, min(pause, fin - time.monotonic())))
    except KeyboardInterrupt:
        print("Arrêt demandé.")
    finally:
        emetteur.fermer()          # toujours exécuté : fichier ou Kafka fermé proprement
        print(stats)
    if stats["messages"] == 0:
        raise SystemExit("ECHEC : aucun message emis")


if __name__ == "__main__":
    main()
