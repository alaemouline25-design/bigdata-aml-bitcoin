"""Producteur live, version 2 : boucle pendant --duree secondes, avec gestion des erreurs.

Usage (depuis la racine du dépôt) :
    python -m producer.producer_live --sortie fichier --duree 300
"""
import argparse
import time

import requests

from producer.champs import construire_message
from producer.emetteur_fichier import EmetteurFichier

BASE = "https://mempool.space/api"
TIMEOUT = 10  # secondes : on n'attend jamais une réponse indéfiniment


class TropDeRequetes(Exception):
    """L'API a répondu 429 : il faut ralentir."""


def lister_recents():
    """Étape 1 : les txid des transactions récentes du mempool."""
    r = requests.get(f"{BASE}/mempool/recent", timeout=TIMEOUT)
    if r.status_code == 429:
        raise TropDeRequetes()
    r.raise_for_status()
    return [t["txid"] for t in r.json()]


def detail(txid):
    """Étape 3 : détail d'une transaction, ou None si introuvable (404)."""
    r = requests.get(f"{BASE}/tx/{txid}", timeout=TIMEOUT)
    if r.status_code == 404:
        return None
    if r.status_code == 429:
        raise TropDeRequetes()
    r.raise_for_status()
    return r.json()


def un_tour(emetteur, deja_vus, pause, fin, stats):
    """Traite les transactions récentes pas encore vues, jusqu'à l'heure limite `fin`."""
    for txid in lister_recents():
        if time.monotonic() >= fin:
            break
        if txid in deja_vus:                 # étape 2 : dédoublonnage
            continue
        tx = detail(txid)                    # peut lever une exception (429, réseau)
        deja_vus.add(txid)                   # marqué SEULEMENT après un détail obtenu
        if tx is None:
            stats["introuvables"] += 1
        else:
            try:
                message = construire_message(tx)
            except (KeyError, TypeError):    # forme inattendue : on l'écarte et on le compte
                stats["ignorees"] += 1
            else:
                emetteur.envoyer(txid, message)
                stats["messages"] += 1
        time.sleep(pause)                    # on ménage l'API entre deux appels


def main():
    p = argparse.ArgumentParser(description="Producteur direct (mempool.space)")
    p.add_argument("--sortie", choices=["fichier", "kafka"], default="fichier",
                   help="destination des messages")
    p.add_argument("--chemin", default="data/sorties/live.jsonl")
    p.add_argument("--duree", type=int, default=300, help="durée totale en secondes")
    p.add_argument("--pause", type=float, default=1.0, help="pause entre deux appels de détail")
    p.add_argument("--intervalle", type=float, default=5.0, help="attente entre deux tours")
    a = p.parse_args()

    if a.sortie == "kafka":
        from producer.emetteur_kafka import EmetteurKafka
        emetteur = EmetteurKafka()
    else:
        emetteur = EmetteurFichier(a.chemin)
    deja_vus = set()
    stats = {"tours": 0, "messages": 0, "introuvables": 0, "ignorees": 0,
             "trop_de_requetes": 0, "erreurs_reseau": 0}
    fin = time.monotonic() + a.duree
    attente_429 = 30
    try:
        while time.monotonic() < fin:
            try:
                un_tour(emetteur, deja_vus, a.pause, fin, stats)
                stats["tours"] += 1
                attente, attente_429 = a.intervalle, 30
            except TropDeRequetes:
                stats["trop_de_requetes"] += 1
                attente = attente_429
                attente_429 = min(attente_429 * 2, 300)   # 30 s, 60 s, 120 s... jusqu'à 5 min
            except requests.RequestException:
                stats["erreurs_reseau"] += 1
                attente = a.intervalle * 2
            time.sleep(max(0, min(attente, fin - time.monotonic())))
    except KeyboardInterrupt:
        print("interrompu par l'utilisateur")
    finally:
        emetteur.fermer()          # toujours exécuté : le fichier est fermé proprement
    print(stats)


if __name__ == "__main__":
    main()