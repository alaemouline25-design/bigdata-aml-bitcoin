"""Lit tout le topic et contrôle : schéma, clé = txid, doublons, fuites (étiquette, adresse)."""
import argparse
import json
import re
import sys
import uuid
from collections import Counter

from confluent_kafka import Consumer

from replay import charger_validateur

ADRESSE = re.compile(r"\b(bc1[ac-hj-np-z02-9]{25,87}|[13][a-km-zA-HJ-NP-Z1-9]{25,34})\b")
INTERDITS = {"class", "classe", "label", "etiquette", "classe_brute", "address", "adresse", "scriptpubkey_address"}


def a_une_fuite(objet):
    if isinstance(objet, dict):
        return any(k.lower() in INTERDITS or a_une_fuite(v) for k, v in objet.items())
    if isinstance(objet, list):
        return any(a_une_fuite(v) for v in objet)
    return (isinstance(objet, str) and not re.fullmatch(r"[0-9a-f]{64}", objet)
            and ADRESSE.search(objet) is not None)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--serveurs", default="localhost:9092")
    p.add_argument("--topic", default="transactions")
    p.add_argument("--attente", type=float, default=10, help="arrêt après N s sans message")
    p.add_argument("--attendu", type=int, help="nombre attendu de messages de la source replay")
    p.add_argument("--tolerer-doublons", action="store_true", help="compte les doublons sans échouer")
    a = p.parse_args()

    validateur = charger_validateur()
    conso = Consumer({
        "bootstrap.servers": a.serveurs, "broker.address.family": "v4",
        "group.id": f"controle-{uuid.uuid4()}",   # nouveau groupe : relit depuis le début
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    conso.subscribe([a.topic])

    vus, sources, c = set(), Counter(), Counter()
    partitions = Counter()
    silence = 0.0
    try:
        while silence < a.attente:
            msg = conso.poll(1.0)
            if msg is None:
                silence += 1.0
                continue
            if msg.error():
                sys.exit(f"Erreur Kafka : {msg.error()}")
            silence = 0.0
            c["lus"] += 1
            partitions[msg.partition()] += 1
            try:
                m = json.loads(msg.value())
                cle = msg.key().decode()
            except (ValueError, TypeError, AttributeError):
                c["illisibles"] += 1
                continue
            c["non_conformes"] += not validateur.is_valid(m)
            c["fuites"] += a_une_fuite(m)
            if not isinstance(m, dict) or "txid" not in m:
                continue
            c["cle_differente"] += cle != str(m["txid"])
            identite = (str(m.get("source")), str(m["txid"]))
            c["doublons"] += identite in vus
            vus.add(identite)
            sources[identite[0]] += 1
    finally:
        conso.close()

    print("Messages lus :", c["lus"], "| par source :", dict(sources))
    print("Par partition :", dict(sorted(partitions.items())))
    controles = ["illisibles", "non_conformes", "cle_differente", "doublons", "fuites"]
    for nom in controles:
        print(f"  {nom:15s} {c[nom]}")
    ok = c["lus"] > 0 and not any(c[n] for n in controles if not (a.tolerer_doublons and n == "doublons"))
    if a.attendu is not None and sources["replay"] != a.attendu:
        print(f"  attendu {a.attendu} messages replay, lus {sources['elliptic']}")
        ok = False
    print("RESULTAT :", "OK" if ok else "ECHEC")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
