"""Émetteur vers un fichier JSON Lines (un message par ligne). Écrase le fichier à chaque lancement."""
import json
from pathlib import Path


class EmetteurFichier:
    def __init__(self, chemin):
        Path(chemin).parent.mkdir(parents=True, exist_ok=True)
        self._fichier = open(chemin, "w", encoding="utf-8")

    def envoyer(self, txid, message):
        if str(txid) != message["txid"]:
            raise ValueError("la clé doit être égale au txid du message")
        self._fichier.write(json.dumps(message, separators=(",", ":"), allow_nan=False) + "\n")
        self._fichier.flush()

    def fermer(self):
        self._fichier.close()
