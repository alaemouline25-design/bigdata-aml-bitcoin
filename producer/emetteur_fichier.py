"""Émetteur qui écrit un message JSON par ligne dans un fichier (sans Kafka).

Même interface que l'émetteur Kafka de la partie A : envoyer(cle, message) et fermer().
Le producteur ne sait donc pas où partent ses messages.
"""
import json
from pathlib import Path


class EmetteurFichier:
    def __init__(self, chemin):
        self.chemin = Path(chemin)
        self.chemin.parent.mkdir(parents=True, exist_ok=True)  # crée data/sorties/ si besoin
        # "w" : chaque exécution repart d'un fichier vide (sinon les doublons s'accumulent
        # d'une exécution à l'autre et le validateur échouerait).
        self._fichier = open(self.chemin, "w", encoding="utf-8")

    def envoyer(self, cle, message):
        # Contrat : la clé Kafka est le txid. On vérifie ici, pour ne jamais
        # produire un message dont la clé et le txid diffèrent.
        if cle != message["txid"]:
            raise ValueError(f"clé {cle!r} différente du txid {message['txid']!r}")
        # Une ligne = un message JSON. ensure_ascii=False garde l'UTF-8 lisible.
        self._fichier.write(json.dumps(message, ensure_ascii=False) + "\n")
        self._fichier.flush()  # écrit tout de suite : rien n'est perdu si le programme plante

    def fermer(self):
        self._fichier.close()