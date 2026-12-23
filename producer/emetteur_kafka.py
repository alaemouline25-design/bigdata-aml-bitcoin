"""Émetteur Kafka. Même usage que l'émetteur fichier : emettre(message), puis fermer()."""
import json

from confluent_kafka import Producer


class EmetteurKafka:
    def __init__(self, serveurs="localhost:9092", topic="transactions"):
        self.topic = topic
        self.confirmes = 0
        self.erreurs = []
        self.producteur = Producer({
            "bootstrap.servers": serveurs, "broker.address.family": "v4",
            "enable.idempotence": True,   # pas de doublon dû aux renvois ; impose acks=all
            "compression.type": "zstd",   # 165 attributs par message : la compression aide
            "linger.ms": 50,              # regroupe les messages en lots
        })
        # Échoue tout de suite si le broker est injoignable ou le topic absent
        sujets = self.producteur.list_topics(timeout=10).topics
        if topic not in sujets:
            raise RuntimeError(f"Topic '{topic}' absent : lancer producer/creer_topic.sh")

    def _accuse(self, erreur, message):
        if erreur is None:
            self.confirmes += 1
        else:
            self.erreurs.append(str(erreur))

    def emettre(self, message):
        cle = str(message["txid"])        # clé = txid : même transaction, même partition
        valeur = json.dumps(message, separators=(",", ":"), allow_nan=False)
        while True:
            try:
                self.producteur.produce(self.topic, key=cle, value=valeur,
                                        on_delivery=self._accuse)
                break
            except BufferError:           # file locale pleine : on attend qu'elle se vide
                self.producteur.poll(0.5)
        self.producteur.poll(0)

    def envoyer(self, txid, message):
        """Interface utilisée par le producteur direct."""
        assert str(txid) == message["txid"], "clé différente du txid"
        self.emettre(message)

    def fermer(self):
        restants = self.producteur.flush(120)
        if restants or self.erreurs:
            raise RuntimeError(f"{restants} message(s) non envoyés, "
                               f"{len(self.erreurs)} erreur(s) : {self.erreurs[:3]}")
