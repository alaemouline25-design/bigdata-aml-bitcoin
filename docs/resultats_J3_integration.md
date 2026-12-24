# J3 : mesures d'intégration (Codespace)

| Contrôle | Résultat |
|---|---|
| Rejeu complet | 203 769 messages en 453 s (450 msg/s), sans doublon |
| Rejeu des pas 35-49 | 67 504 messages en 147 s (460 msg/s) |
| Même topic, deux sources | 67 504 `replay` et 150 `live`, contrôle OK |
| Messages non conformes, clés différentes, doublons, fuites | 0 |
| Producteur direct seul (300 s) | 241 messages valides, 9 transactions introuvables (404), 0 réponse 429, 0 erreur réseau, 0 abandon |
| Taille d'un message de rejeu | 5 023 octets (JSON non compressé) |
