# J3 : mesures d'intégration (Codespace)

| Contrôle | Résultat |
|---|---|
| Rejeu complet depuis `gold_transactions` | 203 769 messages en 438 s (465 msg/s), sans doublon ; partitions : 68 045 / 68 086 / 67 638 |
| Rejeu des pas 1-34 (source CSV) | 136 265 messages en 292 s (467 msg/s) ; partitions : 45 520 / 45 343 / 45 402 |
| Rejeu des pas 35-49 (source CSV) | 67 504 messages en 147 s (460 msg/s) |
| Même topic, deux sources | 67 504 `replay` et 150 `live`, contrôle OK |
| Messages non conformes, clés différentes, doublons, fuites | 0 |
| Producteur direct seul (300 s) | 241 messages valides, 9 introuvables (404), 0 réponse 429, 0 erreur réseau, 0 abandon |
| Taille d'un message de rejeu | 5 023 octets (JSON non compressé) |

Les rejeux des pas 1-34 et 35-49 ont été mesurés avec la source CSV ; le rejeu complet, qui les contient, avec la source Gold (`--source gold`, par défaut).
