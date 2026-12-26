# J4 : mesures des alertes (rejeu, pas 35-49)

| Mesure | Résultat |
|---|---|
| Messages de rejeu traités (cumul des rejeux) | 135008 |
| Messages rejetés | 0 |
| Alertes du rejeu | 8336 |
| dont transactions étiquetées | 1042 |
| Précision | 0.767 |
| Rappel | 0.738 |
| F1 illicite | 0.752 |
| Vrais positifs / faux positifs / faux négatifs | 799 / 243 / 284 |
| Latence émission -> écriture, médiane | 4.0 s |
| Latence émission -> écriture, 95e centile | 6.8 s |

Précision et rappel portent seulement sur les transactions étiquetées. La latence est à 1 s près
(`event_time` est à la seconde) et suppose que Spark tournait pendant le rejeu.
