# Alertes dans MongoDB (jalon J4)

Base `aml`, trois collections. Aucune étiquette, aucune adresse, aucune liste de parents.

## `alertes` : une ligne par transaction suspecte

| Champ | Contenu |
|---|---|
| `_id` | `txid` : rejouer un message met à jour l'alerte, sans doublon |
| `source` | `replay` ou `live` |
| `time_step` | pas de temps d'Elliptic, rejeu seulement |
| `score`, `seuil` | alerte si `score >= seuil` |
| `methode` | `foret_aleatoire` (rejeu) ou `regle_non_validee` (direct) |
| `motifs` | motifs de la règle du direct ; liste vide pour le rejeu |
| `event_time` | heure d'émission par le producteur (UTC) |
| `ecrit_le` | heure de la première écriture (UTC) |
| `latence_s` | `ecrit_le - event_time`, en secondes |

## `lots` : un bilan par lot Spark

`_id` = identifiant de la requête et numéro du lot ; `rejeu`, `direct`, `rejetes`, `alertes`, `ecrit_le`.
La somme de `rejeu` donne le nombre de messages traités.

## `fenetres` : messages par minute et par source

`_id` = source et début de la minute ; `source`, `debut`, `messages`.

## Choix

| Sujet | Choix | Raison |
|---|---|---|
| Score du rejeu | forêt aléatoire, 165 attributs, graine 0, seuil choisi sur les pas 29-34 | meilleur modèle de J2 ; le test ne sert pas au réglage |
| Score du direct | 4 motifs (10 entrées, 10 sorties, 10 BTC, 50 sat/vB), alerte dès 2 motifs | les attributs d'Elliptic n'existent pas en direct ; seuils fixés à la main, **non validés** |
| Garantie | au moins une fois + upsert | un lot rejoué après une panne ne crée pas de doublon |
| Fenêtre | 1 minute | environ 48 messages directs par minute (241 en 300 s) : assez pour un comptage lisible |
| Watermark | 2 minutes | l'heure d'événement est celle du producteur, le retard attendu est de quelques secondes ; à comparer à la latence mesurée |
| Lots | toutes les 5 s, 5 000 messages au plus | le rejeu envoie environ 460 msg/s, soit 2 300 en 5 s |

Le score se calcule message par message, sans fenêtre. La fenêtre ne sert qu'au comptage du débit.

Si le modèle ou les seuils changent, vider `alertes` avant de rejouer : une ancienne alerte n'est pas supprimée.
