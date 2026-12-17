# Contrat des messages (jalon J3, version 1)

Ce document est **l'interface entre les deux parties de J3**. La partie A (Kafka, simulateur de rejeu, consommateur de contrôle) et la partie B (producteur direct) ne se parlent qu'à travers lui. Toute modification passe par une Pull Request qui change aussi la version du schéma.

Fichier de référence lisible par une machine : `docs/schema_message_tx.json` (JSON Schema, brouillon 7). En cas de désaccord entre ce document et le fichier JSON, le fichier JSON fait foi.

## Règles générales

| Règle | Valeur |
|---|---|
| Format | un message JSON (UTF-8) par transaction |
| Clé Kafka | `txid`, en texte |
| Topic (proposition, à valider) | `aml-transactions`, 3 partitions, réplication 1 |
| Un seul topic pour deux sources | le champ `source` distingue `live` (mempool.space) et `replay` (Elliptic) |
| Étiquette | **jamais** dans un message ; elle reste dans la table Gold et se joint par `txid` pour évaluer |
| Adresses Bitcoin | **jamais** en clair, seulement des comptages |
| Champs inconnus | refusés (le schéma est strict) ; tout nouveau champ demande une nouvelle version |
| Doublons | tolérés dans le flux, absorbés en aval par l'écriture idempotente (`_id = txid`) |

## Champs communs (obligatoires)

| Champ | Type | Contenu |
|---|---|---|
| `version` | entier | toujours `1` |
| `txid` | texte | **live** : identifiant Bitcoin de la transaction, 64 caractères hexadécimaux en minuscules. **replay** : identifiant `txId` d'Elliptic, entier écrit en texte (par exemple `"230425980"`). Ce n'est pas le même type d'identifiant : ne jamais les comparer entre sources |
| `source` | texte | `live` ou `replay` |
| `event_time` | texte | heure d'émission par le producteur, UTC, format ISO 8601 se terminant par `Z` (par exemple `2026-12-14T19:17:29Z`). Les champs de l'API ne fournissent pas d'heure d'arrivée : c'est l'heure d'événement retenue pour Spark en J4 |

## Messages `live` (partie B)

| Champ | Type | Obligatoire | Origine |
|---|---|---|---|
| `fee` | entier ≥ 0 | oui | `fee` du détail `/tx/<txid>` |
| `size` | entier ≥ 0 | oui | `size` |
| `weight` | entier ≥ 0 | oui | `weight` |
| `n_inputs` | entier ≥ 0 | oui | nombre d'éléments de `vin` |
| `n_outputs` | entier ≥ 0 | oui | nombre d'éléments de `vout` |
| `is_coinbase` | booléen | oui | `is_coinbase` des entrées |
| `total_in_value` | entier ≥ 0 | non | somme des `prevout.value` (absent pour une transaction coinbase) |
| `total_out_value` | entier ≥ 0 | non | somme des `value` de `vout` |
| `parents` | liste de `txid` (64 hexadécimaux), sans doublon | non | `vin[].txid`, vide ou absente pour une coinbase |
| `n_in_addresses` | entier ≥ 0 | non | nombre d'adresses **distinctes** en entrée (comptage seulement) |
| `n_out_addresses` | entier ≥ 0 | non | nombre d'adresses distinctes en sortie (comptage seulement) |

Unités de `fee` et des `value` : celles de l'API, probablement des satoshis **[à confirmer dans la doc]**.
Un message `live` ne contient ni `time_step` ni `attributs`.

Exemple :

```json
{"version": 1, "txid": "<64 hexadécimaux>", "source": "live", "event_time": "2026-12-14T19:17:29Z",
 "fee": 1200, "size": 225, "weight": 900, "n_inputs": 1, "n_outputs": 2, "is_coinbase": false,
 "total_in_value": 50000, "total_out_value": 48800, "parents": ["<64 hexadécimaux>"],
 "n_in_addresses": 1, "n_out_addresses": 2}
```

## Messages `replay` (partie A)

| Champ | Type | Obligatoire | Origine |
|---|---|---|---|
| `time_step` | entier de 1 à 49 | oui | pas de temps d'Elliptic |
| `attributs` | objet de **165 nombres** | oui | clés `local_01` à `local_93` et `agg_01` à `agg_72` (celles de `gold_transactions`) |

Un message `replay` ne contient aucun champ `live`, ni étiquette (`label`, `etiquette`, `classe_brute`).

Exemple (les 165 attributs sont abrégés ici ; le message réel les contient tous) :

```json
{"version": 1, "txid": "230425980", "source": "replay", "event_time": "2026-12-14T19:17:29Z",
 "time_step": 35, "attributs": {"local_01": -0.171, "local_02": -0.184, "...": "..."}}
```

Taille d'un message de rejeu : de l'ordre de quelques Ko (mesure à consigner).

## Interface d'émission (ce que les deux parties partagent dans le code)

Un **émetteur** est un objet avec deux méthodes :

| Méthode | Rôle |
|---|---|
| `envoyer(cle, message)` | `cle` : texte (le `txid`) ; `message` : dictionnaire conforme au schéma |
| `fermer()` | vide les envois en attente et libère les ressources |

Deux implémentations, une par partie, qui rendent les deux parties **indépendantes** :

| Émetteur | Écrit par | Rôle |
|---|---|---|
| `EmetteurFichier` | partie B | écrit une ligne JSON par message dans un fichier (`data/sorties/*.jsonl`), sans Kafka |
| `EmetteurKafka` | partie A | publie dans le topic, avec la clé du message |

Chaque producteur prend l'émetteur en paramètre (option `--sortie fichier|kafka`). Tant que Kafka n'est pas prêt, la partie B travaille avec `--sortie fichier`, et la partie A valide ses messages de la même façon.

## Valider sans Kafka

```bash
pip install jsonschema
python producer/valider_jsonl.py data/sorties/live.jsonl
python producer/valider_jsonl.py data/sorties/rejeu.jsonl --attendu 67504
```

Le script vérifie la conformité au schéma, le nombre de messages, les `txid` en double, et se termine avec le code 1 au moindre écart. Les dossiers `data/sorties/` ne sont pas versionnés (ajouter `data/sorties/` au `.gitignore`).

## Versions

| Version | Date | Changement |
|---|---|---|
| 1 | J3 | première version du contrat |
