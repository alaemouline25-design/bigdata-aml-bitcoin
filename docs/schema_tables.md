# Schéma des tables Delta (jalon J2)

Les tables sont écrites dans `data/delta/` (non versionné) par les scripts de `lakehouse/`. Chaque script est **idempotent** : il réécrit sa table en entier (mode `overwrite`), donc le relancer ne crée aucun doublon.

Ordre d'exécution : `lakehouse.bronze` → `lakehouse.silver` → `lakehouse.quality_checks` → `lakehouse.gold`.

Les effectifs ci-dessous sont ceux **mesurés en J1** ; `quality_checks` les vérifie.

## Bronze : copie brute (tout en texte)

| Table | Source | Lignes attendues | Colonnes |
|---|---|---|---|
| `bronze_features` | `elliptic_txs_features.csv` (sans en-tête) | 203 769 | `c000` à `c166` (167 colonnes de texte) + `_source_file`, `_ingestion_time` |
| `bronze_classes` | `elliptic_txs_classes.csv` | 203 769 | `txId`, `class` + `_source_file`, `_ingestion_time` |
| `bronze_aretes` | `elliptic_txs_edgelist.csv` | 234 355 | `txId1`, `txId2` + `_source_file`, `_ingestion_time` |

Aucune conversion de type, aucune correction : la table reflète le fichier.

## Silver : typé, nommé, joint (rien n'est supprimé)

### `silver_transactions` (203 769 lignes)

| Colonne | Type | Contenu |
|---|---|---|
| `txId` | entier long | identifiant de la transaction (clé) |
| `time_step` | entier | pas de temps, de 1 à 49 |
| `classe_brute` | texte | classe d'origine : `unknown`, `1` ou `2` |
| `label` | entier (peut être vide) | 1 = illicite, 0 = licite, vide = inconnue |
| `etiquette` | texte | `illicite`, `licite` ou `inconnu` |
| `local_01` … `local_93` | décimal | attributs locaux (colonnes 3 à 95 du fichier) |
| `agg_01` … `agg_72` | décimal | attributs agrégés sur les voisins (colonnes 96 à 167) |

La répartition 93 locaux + 72 agrégés est tirée de la description du jeu : **à confirmer dans Weber et al. (2019)**. Elle se règle dans `lakehouse/config.py` (`N_LOCAL`). Le sens des classes (`1` illicite, `2` licite) est à confirmer de la même façon.

### `silver_aretes` (234 355 lignes)

| Colonne | Type | Contenu |
|---|---|---|
| `src`, `dst` | entier long | transaction d'origine et transaction de destination |
| `pas_src`, `pas_dst` | entier (peut être vide) | pas de temps de chaque extrémité ; vide si l'extrémité n'existe pas (arête orpheline) |

## Gold : prêt pour le machine learning

### `gold_transactions` (203 769 lignes)

Toutes les colonnes de `silver_transactions`, plus :

| Colonne | Type | Contenu |
|---|---|---|
| `split` | texte | `train` (pas 1 à 34) ou `test` (pas 35 à 49) |
| `est_etiquetee` | booléen | vrai pour une transaction licite ou illicite, faux pour `unknown` |

Les transactions `unknown` restent dans la table : le GCN les utilise comme voisines dans le graphe. Les forêts aléatoires les écartent avec `est_etiquetee`. Aucun modèle ne les utilise pour apprendre ni pour être évalué.

### `gold_aretes`

Les arêtes de `silver_aretes` dont les deux extrémités existent (les arêtes orphelines sont écartées).

## Découpage temporel (identique pour tous les modèles)

| Plage | Pas de temps | Usage |
|---|---|---|
| Ajustement | 1 à 28 | apprentissage pour choisir le seuil (et le nombre d'époques du GCN) |
| Validation | 29 à 34 | choix du seuil qui maximise le F1 de la classe illicite |
| Entraînement final | 1 à 34 | modèle final |
| Test | 35 à 49 | évaluation, une seule fois, avec le seuil de la validation |

Le tableau des effectifs par pas de temps est produit par `quality_checks` dans `docs/qualite_J2_par_pas.csv`.
