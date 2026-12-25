    # Cahier des charges (mis à jour après le jalon J2, 2026-12-14)

Projet fil rouge · Big Data & Applications · ENSIAS (filière IDF) · 2026-2027
Sujet 1 : surveillance anti-blanchiment sur la blockchain Bitcoin

> Statut : version mise à jour après J3 (voir le bilan en section 12). Les points restants sont listés en section 10.

## 1. Contexte et question de recherche

Les banques et les plateformes d'échange doivent repérer les flux liés au blanchiment de capitaux. Les transactions Bitcoin sont publiques : c'est l'une des rares sources réelles de transactions financières en accès libre.

**Question de recherche.** Peut-on détecter les transactions illicites à partir de la structure du graphe des transactions ? Un modèle sur graphe fait-il mieux qu'un modèle tabulaire ?

L'hypothèse (la structure du graphe apporte une information que les attributs locaux seuls n'apportent pas) est **testée, pas présumée**. Les résultats de référence sont ceux de Weber et al. (2019) ; ils seront relus dans l'article avant toute comparaison chiffrée.

**Produit final.** Un pipeline de bout en bout qui fonctionne (rejeu, Kafka, Spark, MongoDB, Delta, Airflow), une interface Streamlit qui montre l'état de la chaîne, les alertes et les résultats des modèles, puis le dépôt, le rapport, la vidéo et la soutenance.

## 2. Sources de données

| Source | Rôle | Accès testé | Volumétrie mesurée | Limites constatées |
|---|---|---|---|---|
| mempool.space (REST, WebSocket) | Flux direct | Voir 2.1 | Voir 2.1 | Pas d'étiquettes ; accès intermittent ; sondage saturé |
| Elliptic (Kaggle) | Historique, entraînement | Téléchargé, chargé dans le Codespace, traité en Bronze, Silver et Gold | Voir 2.2 | Attributs anonymisés ; 77 % de transactions `unknown` |
| Simulateur de rejeu | Secours et démonstration | À écrire (J3) | Celle d'Elliptic | Rejoue de l'historique, pas du temps réel |

### 2.1 mempool.space

| Mesure | Résultat |
|---|---|
| Accès | Premier essai : timeout (REST et WebSocket). Essais suivants : statut 200, de 0,5 à 1,2 s par appel. Accès **intermittent** |
| Réseaux testés | `maison`, `partage-mobile` (résultats dans `docs/resultats_J1_tx_partage-mobile.json`) et `codespace` : tous exécutés |
| `/mempool/recent` | 10 transactions par appel ; champs `fee`, `txid`, `value`, `vsize` (pas d'entrées ni de sorties) ; sens de `value` **[à confirmer dans la doc]** |
| Sondage 60 s, réseau `maison` | 10 appels, 0 erreur, 100 `txid` distincts ; 9 appels sur 9 (hors le premier) composés uniquement de transactions nouvelles |
| Sondage 60 s, réseau `codespace` | 11 appels, 0 erreur, 86 `txid` distincts ; 7 appels sur 10 (hors le premier) saturés ; certains appels ne ramènent que 4, 0 ou 2 transactions nouvelles |
| Lecture du sondage | Le sondage **sature souvent** : des transactions sont manquées entre deux appels. Le nombre de `txid` vus est une borne inférieure du flux réel, et le débit varie d'un moment à l'autre |
| Détail `/tx/<txid>` | Champs `txid`, `version`, `locktime`, `vin`, `vout`, `size`, `weight`, `sigops`, `fee`, `status` |
| Contenu de `vin` | `txid`, `vout`, `prevout`, `scriptsig`, `scriptsig_asm`, `is_coinbase`, `sequence` ; `prevout` : `scriptpubkey`, `scriptpubkey_asm`, `scriptpubkey_type`, `scriptpubkey_address`, `value`. Un champ **`witness`** (liste) apparaît sur certaines entrées seulement (observé depuis le Codespace) |
| Contenu de `vout` | `scriptpubkey`, `scriptpubkey_asm`, `scriptpubkey_type`, `scriptpubkey_address`, `value` ; pas de lien vers la transaction qui dépense la sortie (élément observé) |
| Rafale de détails | Réseau `maison` : 20 appels en statut 200, latence de 0,58 à 1,15 s, 0,82 requête/s. Réseau `codespace` : 20 appels en statut 200, latence de 0,55 à 0,58 s, 0,94 requête/s. Aucun en-tête de quota ni code 429 |
| WebSocket | 1 message reçu (clé `blocks`) ; abonnement aux nouvelles transactions **[à compléter : doc]** |
| Conditions d'utilisation | **[à compléter : lecture du site]** |

L'absence d'en-tête de quota ne prouve pas l'absence de limite : le test reste volontairement sobre.

**Conséquence pour le graphe.** Chaque entrée porte `txid` et `vout` (référence de la sortie dépensée, d'après la structure Bitcoin, à confirmer dans la doc) : les arêtes « transaction parente → transaction » sont constructibles. Les arêtes sortantes ne sont pas fournies. Le graphe direct est donc partiel.

### 2.2 Elliptic

| Mesure | Résultat |
|---|---|
| Transactions | 203 769 |
| Arêtes | 234 355 |
| `unknown` | 157 205 (environ 77,1 %) |
| Classe `2` | 42 019 (environ 20,6 %) |
| Classe `1` | 4 545 (environ 2,2 %) |
| Transactions étiquetées | 46 564, dont environ 9,8 % de classe `1` |
| Fichier des attributs | 689,7 Mo, sans en-tête, **167 colonnes** : `txId`, pas de temps, puis 165 attributs |
| Pas de temps | De **1 à 49**, 49 valeurs distinctes |

Correspondance des classes **[à confirmer]** : `1` = illicite et `2` = licite d'après la description du jeu (page Kaggle et Weber et al.). Répartition des 165 attributs en 93 locaux et 72 agrégés, d'après la description du jeu **[à confirmer dans Weber et al.]**.

**Contrôle qualité de J2 (16 contrôles, 0 échec).** Les effectifs ci-dessus sont retrouvés exactement par le code. Constats : aucune valeur manquante dans les attributs, aucun `txId` en double, aucune arête orpheline, dupliquée ou bouclée, et **aucune arête entre deux pas de temps différents** : chaque pas de temps forme un graphe séparé des autres.

| | Entraînement (pas 1-34) | Test (pas 35-49) |
|---|---|---|
| Illicites | 3 462 | 1 083 |
| Licites | 26 432 | 15 587 |
| Inconnues | 106 371 | 50 834 |
| Transactions (total) | 136 265 | 67 504 |
| Part d'illicites parmi les étiquetées | environ 11,6 % | environ 6,5 % |

La proportion d'illicites baisse nettement dans le test. Un modèle aléatoire y obtiendrait une PR-AUC proche de la proportion d'illicites, soit environ 0,065. Weber et al. discutent aussi un changement de comportement dans le temps **[à relire dans l'article]**.

## 3. Questions métier

Public visé : un analyste conformité (lutte anti-blanchiment) d'une banque ou d'une plateforme d'échange.

1. Quelles transactions ressemblent aux transactions illicites connues, et avec quel niveau de confiance ?
2. L'information de structure (voisinage dans le graphe) améliore-t-elle le rappel et la précision sur la classe illicite, par rapport aux seuls attributs de la transaction ?
3. Peut-on produire des alertes en quasi temps réel sur un flux, et avec quelle latence ?
4. Que peut-on affirmer, et que ne peut-on pas affirmer, sur le flux direct sans étiquettes ?

Une alerte est un **signal de risque à examiner**, jamais une preuve de blanchiment.

## 4. Contraintes légales et éthiques

- **Loi 09-08 (protection des données personnelles).** Les adresses sont des identifiants pseudonymes : elles ne sont jamais stockées en clair (ni dans Git, ni dans les journaux, ni dans MongoDB, ni dans Streamlit). On ne conserve que des comptages ou des valeurs hachées avec un sel secret conservé dans `.env`. Les `txid` sont des identifiants publics de transactions.
- **Conditions d'utilisation des sources** : mempool.space **[à compléter]** ; Elliptic (Kaggle) **[à compléter]**. Débit sobre et en-tête `User-Agent` explicite.
- **Secrets** : `.env` jamais versionné ; changement immédiat du mot de passe en cas de fuite.
- **IA générative** : usage consigné dans `docs/usage_ia.md` et déclaré dans le rapport ; tout le code rendu est relu, exécuté et peut être expliqué en soutenance.

## 5. Architecture cible

```
Direct        : mempool.space -> producteur Python -> Kafka -> Spark Structured Streaming -> alertes MongoDB
Historique    : Elliptic -> Delta Lake (Bronze / Silver / Gold) -> entraînement des modèles
Secours       : simulateur de rejeu d'Elliptic -> Kafka (débit réglable)
Orchestration : Airflow (collecte et contrôles qualité)
Interface     : Streamlit (état de la chaîne, alertes, résultats des modèles)
```

### 5.1 Lambda ou Kappa : proposition Lambda **[à valider en équipe]**

- L'entraînement (découpage temporel, graphe complet, GCN) est un traitement **par lots** sur l'historique étiqueté : un flux ne le remplace pas.
- Le chemin temps réel ne fait qu'**appliquer** un score ou une règle sur des transactions entrantes.
- On emprunte à Kappa un principe : **un seul code de streaming**. Le simulateur de rejeu publie l'historique dans Kafka et traverse la même chaîne que le direct.

### 5.2 Conventions

- **Kafka** : clé du message = `txid` ; noms des topics, partitions et déploiement **[à décider en J3, voir section 11]** ; schéma JSON documenté dans `docs/`.
- **MongoDB** : écriture idempotente, upsert avec `_id = txid` ; rejouer un message ne crée pas de doublon.
- **Spark Structured Streaming** : l'heure d'événement est l'**heure d'ingestion par le producteur**, car les champs mesurés ne contiennent pas d'heure d'arrivée. Fenêtres et watermark **[à justifier en J4, après mesure du débit réel]**.
- **Delta Lake** : Bronze (brut, tout en texte, avec fichier d'origine et heure d'ingestion), Silver (typé, classes converties, pas de temps), Gold (`split` train/test et `est_etiquetee`). **Décision de J2 : pas de partitionnement** (203 769 transactions seulement) ; le découpage temporel se fait par filtre sur le pas de temps. Chaque script réécrit sa table en entier (mode `overwrite`) : il est idempotent.

### 5.3 Brouillon du schéma des messages (chemin direct, à finaliser en J3)

| Champ | Origine | Remarque |
|---|---|---|
| `txid` | `txid` | clé Kafka |
| `source` | producteur | `live` ou `replay` |
| `event_time` | producteur | heure d'ingestion, UTC |
| `fee`, `size`, `weight` | détail `/tx` | |
| `n_inputs`, `n_outputs` | `len(vin)`, `len(vout)` | |
| `total_in_value`, `total_out_value` | sommes des `value` | unité **[à confirmer]** |
| `parents` | `vin[].txid` | liste de `txid` publics |
| `n_in_addresses`, `n_out_addresses` | comptage de `scriptpubkey_address` | **comptages seulement**, aucune adresse stockée ; champ possiblement absent selon le type de script **[à vérifier]** |
| `is_coinbase` | `vin[].is_coinbase` | |

Le schéma doit **tolérer des champs optionnels** : le détail d'une transaction n'a pas toujours les mêmes clés (par exemple `witness` dans `vin`).

Messages de rejeu (Elliptic) : `txid`, `source = replay`, `time_step`, vecteur d'attributs. L'étiquette reste hors du flux pour l'évaluation **[à décider en J3]**.

### 5.4 Environnement d'exécution

- **Codespace GitHub** sur le dépôt du projet, configuré par `.devcontainer/devcontainer.json` et `docker/Dockerfile` (versionnés : tout poste retrouve le même environnement).
- Versions mesurées : Java 17.0.21.1, Python 3.11.13, `delta-spark` 4.5.0, `pyspark` 4.3.0 (Spark 4.3.0). Test minimal : `lakehouse/smoke_test_delta.py`. Dépendances ajoutées pour les modèles : `pandas` limité à la version 2 (PySpark ne gère pas encore pleinement pandas 3), `pyarrow`, `scikit-learn`, `torch` en version CPU.
- Organisation du code : `lakehouse/` (`config.py`, `bronze.py`, `silver.py`, `quality_checks.py`, `gold.py`) et `ml/` (`common.py`, `rf.py`, `gcn.py`, `comparer.py`). Ordre d'exécution : bronze, silver, quality_checks, gold, puis les modèles. `config.py` définit une seule fois chemins, colonnes, sens des classes et découpage temporel.
- Les CSV d'Elliptic ne sont pas dans Git (689,7 Mo pour les attributs) : à placer dans `data/raw/elliptic`.
- Incidents rencontrés et réglés : dépôt apt de Yarn à clé invalide dans l'image de base (retiré dans le Dockerfile) ; absence de `git-lfs` dans le conteneur, qui bloquait `git push` (installé).
- Kafka et Airflow seront ajoutés à partir de J3 (voir section 11).

## 6. Attributs directs : tous des proxys

Les attributs d'Elliptic sont anonymisés et leurs valeurs semblent normalisées : aucune correspondance de colonne n'est documentée avec ce qu'on calcule en direct **[à vérifier dans la description du jeu et dans Weber et al.]**. Chaque attribut ci-dessous est donc un **proxy**.

| Attribut direct | Calcul | Remarque |
|---|---|---|
| Nombre d'entrées / de sorties | `len(vin)` / `len(vout)` | même nature qu'un attribut décrit par Weber et al. (à vérifier) |
| Frais, taille, poids | `fee`, `size`, `weight` | |
| Taux de frais | `fee` / taille virtuelle | formule de la taille virtuelle **[à confirmer]** |
| Volume en entrée / en sortie | somme des `value` | unité **[à confirmer]** |
| Adresses distinctes en entrée / en sortie | comptage | seulement des comptages |
| Transactions parentes distinctes | `vin.txid` distincts | structure locale du graphe (degré entrant) |
| Création de monnaie | `is_coinbase` | |
| Agrégats sur les voisins | moyennes sur les parents | **proxy faible** : un appel de détail par parent (environ 0,8 à 0,9 requête/s mesuré) |

**Décision à valider avec l'enseignant.** Le modèle entraîné sur Elliptic n'est pas appliqué tel quel au flux direct. Le direct reçoit un score ou une règle sur proxys, présenté comme **heuristique non validée**. La performance se mesure **uniquement** sur Elliptic et sur le rejeu (qui a des étiquettes).

## 7. Protocole d'évaluation (ML)

**Découpage temporel commun à tous les modèles** (49 pas de temps, jamais de tirage aléatoire) : entraînement pas 1-34, test pas 35-49. Cette frontière est celle retenue par l'équipe **[à confirmer dans Weber et al. avant de la présenter comme leur protocole]**.

**Déroulé, identique pour chaque modèle et chaque graine :**
1. ajustement sur les pas 1-28 ;
2. validation sur les pas 29-34 : choix du **seuil de décision** (celui qui maximise le F1 de la classe illicite) et, pour le GCN, du nombre d'époques (arrêt anticipé sur la PR-AUC de validation) ;
3. entraînement final, depuis zéro, sur les pas 1-34 ;
4. test sur les pas 35-49, **une seule fois**, avec le seuil de l'étape 2.

Le test n'intervient dans aucun choix.

**Règles :**
- Transactions `unknown` exclues de l'apprentissage et de l'évaluation ; conservées dans le graphe du GCN comme voisines.
- Mêmes jeux de colonnes pour tous les modèles : `local` (93 colonnes) et `tous` (165 colonnes, locaux + agrégés).
- Métriques : F1 de la classe illicite, PR-AUC, précision et rappel, plus la matrice de confusion ; jamais l'accuracy. F1 par pas de temps du test enregistré pour mesurer la variabilité.
- Déséquilibre : pondération des classes (`balanced_subsample` pour la forêt, `pos_weight` pour le GCN), sans rééchantillonnage.
- Hyperparamètres **fixés a priori et non réglés**, identiques pour toutes les graines : forêt de 300 arbres ; GCN à 2 couches, 64 unités cachées, dropout 0,5, taux d'apprentissage 0,01, 200 époques au plus, patience de 30.
- 3 graines (0, 1, 2) ; résultats en moyenne ± écart-type, avec versions consignées dans les fichiers JSON.
- GCN : graphe non orienté avec une boucle par transaction ; **sous-graphe par plage de pas de temps** (aucune information du test ne circule vers l'entraînement) ; attributs normalisés avec les statistiques de la plage d'apprentissage.
- Comparaison principale : forêt `local` contre GCN `local` (mêmes colonnes ; la différence mesure l'apport de la structure). La forêt `tous` mesure l'apport d'agrégats de voisins fournis sous forme de colonnes.
- Aucune validation sur le flux direct : il n'a pas d'étiquettes.

**Premiers résultats (3 graines, test pas 35-49)** :

| Modèle | Colonnes | F1 illicite | PR-AUC | Précision | Rappel |
|---|---|---|---|---|---|
| forêt aléatoire | local (93) | 0.743 ± 0.022 | 0.787 ± 0.001 | 0.750 ± 0.049 | 0.739 ± 0.005 |
| forêt aléatoire | tous (165) | 0.774 ± 0.019 | 0.797 ± 0.001 | 0.824 ± 0.049 | 0.732 ± 0.005 |
| GCN | local (93) | 0.484 ± 0.005 | 0.499 ± 0.007 | 0.422 ± 0.012 | 0.569 ± 0.018 |
| GCN | tous (165) | 0.573 ± 0.011 | 0.605 ± 0.020 | 0.784 ± 0.023 | 0.452 ± 0.014 |

**Lecture prudente.** Tous les modèles sont très au-dessus du plancher de PR-AUC (environ 0,065). À colonnes égales, le GCN fait moins bien que la forêt dans ce protocole. Le GCN retient 193 à 198 époques pour un maximum de 200 (118 pour une graine de `tous`) : il est peut-être **sous-entraîné**. Avant de conclure sur l'apport du graphe, un maximum d'époques plus élevé doit être testé, choisi sur la validation et documenté **[à faire]**. Ces résultats sont **préliminaires**.

## 8. Répartition des missions et planning

| Mission | Jalons principaux | Responsable |
|---|---|---|
| Données et lakehouse (Delta Bronze / Silver / Gold) | J2 (fait) | Alae Mouline |
| Streaming : producteur, rejeu, Kafka | J3 (fait) | Alae Mouline |
| Streaming : Spark, alertes MongoDB | J4 | [à compléter] |
| Modèles (forêts aléatoires, GCN, évaluation) | J2 (fait), puis améliorations | Alae Mouline |
| Airflow | J5 | [à compléter] |
| Interface Streamlit, démonstration, documentation | J6 | [à compléter] |

Les responsables de J4 à J6 sont à compléter.

| Jalon | Contenu | État |
|---|---|---|
| J1 | Ce cahier des charges, sources testées | fait |
| J2 | Couches Bronze, Silver, Gold ; contrôles qualité ; premiers modèles | fait |
| J3 | Producteur branché sur la source et simulateur de rejeu (section 11) | fait |
| J4 | Alertes temps réel dans MongoDB ; Streamlit : page des alertes | à faire |
| J5 | DAG Airflow de collecte et de contrôle qualité ; Streamlit : état de la chaîne | à faire |
| J6 | Pipeline intégré, démonstration ; Streamlit : modèles et données | à faire |

Suivi : tableau GitHub Projects, un rapport de jalon avec tag Git (`J1` à `J6`) à chaque étape, enseignant invité comme collaborateur.

## 9. Risques et solutions de secours

| Risque | Mesure |
|---|---|
| mempool.space intermittent ou bloqué | Le rejeu d'Elliptic sert de source de secours et de démonstration |
| Le sondage sature et manque des transactions | Travailler sur un échantillon, le dire ; chercher l'abonnement WebSocket aux nouvelles transactions |
| Débit de détail limité (environ 0,8 à 0,94 requête/s) | Enrichir un sous-ensemble ; pas d'agrégats de voisins en direct |
| Aucun lien entre attributs Elliptic et attributs directs | Score heuristique sur proxys, clairement présenté ; validation uniquement sur Elliptic et le rejeu |
| GCN sous-entraîné, hyperparamètres non réglés | Tester un maximum d'époques plus élevé (choisi sur la validation) ; présenter les résultats comme préliminaires ; GCN placé après les deux forêts |
| Proportion d'illicites différente entre entraînement (environ 11,6 %) et test (environ 6,5 %) | Le dire dans le rapport ; comparer à la PR-AUC d'un modèle aléatoire (environ 0,065) ; résultats par pas de temps |
| Dérive de l'environnement (images, versions, paquets) | `devcontainer.json` et `Dockerfile` versionnés ; versions consignées en 5.4 ; `pandas` limité à la version 2 |
| Déploiement de Kafka dans le Codespace (J3) | Docker Compose en premier choix, Kafka installé localement en mode KRaft en repli (section 11) |
| Fuite de secrets ou d'adresses | `.env` ignoré par Git, hachage, relecture de `git status` avant chaque commit |
| Contribution inégale dans l'équipe | Missions écrites, GitHub Projects, historique des commits |

## 10. Points restants

- [x] Résultats `partage-mobile` et `codespace` intégrés en 2.1
- [x] Nombre de colonnes et pas de temps d'Elliptic (2.2)
- [x] Environnement d'exécution documenté (5.4)
- [x] Couches Bronze, Silver, Gold, contrôles qualité et premiers modèles (J2)
- [x] Décision sur le partitionnement Delta : aucun (5.2)
- [ ] Conditions d'utilisation de mempool.space et d'Elliptic (4) : notes dans `docs/notes_mempool_B4.md`, lecture intégrale à faire
- [x] Abonnement WebSocket aux nouvelles transactions (2.1) : documenté dans `docs/notes_mempool_B4.md`, à tester en J4
- [ ] Correspondance des classes, répartition 93 / 72 et frontière 34 / 35 du découpage, à confirmer dans Weber et al. (2.2, 7)
- [ ] Test du GCN avec un maximum d'époques plus élevé (7)
- [ ] Noms des membres chargés de J4 à J6 (8)
- [ ] Choix Lambda validé en équipe (5.1)
- [ ] Questions à l'enseignant : décision sur l'application au direct (6) et place du GCN (7)

## 11. Spécification du jalon J3 : producteur d'événements et simulateur de rejeu

**Attendu par l'énoncé (semaine 4)** : producteur d'événements branché sur la source, et simulateur de rejeu.

### 11.1 Objectif

Faire entrer des transactions dans Kafka par deux chemins qui produisent **le même format de message** : le flux direct (mempool.space) et le rejeu d'Elliptic. Un seul code de streaming (J4) lira ces deux chemins ; le champ `source` les distingue. J3 s'arrête à Kafka : Spark et MongoDB relèvent de J4.

### 11.2 Livrables

| Livrable | Contenu |
|---|---|
| Kafka opérationnel dans le Codespace | déployé de façon reproductible (11.3) |
| `docs/schema_messages.md` et un schéma JSON | contrat d'interface entre producteurs et consommateurs |
| `producer/producer_live.py` | producteur branché sur mempool.space |
| `producer/replay.py` | simulateur de rejeu d'Elliptic à débit réglable |
| Un consommateur de contrôle | lit le topic et vérifie les messages (comptage, schéma, clés) |
| README et rapport de jalon J3, tag `J3` | procédure de lancement et résultats des tests |

### 11.3 Décisions à prendre en début de J3

| Décision | Options | Proposition (à valider) |
|---|---|---|
| Déploiement de Kafka | **A** : Docker Compose dans le Codespace (nécessite la fonctionnalité Docker du conteneur de développement, à tester). **B** : Kafka installé localement en mode KRaft, sans Docker (Java est déjà présent) | A en premier choix, car Compose accueillera aussi Airflow ; B en repli si A pose problème |
| Nom du topic | un topic par source ou un topic commun | **un topic commun** (par exemple `aml-transactions`), le champ `source` distinguant direct et rejeu, ce qui réalise « un seul code de streaming » **[à décider]** |
| Partitions | 1 ou plusieurs | **3 partitions, réplication 1** (un seul broker), la clé `txid` répartissant les messages ; à justifier dans le rapport **[à décider]** |
| Bibliothèque cliente Python | `confluent-kafka`, `kafka-python` | `confluent-kafka` **[à vérifier dans le Codespace]** |
| Étiquette dans les messages de rejeu | dans le message ou à part | **à part** : l'étiquette reste dans la table Gold et se joint par `txid` à l'évaluation ; le flux n'en transporte pas |

### 11.4 Contrat d'interface

- **Clé** du message : `txid` (texte).
- **Format** : JSON, un message par transaction.
- **Champs communs** : `txid`, `source` (`live` ou `replay`), `event_time` (heure d'ingestion par le producteur, UTC).
- **Message `live`** : champs de la section 5.3 (`fee`, `size`, `weight`, `n_inputs`, `n_outputs`, `total_in_value`, `total_out_value`, `parents`, `n_in_addresses`, `n_out_addresses`, `is_coinbase`). Champs optionnels tolérés. **Aucune adresse en clair** : seulement des comptages.
- **Message `replay`** : `txid`, `source`, `event_time`, `time_step` et les 165 attributs (`local_01` à `agg_72`).
- Le schéma est versionné (champ de version) et documenté dans `docs/schema_messages.md`.

### 11.5 Producteur direct (`producer_live.py`)

- Interroge `/mempool/recent`, puis le détail `/tx/<txid>` pour un **sous-ensemble** de transactions, à un débit sobre (mesuré : environ 0,8 à 0,94 requête/s sans code 429).
- Évite de renvoyer deux fois le même `txid` ; une répétition éventuelle est de toute façon absorbée en aval (upsert avec `_id = txid`).
- Gère les erreurs réseau avec des reprises espacées ; un arrêt de la source ne doit pas arrêter le programme ; il consigne ce qu'il a manqué.
- Envoie un `User-Agent` explicite ; respecte les conditions d'utilisation **[à lire]**.
- Documente que le flux est un **échantillon** (le sondage sature) et que les attributs de voisinage ne sont pas calculés en direct (proxys, section 6).

### 11.6 Simulateur de rejeu (`replay.py`)

- Lit `gold_transactions` et publie les transactions **pas de temps par pas de temps**, dans l'ordre.
- **Options de ligne de commande** : pas de temps de début et de fin, débit en messages par seconde, éventuellement un facteur de vitesse.
- **Déterministe et relançable** : mêmes messages, même ordre ; relancer ne casse rien en aval grâce à la clé `txid`.
- Sert à développer et démontrer J4 avec des étiquettes (hors flux) : le rejeu des pas 35-49 permet de mesurer les alertes.

### 11.7 Critères de réussite (à vérifier et à consigner)

| Critère | Valeur attendue |
|---|---|
| Rejeu complet d'Elliptic | 203 769 messages, sans doublon de `txid` |
| Rejeu des pas 35-49 | 67 504 messages (16 670 étiquetées et 50 834 inconnues) |
| Rejeu des pas 1-34 | 136 265 messages |
| Clé du message | égale au `txid` dans 100 % des messages |
| Messages conformes au schéma | 100 % |
| Producteur direct | messages valides reçus par le consommateur de contrôle (mesuré : 241 messages en 300 s), 0 adresse en clair |
| Débit du rejeu | réglable ; débit effectif mesuré et consigné |
| Reproductibilité | Kafka et producteurs relançables depuis le README sur un autre poste |

### 11.8 Hors périmètre de J3

Spark Structured Streaming, fenêtres et watermark, écriture des alertes dans MongoDB (J4) ; DAG Airflow (J5) ; interface Streamlit (à partir de J4).

### 11.9 Découpage des tâches (suggestion)

| Tâche | Livrable | Dépend de |
|---|---|---|
| T1 Déployer Kafka (Compose ou KRaft) | commande de démarrage, topic créé | |
| T2 Écrire le schéma des messages | `docs/schema_messages.md` et schéma JSON | |
| T3 Producteur de rejeu | `producer/replay.py` | T1, T2 |
| T4 Producteur direct | `producer/producer_live.py` | T1, T2 |
| T5 Consommateur de contrôle et tests | comptages, conformité, rapport | T3, T4 |
| T6 Documentation, README, tag `J3` | procédure et résultats | T5 |

Chaque tâche devient une issue du tableau GitHub Projects, avec un responsable.

### 11.10 Risques propres à J3 et replis

| Risque | Repli |
|---|---|
| mempool.space inaccessible | Le rejeu suffit à valider la chaîne ; le producteur direct est testé quand l'accès revient |
| Docker indisponible dans le Codespace | Kafka local en mode KRaft |
| Messages de rejeu volumineux (165 attributs) | Mesurer le débit réel ; réduire le débit ou compresser si nécessaire |
| Écart entre direct et rejeu | Un seul schéma, un seul consommateur de contrôle, la différence portée par `source` |

### 11.11 Lien avec les critères d'évaluation

Réalisation du pipeline (30 %) : première partie de la chaîne en temps réel. Architecture et justification (15 %) : choix du topic, des partitions et de la clé. Documentation et reproductibilité (15 %) : procédure de lancement. Qualité, sécurité, conformité (10 %) : aucune adresse en clair, débit sobre.

## 12. Bilan du jalon J3

### 12.1 Livrables
- Contrat des messages (version 1) : `docs/schema_messages.md`, `docs/schema_message_tx.json`, validateur `producer/valider_jsonl.py`.
- Kafka et rejeu : `docker-compose.yml` (Kafka 4.1.2, mode KRaft), `producer/creer_topic.sh`, `producer/emetteur_kafka.py`, `producer/replay.py`, `producer/consommateur_controle.py`, `streaming/verifier_lecture_kafka.py`.
- Producteur direct : `producer/producer_live.py`, `producer/champs.py`, `producer/emetteur_fichier.py`, tests unitaires dans `tests/` (13 tests, hors ligne), notes `docs/notes_mempool_B4.md`.
- Mesures : `docs/resultats_J3_rejeu.md`, `docs/resultats_J3_integration.md`.

### 12.2 Décisions prises (section 11.3)
| Décision | Choix retenu |
|---|---|
| Déploiement de Kafka | Docker Compose, un seul nœud, mode KRaft |
| Topic | un topic commun `transactions`, le champ `source` distingue `live` et `replay` |
| Partitions | 3 partitions, réplication 1 ; clé du message = `txid` |
| Bibliothèque Python | `confluent-kafka` |
| Étiquette | jamais dans un message ; le fichier des classes n'est pas lu par le rejeu |
| Flux direct | sondage REST de `/mempool/recent` conservé ; WebSocket repoussé à J4-J6 (voir `docs/notes_mempool_B4.md`) |

### 12.3 Critères de réussite (section 11.7), mesurés dans le Codespace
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

### 12.4 Incidents et corrections
- Le contrat imposait des champs que le premier code de rejeu ignorait (`version`, `event_time`, `txid` en texte, `attributs` en objet) : le contrôle avant envoi a bloqué le rejeu, puis le code a été corrigé.
- Les deux émetteurs (fichier et Kafka) n'avaient pas la même interface ; `EmetteurKafka` a reçu la méthode `envoyer(txid, message)` et le producteur direct l'option `--sortie kafka`.
- Un exemple de test contenait de vraies adresses : il a été supprimé, et les tests utilisent des exemples fabriqués à la main. Les anciennes versions restent dans l'historique du dépôt privé.
- Le contrôle des fuites signalait à tort certains identifiants hexadécimaux commençant par `bc1` : expression corrigée.
- Le producteur direct a été réécrit : validation du message contre le schéma avant émission, réessai des transactions en échec passager (abandon après 3 échecs), attente croissante après une réponse 429, 13 tests hors ligne.
- Le rejeu lisait d'abord le CSV brut d'Elliptic ; il lit maintenant `gold_transactions` avec Spark (`--source gold`, par défaut), en ne sélectionnant que `txId`, `time_step` et les 165 attributs. Le CSV reste disponible avec `--source csv`.
- `pytest` est limité au dossier `tests/` (`pytest.ini`).

### 12.5 Limites
- Le sondage REST ne capte qu'un échantillon du flux (10 transactions par appel) ; le débit de détail reste d'environ 1 requête par seconde.
- Mesures faites depuis un seul environnement (Codespace), sur des durées courtes.

### 12.6 Points restants
- Lecture intégrale des conditions d'utilisation de mempool.space.
- Composition de l'équipe à confirmer avec l'enseignant.

## Référence

Weber, M. et al. (2019). Anti-Money Laundering in Bitcoin: Experimenting with Graph Convolutional Networks for Financial Forensics. KDD '19 Workshop on Anomaly Detection in Finance. https://arxiv.org/abs/1908.02591
