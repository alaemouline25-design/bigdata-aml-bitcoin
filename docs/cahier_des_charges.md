# Cahier des charges (jalon J1, mis à jour le 2026-12-12)

Projet fil rouge · Big Data & Applications · ENSIAS (filière IDF) · 2026-2027
Sujet 1 : surveillance anti-blanchiment sur la blockchain Bitcoin

> Statut : version mise à jour après le jalon J1. Les points marqués **[à compléter]** ou **[à confirmer]** attendent une lecture, une mesure ou une décision d'équipe. Aucun chiffre de ce document ne vient de l'IA : ils sont relevés dans `docs/resultats_J1_*.json` et dans les sorties des scripts.

## 1. Contexte et question de recherche

Les banques et les plateformes d'échange doivent repérer les flux liés au blanchiment de capitaux. Les transactions Bitcoin sont publiques : c'est l'une des rares sources réelles de transactions financières en accès libre.

**Question de recherche.** Peut-on détecter les transactions illicites à partir de la structure du graphe des transactions ? Un modèle sur graphe fait-il mieux qu'un modèle tabulaire ?

L'hypothèse (la structure du graphe apporte une information que les attributs locaux seuls n'apportent pas) sera **testée, pas présumée**. Les résultats de référence sont ceux de Weber et al. (2019) ; ils seront relus dans l'article avant toute comparaison chiffrée.

**Produit final.** Un pipeline de bout en bout qui fonctionne (rejeu, Kafka, Spark, MongoDB, Delta, Airflow), une interface Streamlit qui montre l'état de la chaîne, les alertes et les résultats des modèles, puis le dépôt, le rapport, la vidéo et la soutenance.

## 2. Sources de données

| Source | Rôle | Accès testé | Volumétrie mesurée | Limites constatées |
|---|---|---|---|---|
| mempool.space (REST, WebSocket) | Flux direct | Voir 2.1 | Voir 2.1 | Pas d'étiquettes ; accès intermittent ; sondage saturé |
| Elliptic (Kaggle) | Historique, entraînement | Téléchargé, 3 CSV lus, chargés dans le Codespace | Voir 2.2 | Attributs anonymisés ; 77 % de transactions `unknown` |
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

Correspondance des classes **[à confirmer]** : `1` = illicite et `2` = licite d'après la description du jeu (page Kaggle et Weber et al.). Répartition des 165 attributs en 93 locaux et 72 agrégés, d'après la description du jeu **[à confirmer dans Weber et al.]**. Le déséquilibre est réel : parmi les étiquetées, environ une sur dix est illicite.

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
- **IA générative** : usage consigné dans `docs/usage_ia.md` et déclaré dans le rapport ; chaque membre sait expliquer tout le code rendu.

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

- **Kafka** : clé du message = `txid` ; noms des topics **[à définir en J3]** ; schéma JSON documenté dans `docs/` (brouillon en 5.3).
- **MongoDB** : écriture idempotente, upsert avec `_id = txid` ; rejouer un message ne crée pas de doublon.
- **Spark Structured Streaming** : l'heure d'événement est l'**heure d'ingestion par le producteur**, car les champs mesurés ne contiennent pas d'heure d'arrivée. Fenêtres et watermark **[à justifier en J4, après mesure du débit réel]**.
- **Delta Lake** : Bronze (brut), Silver (typé, classes converties, pas de temps), Gold (tables prêtes pour le ML). Avec 203 769 transactions, un partitionnement par pas de temps n'est pas nécessaire : le découpage temporel se fait par filtre sur le pas de temps **[à confirmer en J2]**.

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

- **Codespace GitHub** sur le dépôt de l'équipe, configuré par `.devcontainer/devcontainer.json` et `docker/Dockerfile` (versionnés : tout membre retrouve le même environnement).
- Versions mesurées : Java 17.0.21.1, Python 3.11.13, `delta-spark` 4.5.0, `pyspark` 4.3.0 (Spark 4.3.0). Test minimal : `lakehouse/smoke_test_delta.py` (écriture et relecture d'une table Delta).
- Les CSV d'Elliptic ne sont pas dans Git (689,7 Mo pour les attributs) : chaque membre les place dans `data/raw/elliptic`.
- Incidents rencontrés et réglés : dépôt apt de Yarn à clé invalide dans l'image de base (retiré dans le Dockerfile) ; absence de `git-lfs` dans le conteneur, qui bloquait `git push` (installé).
- Kafka, MongoDB et Airflow seront ajoutés à partir de J3, probablement par Docker Compose.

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

- Découpage train/test **temporel** par pas de temps (49 pas de temps), jamais aléatoire ; frontière entre entraînement et test **[à fixer en relisant Weber et al.]**.
- Transactions `unknown` **exclues** de l'entraînement et de l'évaluation.
- Métriques : précision, rappel et F1 de la **classe illicite**, plus la matrice de confusion ; pas l'accuracy.
- Comparaison minimale : forêt aléatoire sur attributs locaux, forêt aléatoire locaux + agrégés, puis GCN. Le GCN passe après les deux forêts ; s'il manque de temps, la différence entre les deux forêts mesure déjà l'apport de l'information de voisinage **[à discuter avec l'enseignant]**.
- Graines fixées et versions consignées pour la reproductibilité.
- Aucune validation sur le flux direct : il n'a pas d'étiquettes.

## 8. Répartition des missions et planning

| Membre | Mission | Jalons principaux |
|---|---|---|
| **[à compléter]** | Données et lakehouse (Delta Bronze / Silver / Gold) | J2 |
| **[à compléter]** | Streaming (producteur, rejeu, Kafka, Spark, MongoDB) | J3, J4 |
| **[à compléter]** | Modèles (forêts aléatoires, GCN, évaluation) | J2 à J6 |
| **[à compléter]** | Airflow, interface Streamlit, documentation | J5, J6 |

| Jalon | Contenu |
|---|---|
| J1 | Ce cahier des charges, sources testées |
| J2 | Couches Bronze et Silver (ingestion par lots d'Elliptic) |
| J3 | Producteur branché sur la source et simulateur de rejeu |
| J4 | Alertes temps réel dans MongoDB ; Streamlit : page des alertes |
| J5 | DAG Airflow de collecte et de contrôle qualité ; Streamlit : état de la chaîne |
| J6 | Pipeline intégré, démonstration ; Streamlit : modèles et données |

Suivi : tableau GitHub Projects, un rapport de jalon avec tag Git (`J1` à `J6`) à chaque étape, enseignant invité comme collaborateur.

## 9. Risques et solutions de secours

| Risque | Mesure |
|---|---|
| mempool.space intermittent ou bloqué | Le rejeu d'Elliptic sert de source de secours et de démonstration |
| Le sondage sature et manque des transactions | Travailler sur un échantillon, le dire ; chercher l'abonnement WebSocket aux nouvelles transactions |
| Débit de détail limité (environ 0,8 à 0,9 requête/s) | Enrichir un sous-ensemble ; pas d'agrégats de voisins en direct |
| Aucun lien entre attributs Elliptic et attributs directs | Score heuristique sur proxys, clairement présenté ; validation uniquement sur Elliptic et le rejeu |
| Taille d'Elliptic (689,7 Mo d'attributs) et GCN gourmand | Traiter par pas de temps ou sous-échantillonner ; le GCN reste après les deux forêts |
| Dérive de l'environnement (images, versions, paquets) | `devcontainer.json` et `Dockerfile` versionnés ; versions consignées en 5.4 ; `pandas` limité à la version 2 |
| Fuite de secrets ou d'adresses | `.env` ignoré par Git, hachage, relecture de `git status` avant chaque commit |
| Contribution inégale dans l'équipe | Missions écrites, GitHub Projects, historique des commits |

## 10. Points restants

- [x] Résultats `partage-mobile` et `codespace` intégrés en 2.1
- [x] Nombre de colonnes et pas de temps d'Elliptic (2.2)
- [x] Environnement d'exécution documenté (5.4)
- [ ] Conditions d'utilisation de mempool.space et d'Elliptic (4)
- [ ] Abonnement WebSocket aux nouvelles transactions (2.1)
- [ ] Correspondance des classes et répartition 93 / 72 des attributs, à confirmer dans Weber et al. (2.2)
- [ ] Noms et missions de l'équipe (8)
- [ ] Choix Lambda validé en équipe (5.1)
- [ ] Questions à l'enseignant : décision sur l'application au direct (6) et place du GCN (7)

## Référence

Weber, M. et al. (2019). Anti-Money Laundering in Bitcoin: Experimenting with Graph Convolutional Networks for Financial Forensics. KDD '19 Workshop on Anomaly Detection in Finance. https://arxiv.org/abs/1908.02591
