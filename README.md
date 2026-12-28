# Surveillance anti-blanchiment sur la blockchain Bitcoin

Projet fil rouge · Big Data & Applications · ENSIAS (filière IDF) · 2026-2027

## Question de recherche

Peut-on détecter les transactions illicites à partir de la structure du graphe des transactions ? Un modèle sur graphe fait-il mieux qu'un modèle tabulaire ?

## État d'avancement

| Jalon | Contenu | Statut | Responsable |
|---|---|---|---|
| J0 | Équipe et sujet | fait | Alae Mouline |
| J1 | Cahier des charges, sources testées | fait (cahier à compléter sur quelques points) | Alae Mouline |
| J2 | Couches Bronze, Silver, Gold ; contrôles qualité ; premiers modèles | fait | Alae Mouline |
| J3 | Producteur d'événements et simulateur de rejeu, Kafka | fait | Alae Mouline |
| J4 | Alertes temps réel dans MongoDB (Spark Structured Streaming) | fait sur le rejeu ; flux direct à tester | Maroua Samih |
| J5 | DAG Airflow de collecte et de contrôle qualité | fait | Asmae Graida |
| J6 | Pipeline intégré et démonstration | à faire | [à compléter] |

## Architecture

    Direct        : mempool.space -> producteur Python -> Kafka -> Spark Structured Streaming -> alertes MongoDB
    Historique    : jeu Elliptic -> Delta Lake (Bronze / Silver / Gold) -> entraînement des modèles
    Secours       : simulateur de rejeu d'Elliptic -> Kafka (débit réglable)
    Orchestration : Airflow (collecte et contrôles qualité)
    Interface     : application Streamlit (état de la chaîne, alertes, résultats des modèles)

Choix d'architecture proposé : Lambda (traitement par lots pour l'entraînement, streaming pour l'application des scores), avec un seul code de streaming pour le direct et le rejeu. Détail et justification dans `docs/cahier_des_charges.md`.

## Équipe

| Membre | Mission | Jalons |
|---|---|---|
| Alae Mouline (@alaemouline25-design) | Dépôt et environnement, sources et cahier des charges, lakehouse (Bronze, Silver, Gold), modèles, Kafka, rejeu et producteur direct | J0, J1, J2, J3 |
| Maroua Samih (@maroua24) | Alertes temps réel : job Spark Structured Streaming, score des transactions, écriture dans MongoDB, évaluation, page Streamlit des alertes | J4 |
| Asmae Graida (@AsmaeGrd) | Orchestration : DAG Airflow, contrôles des messages et des alertes, page Streamlit d'état de la chaîne | J5 |
| [à compléter] | Intégration, démonstration, interface Streamlit | J6 |

## Structure du dépôt

    .devcontainer/           configuration du Codespace
    docker/Dockerfile        image : Python 3.11, Java 17, Spark, Delta, scikit-learn, PyTorch (CPU)
    docs/                    cahier des charges, schéma des tables, rapports qualité, résultats, usage_ia.md
    data/raw/                CSV d'Elliptic (non versionnés)
    data/delta/              tables Delta (non versionnées)
    lakehouse/
        config.py            chemins, constantes, découpage temporel, session Spark
        bronze.py            copie brute des CSV (tout en texte)
        silver.py            colonnes typées et nommées, étiquettes, arêtes
        quality_checks.py    16 contrôles, rapports JSON et CSV
        gold.py              découpage train/test, tables prêtes pour le ML
        smoke_test_delta.py  test minimal de Spark et Delta
    ml/
        common.py            protocole, métriques, choix du seuil (communs à tous les modèles)
        rf.py                forêt aléatoire
        sauver_modele.py     enregistre la forêt pour le streaming (J4)
        gcn.py               GCN (PyTorch)
        comparer.py          tableau de comparaison pour le rapport
    producer/                producteur et simulateur de rejeu (J3)
    streaming/               jobs Spark Structured Streaming (J4)
    airflow/                 DAG (J5)
    app/                     interface Streamlit
    test_sources.py          test des sources : mempool.space et fichiers Elliptic (J1)
    test_sources_tx.py       test du flux mempool.space : détail, débit, rafale (J1)

## Environnement : Codespace GitHub

Le projet s'exécute dans un Codespace créé sur ce dépôt : la configuration (`.devcontainer/` et `docker/Dockerfile`) installe tout. Versions mesurées : Java 17.0.21.1, Python 3.11.13, `delta-spark` 4.5.0, `pyspark` 4.3.0.

Les CSV d'Elliptic ne sont pas dans Git. Les télécharger sur Kaggle (`ellipticco/elliptic-data-set`) et placer les 3 fichiers dans `data/raw/elliptic` :

    elliptic_txs_features.csv
    elliptic_txs_classes.csv
    elliptic_txs_edgelist.csv

Pour les secrets (J4) : créer un fichier `.env` à partir de `.env.example` (jamais versionné).

## Reproduire J2 (dans le Codespace, à la racine du dépôt)

    # Couches de données (dans cet ordre)
    python -m lakehouse.bronze
    python -m lakehouse.silver
    python -m lakehouse.quality_checks     # doit afficher : 16 contrôles, 0 échec(s)
    python -m lakehouse.gold

    # Modèles (3 graines par défaut ; --graines 0 1 2 3 4 pour en lancer plus)
    python -m ml.rf  --features local
    python -m ml.rf  --features tous
    python -m ml.gcn --features local
    python -m ml.gcn --features tous
    python -m ml.comparer                  # écrit docs/comparaison_modeles.md

Si Spark manque de mémoire : `export SPARK_DRIVER_MEMORY=6g`. Schéma des tables : `docs/schema_tables.md`.

## Reproduire J3 (Kafka, rejeu, producteur direct)

Dans le Codespace, à la racine du dépôt :

    docker compose up -d --wait
    bash producer/creer_topic.sh
    python producer/replay.py --sortie kafka --pas-min 35
    python -m producer.producer_live --sortie kafka --duree 180
    python producer/consommateur_controle.py --attendu 67504

Le dernier contrôle doit afficher `RESULTAT : OK`. Pour vider le topic avant un nouveau rejeu : `bash producer/creer_topic.sh --recreer`. Pour arrêter Kafka : `docker compose down`.

Sans Kafka : `python producer/replay.py --sortie fichier` puis `python producer/valider_jsonl.py data/sorties/rejeu.jsonl --attendu <nombre>`. Les tests unitaires : `python -m pytest -q`.

## Reproduire J4 (alertes temps réel)

Prérequis : tables Gold (J2) et topic Kafka (J3). Reconstruire le Codespace, ou : `pip install pymongo python-dotenv streamlit pytest`.

```bash
docker compose up -d --wait            # Kafka et MongoDB
bash producer/creer_topic.sh --recreer
rm -rf data/checkpoints                # obligatoire si le topic a été recréé
python -m ml.sauver_modele             # forêt aléatoire, graine 0
python -m streaming.alertes            # terminal 1, laisser tourner
```

```bash
python producer/replay.py --sortie kafka --pas-min 35            # terminal 2
python -m producer.producer_live --sortie kafka --duree 180
python -m streaming.evaluer_alertes    # écrit docs/resultats_J4_alertes.md
streamlit run app/Alertes.py
```

Avec `MONGODB_URI` vide, le MongoDB local est utilisé. Schéma des collections et choix : `docs/schema_alertes.md`.

## Reproduire J5 (orchestration Airflow)

Prérequis : les CSV d'Elliptic (J2), Kafka (J3) et les dépendances de J4. Airflow est installé à part, une seule fois :

```bash
python -m venv ~/airflow-venv
source ~/airflow-venv/bin/activate
pip install "apache-airflow==3.4.1" --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.11.txt"
```

```bash
docker compose up -d --wait            # terminal 1 : Kafka et MongoDB
source ~/airflow-venv/bin/activate
export AIRFLOW_HOME=~/airflow-home
export AIRFLOW__CORE__DAGS_FOLDER=$PWD/airflow
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__PARALLELISM=2    # machine de 8 Go
export AIRFLOW__API__WORKERS=1
airflow standalone                     # interface sur le port 8080, laisser tourner
```

```bash
python -m ml.sauver_modele             # terminal 2, après les tables Gold
python -m streaming.alertes --une-fois # crée les alertes à contrôler
streamlit run app/Etat.py              # page « état de la chaîne »
```

| DAG | Tâches | Fréquence |
|---|---|---|
| `lakehouse` | bronze, silver, contrôle qualité, gold | chaque jour (données historiques) |
| `collecte` | producteur direct 5 min, sinon rejeu de 1 000 messages | chaque heure (échantillon régulier) |
| `controle_messages` | messages Kafka puis alertes MongoDB | chaque jour |
| `test_blocage` | chaîne sur une copie altérée, l'échec est attendu | à la main |

Pour préparer `test_blocage` (une arête retirée dans une copie) :

```bash
mkdir -p /tmp/aml_test/data/raw/elliptic
ln -sf $PWD/data/raw/elliptic/elliptic_txs_features.csv /tmp/aml_test/data/raw/elliptic/
ln -sf $PWD/data/raw/elliptic/elliptic_txs_classes.csv /tmp/aml_test/data/raw/elliptic/
sed '$d' data/raw/elliptic/elliptic_txs_edgelist.csv > /tmp/aml_test/data/raw/elliptic/elliptic_txs_edgelist.csv
```

La panne de la source se simule en déclenchant `collecte` avec `panne` activé. Les doublons de messages sont comptés sans bloquer (`--tolerer-doublons`), car les alertes sont écrites avec `_id = txid`.

## Résultats

### Qualité des données (J2)

16 contrôles, 0 échec. Les valeurs mesurées en J1 sont retrouvées à l'identique.

| Mesure | Résultat |
|---|---|
| Transactions / arêtes | 203 769 / 234 355 |
| Classes brutes `unknown` / `1` / `2` | 157 205 / 4 545 / 42 019 |
| Attributs, valeurs manquantes | 165, aucune |
| Pas de temps | de 1 à 49 |
| Arêtes entre deux pas de temps différents | 0 (chaque pas de temps est un graphe séparé) |
| Arêtes dupliquées, boucles, orphelines | 0 |

### Découpage temporel et protocole (identiques pour tous les modèles)

| | Entraînement (pas 1-34) | Test (pas 35-49) |
|---|---|---|
| Illicites | 3 462 | 1 083 |
| Licites | 26 432 | 15 587 |
| Inconnues | 106 371 | 50 834 |
| Part d'illicites parmi les étiquetées | environ 11,6 % | environ 6,5 % |

Protocole : ajustement sur les pas 1-28, choix du seuil de décision (et du nombre d'époques du GCN) sur la validation, pas 29-34, entraînement final sur les pas 1-34, puis test unique sur les pas 35-49. Les transactions `unknown` ne servent ni à l'apprentissage ni à l'évaluation ; elles restent dans le graphe du GCN comme voisines. La proportion d'illicites baisse dans le test : un modèle aléatoire y aurait une PR-AUC proche de 0,065.

### Premiers résultats des modèles (3 graines, moyenne ± écart-type)

| Modèle | Colonnes d'entrée | F1 illicite | PR-AUC | Précision | Rappel |
|---|---|---|---|---|---|
| forêt aléatoire | local (93) | 0.743 ± 0.022 | 0.787 ± 0.001 | 0.750 ± 0.049 | 0.739 ± 0.005 |
| forêt aléatoire | tous (165) | 0.774 ± 0.019 | 0.797 ± 0.001 | 0.824 ± 0.049 | 0.732 ± 0.005 |
| GCN | local (93) | 0.484 ± 0.005 | 0.499 ± 0.007 | 0.422 ± 0.012 | 0.569 ± 0.018 |
| GCN | tous (165) | 0.573 ± 0.011 | 0.605 ± 0.020 | 0.784 ± 0.023 | 0.452 ± 0.014 |

**Ces résultats sont préliminaires.** Hyperparamètres fixés a priori, non réglés. Le GCN retient 193 à 198 époques pour un maximum de 200 (118 pour une graine de la variante `tous`) : il est peut-être sous-entraîné, ce qui doit être testé avant toute conclusion sur l'apport du graphe. Le sens des classes et la répartition 93 locaux / 72 agrégés sont à confirmer dans Weber et al. (2019).

### Sources du flux direct (J1)

mempool.space : accès intermittent (un timeout au premier essai), 10 transactions par appel de `/mempool/recent`, sondage souvent saturé (des transactions manquées), détail d'une transaction via `vin` et `vout` (les arêtes « parent vers transaction » sont constructibles), environ 0,8 à 0,94 requête/s sans code 429. Mesures complètes dans `docs/cahier_des_charges.md` et `docs/resultats_J1_*.json`.

### Résultats J3 (Codespace)

| Contrôle | Résultat |
|---|---|
| Rejeu complet depuis `gold_transactions` | 203 769 messages en 438 s (465 msg/s), sans doublon ; partitions : 68 045 / 68 086 / 67 638 |
| Rejeu des pas 1-34 (source CSV) | 136 265 messages en 292 s (467 msg/s) ; partitions : 45 520 / 45 343 / 45 402 |
| Rejeu des pas 35-49 (source CSV) | 67 504 messages en 147 s (460 msg/s) |
| Même topic, deux sources | 67 504 `replay` et 150 `live`, contrôle OK |
| Messages non conformes, clés différentes, doublons, fuites | 0 |
| Producteur direct seul (300 s) | 241 messages valides, 9 introuvables (404), 0 réponse 429, 0 erreur réseau, 0 abandon |
| Taille d'un message de rejeu | 5 023 octets (JSON non compressé) |

Détail : `docs/resultats_J3_rejeu.md`, `docs/resultats_J3_integration.md`.

### Résultats J4 (conteneur du projet, sur un PC)

| Contrôle | Résultat |
|---|---|
| Rejeu des pas 35-49 | 67 504 messages traités, 0 rejeté |
| Deuxième rejeu, avec arrêt brutal de Spark | 135 008 messages traités au total, 8 336 alertes avant et après |
| Précision / rappel / F1 illicite | 0,767 / 0,738 / 0,752 |
| Latence entre l'émission et l'écriture | médiane 4,0 s, 95e centile 6,8 s |
| Flux direct | non testé : mempool.space injoignable depuis ce poste |

Détail : `docs/resultats_J4_alertes.md`, `docs/schema_alertes.md`.

### Résultats J5 (Codespace, 2 cœurs, 8 Go)

| Contrôle | Résultat |
|---|---|
| DAG `lakehouse` | 4 tâches réussies en 7 min 28 s, 16 contrôles, 0 échec |
| Donnée altérée (une arête en moins) | contrôle en échec (234 354 au lieu de 234 355), gold non lancé |
| Collecte, source disponible | 250 messages en 5 min, rejeu ignoré |
| Collecte, panne simulée | 2 essais du direct en échec, rejeu réussi (10 min 46 s au total) |
| Contrôle des messages | 1 276 messages (276 `live`, 1 000 `replay`), 0 anomalie |
| Contrôle des alertes | 124 alertes, 0 anomalie |

Détail : `airflow/`, `streaming/controle_alertes.py`, `app/Etat.py`.

## Limites et points ouverts

- Les attributs d'Elliptic sont anonymisés : aucun lien documenté avec les champs calculables sur le flux direct. Tout attribut recalculé en direct est un **proxy**.
- Le flux direct n'a **pas d'étiquettes** : le modèle n'y est pas validé.
- Le sondage de `/mempool/recent` ne capte qu'un échantillon des transactions ; le graphe direct est partiel.
- Hyperparamètres non réglés ; GCN simple (2 couches, graphe non orienté) possiblement sous-entraîné.
- Proportion d'illicites différente entre entraînement (environ 11,6 %) et test (environ 6,5 %).
- Les adresses ne sont jamais stockées en clair (loi 09-08) : seulement des comptages ou des valeurs hachées.
- Conditions d'utilisation de mempool.space : lecture intégrale à faire (notes dans `docs/notes_mempool_B4.md`) ; noms des membres chargés de J4 à J6 à compléter.
- Avec 8 Go, des tâches Spark ont échoué sous Airflow : mémoire Spark limitée à 2 Go et Airflow allégé.

## Règles méthodologiques

- Découpage train/test temporel, jamais aléatoire ; même découpage, mêmes métriques et mêmes colonnes d'entrée pour tous les modèles.
- Transactions `unknown` exclues de l'apprentissage et de l'évaluation.
- Évaluation par F1 de la classe illicite et PR-AUC (avec précision et rappel), jamais l'accuracy.
- Le test n'est jamais utilisé pour choisir un seuil, un nombre d'époques ou un réglage.

## Conformité et usage de l'IA

Respect des conditions d'utilisation des sources et de la loi 09-08 (identifiants pseudonymisés). L'usage de l'IA générative est consigné dans `docs/usage_ia.md` et déclaré dans le rapport.

## Référence

Weber, M. et al. (2019). Anti-Money Laundering in Bitcoin: Experimenting with Graph Convolutional Networks for Financial Forensics. KDD '19 Workshop on Anomaly Detection in Finance. https://arxiv.org/abs/1908.02591
