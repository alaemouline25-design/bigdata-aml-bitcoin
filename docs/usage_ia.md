# Déclaration d'usage de l'IA générative

Projet fil rouge · Big Data & Applications · ENSIAS · 2026-2027

Outil utilisé : Claude (Anthropic), assistant conversationnel.

Principe : l'IA propose, je vérifie, exécute et adapte. Je dois pouvoir expliquer tout le code rendu. Les chiffres du projet proviennent de mes mesures, pas de l'IA.

## Journal (résumé)

| Date | Outil | Pour quoi | Ce que j'ai gardé / modifié |
|---|---|---|---|
| 2026-11-24 | Claude | Compréhension du pipeline, choix de l'interface Streamlit, guide Git et GitHub sous Windows | Plan général ; commandes exécutées et adaptées à mon dépôt |
| 2026-11-25 | Claude | Scripts de test des sources (`test_sources.py`, `test_sources_tx.py`) et lecture des résultats | Script initial proposé par l'IA, optimisé et étendu par moi (option `--reseau`, saturation, débit) ; chiffres relevés par moi |
| 2026-11-26 | Claude | Rédaction du README et de ce journal | Structure gardée, résultats mis à jour avec mes mesures |
| 2026-12-02 | Claude | Cahier des charges (brouillon J1) et procédure de reprise | Structure gardée, sections complétées avec mes mesures |
| 2026-12-12 | Claude | Environnement Codespace (Python, Java, Spark, Delta), dépannages (dépôt Yarn, Git LFS), mise à jour du cahier | Configuration corrigée après lecture du journal de création ; test Delta exécuté et vérifié par moi |
| 2026-12-13 | Claude | Code des couches Bronze, Silver, Gold, contrôles qualité, forêt aléatoire et GCN ; interprétation des résultats | Code exécuté sur le vrai jeu par moi ; décisions de découpage et de métriques prises par moi ; chiffres relevés dans les sorties |
| 2026-12-14 | Claude | Mise à jour du README et du cahier des charges, spécification de J3 | Structure gardée, résultats et décisions vérifiés avec mes sorties |
| 2026-12-17 | Claude | Kafka (Docker Compose), création du topic, émetteur Kafka, simulateur de rejeu, consommateur de contrôle | Code exécuté par moi sur le vrai jeu ; champs corrigés après refus du contrôle de conformité ; mesures relevées dans mes sorties |
| 2026-12-23 | Claude | Intégration des parties A et B, notes sur mempool.space, anonymisation de l'exemple de test, correctif du contrôle des fuites, clôture de J3 | Corrections vérifiées par mes tests ; tag posé après contrôle du contenu de `main` |
| 2026-12-24 | Claude | Réécriture du producteur direct (calcul des champs, boucle, tests), essais réels, mise à jour du README, du cahier des charges et des mesures de J3 | Code relu, exécuté et testé par moi ; mesures relevées dans mes sorties |
| 2026-12-26 au 28 | Claude | J5 : DAG Airflow, contrôles des messages et des alertes, page d'état, correction du producteur direct et du consommateur de contrôle, dépannage mémoire, section J5 du README | Code proposé par l'IA, exécuté et testé par moi dans le Codespace ; mesures relevées dans mes sorties |

Chaque usage significatif de l'IA est consigné ici.
