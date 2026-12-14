| Modèle | Colonnes d'entrée | F1 illicite | PR-AUC | Précision | Rappel | Graines |
|---|---|---|---|---|---|---|
| gcn_e600_p50 | local (93) | 0.492 ± 0.009 | 0.521 ± 0.008 | 0.409 ± 0.019 | 0.620 ± 0.020 | 3 |
| gcn_e600_p50 | tous (165) | 0.589 ± 0.028 | 0.619 ± 0.012 | 0.778 ± 0.041 | 0.479 ± 0.054 | 3 |
| gcn | local (93) | 0.484 ± 0.005 | 0.499 ± 0.007 | 0.422 ± 0.012 | 0.569 ± 0.018 | 3 |
| gcn | tous (165) | 0.573 ± 0.011 | 0.605 ± 0.020 | 0.784 ± 0.023 | 0.452 ± 0.014 | 3 |
| rf | local (93) | 0.743 ± 0.022 | 0.787 ± 0.001 | 0.750 ± 0.049 | 0.739 ± 0.005 | 3 |
| rf | tous (165) | 0.774 ± 0.019 | 0.797 ± 0.001 | 0.824 ± 0.049 | 0.732 ± 0.005 | 3 |

Découpage temporel commun : entraînement pas 1-34, test pas 35-49 ; seuil choisi sur la validation (pas 29-34). Valeurs : moyenne ± écart-type sur les graines.
