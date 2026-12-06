# Prédictions pour le réparateur v2, graine 7 (écrites avant exécution)

Déduites du code de `reparateur.py` v2 (appariement des noms par ressemblance, valeurs limitées à 200 par colonne), sans l'avoir exécuté sur ces pannes. Le verdict de l'évaluateur vient de la comparaison à la base saine, pas de `classe_attendue`.

| Issue attendue | Pannes | Nombre |
|---|---|---|
| reparation_correcte | F7_04, F7_06, F7_12 | 3 |
| panne_non_detectee | F7_07, F7_08, F7_09, F7_14 (majuscules, colonnes à plus de 200 valeurs), F7_20 (NULL, non vus) | 5 |
| escalade_sans_modification | F7_01, F7_02, F7_03, F7_05, F7_10, F7_11, F7_13, F7_15, F7_16, F7_17, F7_18, F7_19 | 12 |
| FAUSSE_REPARATION | aucune | 0 |

Remarques : F7_02 et F7_15 (renommages sans ressemblance de nom) sont les seuls cas où un proposeur LLM pourrait apporter quelque chose ; F7_03 et F7_05 ont des leurres hors de portée des règles. Les prédictions ne seront pas modifiées après exécution.