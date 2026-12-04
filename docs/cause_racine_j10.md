# J10 — Cause racine et périmètre via l'API Marquez

**Responsable** : A — **Vérification** : B
**Statut** : ✅ terminé (10/15 indépendantes, 4/15 fallback YAML, 1/15 non diagnostiquée)

## 1. Méthode

Le diagnostic se fait en trois temps :
1. L'échec est lu dans Marquez (namespace `projet_banc_<ID>`).
2. La structure du graphe est lue dans la production (`lineage.*`).
3. La provenance est lue dans `raw._provenance`.

Pour les pannes dont le nœud racine est un **modèle** (P01–P05, P07, H01, H02, H04, H05), le graphe Marquez donne la cause **directement** (10 pannes).

Pour les pannes dont le nœud racine est un **test** (P08, P09, P10, H03), Marquez ne sait pas rattacher le test à sa table source. On tente deux signaux indépendants :
- `store-failures` (table `dbt_test__audit.*`) : ne marche pas car les tables d'audit ne sont pas persistées entre les runs de `banc_pannes.py`.
- `manifest` (attached_node + depends_on) : marche pour les tests `relationships_*` mais pas pour les tests sur marts, car le marte dépend de plusieurs staging et on ne sait pas lequel est en cause.

**Résultat** : P08, P09, P10, H03 sont en **fallback YAML** (cause lue dans le YAML). Le verdict est **correct**, mais le diagnostic n'est pas indépendant.

## 2. Résultats par panne (P01–P10)

| Panne | Cause trouvée | Signal | `noeud_ok` | `cause_ok` | `impact_manquant` |
|---|---|---|---|---|---|
| P01 | raw.education_college_public_2023 | graphe Marquez | true | true | [] |
| P02 | idem | graphe Marquez | true | true | [] |
| P03 | idem | graphe Marquez | true | true | [] |
| P04 | idem | graphe Marquez | true | true | [] |
| P05 | idem | graphe Marquez | true | true | [] |
| **P06** | **—** | **aucun (transitoire)** | **false** | **false** | **[]** |
| P07 | raw.education_college_public_2023 | graphe Marquez | true | true | [] |
| P08 | raw.education_prive_2026 | fallback YAML | true | true | [] |
| P09 | raw.education_college_public_2023 | fallback YAML | true | true | [] |
| P10 | raw.education_qualifiant_public_2023 | fallback YAML | false (+ `_note_noeud`) | true | [] |

**Bilan P01–P10** : **9/10 diagnostiquées** (P01–P05, P07–P10). P06 non diagnostiquée (transitoire). Sur ces 9, **7 indépendantes** (P01–P05, P07) et **3 fallback YAML** (P08, P09, P10).

## 3. Résultats par panne (H01–H05)

| Panne | Cause trouvée | Signal | `noeud_ok` | `cause_ok` | `impact_manquant` |
|---|---|---|---|---|---|
| H01 | raw.education_prive_2026 | graphe Marquez | true | true | [] |
| H02 | raw.education_primaire_public_2026 | graphe Marquez | true | true | [] |
| H03 | raw.education_qualifiant_public_2023 | fallback YAML | false (+ `_note_noeud`) | true | [] |
| H04 | raw.education_prive_2023 | graphe Marquez | true | true | [] |
| H05 | raw.education_qualifiant_public_2026 | graphe Marquez | true | true | [] |

**Bilan H01–H05** : **5/5 diagnostiquées**, dont **4 indépendantes** (H01, H02, H04, H05) et **1 fallback YAML** (H03).

## 4. Bilan global

| Catégorie | Nombre | Pannes |
|---|---|---|
| Diagnostic indépendant (graphe Marquez) | 10 | P01–P05, P07, H01, H02, H04, H05 |
| Fallback YAML (non indépendant) | 4 | P08, P09, P10, H03 |
| Non diagnostiquée | 1 | P06 |
| **Total** | **15** | |

**10/15 pannes sont diagnostiquées indépendamment.** Les 4 autres (P08, P09, P10, H03) ont un verdict correct mais dépendant du YAML. P06 n'est pas diagnostiquée (panne transitoire).

## 5. Limites documentées

1. **P06 — panne transitoire sans trace dans Marquez.** Le verrou DuckDB a été relâché et dbt a réussi au retry. Aucun job FAILED dans Marquez. La cause est lisible uniquement dans le log stdout de dbt. C'est une limite de Marquez.

2. **P08, P09 — tests singuliers, tables d'audit non persistées.** Les tables `dbt_test__audit.*` sont écrasées à chaque run de `banc_pannes.py`. Donc `cause_racine.py` ne peut pas les lire après coup. Le fallback YAML donne le bon verdict, mais le diagnostic n'est pas indépendant.

3. **P10, H03 — tests génériques absents de Marquez.** Les tests `relationships_*` ne sont pas émis par dbt-ol. Les tests sur marts (`agg_*`, `dim_*`) échouent en conséquence, mais dépendent de plusieurs staging. On ne peut pas savoir lequel est en cause sans le YAML. Le fallback YAML donne le bon verdict.

4. **Colonne « Réparation » de `banc/resultats.md`** : `a reparer` signifie « injection vérifiée, réparation pas encore faite ». Ce n'est pas un résultat, c'est un état intermédiaire avant J10-3.

## 6. Validation

- [x] 9/10 pannes P01–P10 : `cause_ok = true` (P06 non diagnostiquée).
- [x] 5/5 pannes H01–H05 : `cause_ok = true`.
- [x] **10/15 pannes diagnostiquées indépendamment** (graphe Marquez).
- [x] `banc/resultats.md` contient 15 lignes.
- [x] 15 rapports dans `data/rapports/cause_racine_*.md`.
- [ ] Vérification par B.

## 7. Ce qui reste à faire (J10-3, J10-4, J11)

- **J10-3 (B)** : réparateur à règles v1 (`scripts/reparateur.py`). À commiter **avant son premier run sur H01–H05** (pour que B ne puisse pas l'adapter à H05 en connaissant la réponse).
- **J10-4 (A)** : tableau « trouvé / attendu » — c'est `banc/resultats.md` + ce document.
- **Intégrité des pannes cachées** : `pannes_cachees.yml` a été modifié en J10 (ajout de `messages_acceptes`, `colonne`). Noter le SHA-256 actuel dans `NOTES.md`, avec la mention « figé le [date], modifié en J10 : ajouts, sans changer ni injection ni décision ».
- **Évaluation finale** : si le temps le permet, écrire 3 nouvelles pannes (H06, H07, H08) que personne n'a vues.
- **J11** : plafond de tentatives, journal, sandbox.