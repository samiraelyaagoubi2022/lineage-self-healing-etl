# SelfHeal DataOps : pipeline de données qui se répare sans prendre de risque

Projet DataOps (ENSA Al Hoceima, module Cloud Computing, DataOps, MLOps, encadré par Pr. H. ROUTAIB) réalisé par Samira EL YAAGOUBI et Maryem QUORYCH.

Un pipeline ETL sur des données ouvertes marocaines (data.gov.ma) qui **trace** ses données, **diagnostique** ses pannes, **propose** une correction, la **fait valider** par du code, puis l'applique seul (risque faible), demande un humain (risque moyen) ou alerte (risque élevé).

> Principe directeur : **quand le système doute, il escalade.** Le LLM propose, le code valide, l'humain décide.

## Sommaire
1. [Architecture](#1-architecture)
2. [Stack](#2-stack)
3. [Fonctionnement de l'auto-réparation](#3-fonctionnement-de-lauto-réparation)
4. [Résultats](#4-résultats)
5. [Installation](#5-installation)
6. [Démonstration](#6-démonstration)
7. [Structure du dépôt](#7-structure-du-dépôt)
8. [Les données](#8-les-données)
9. [Limites](#9-limites)
10. [Dépannage](#10-dépannage)
11. [Documentation](#11-documentation)

## 1. Architecture

```
data.gov.ma (9 fichiers XLSX)
      |
      v
Airflow : ingestion_data_gov_ma  -->  DuckDB (schema raw + raw._provenance)
      |
      v
dbt : staging -> marts + tests qualité
      |                         \
      v                          v
OpenLineage -> Marquez       échec dbt
(graphe de lineage)               |
                                  v
                    Airflow : agent_reparation
   preparer (copie) -> diagnostiquer (règles) -> proposer_llm -> fusionner_llm
        -> valider (validateur indépendant) -> decider (risques.yml)
              |-- niveau 1 : appliquer -> relancer dbt -> maj référence
              |-- niveau 2 : notification Discord -> approbation (DAG approuver_reparation)
              `-- niveau 3 : escalade (alerte, production intacte)
```

## 2. Stack

| Rôle | Outil |
|---|---|
| Orchestration | Apache Airflow 2.10.5 |
| Transformation et tests | dbt-core 1.9.4, dbt-duckdb |
| Stockage | DuckDB (un fichier) |
| Lineage | OpenLineage, Marquez 0.50.0 |
| Proposition IA | LLM via API Groq (`openai/gpt-oss-120b`) |
| Notification | Webhook Discord |
| Déploiement | Docker Compose |

## 3. Fonctionnement de l'auto-réparation

**Traçabilité et impact.** Chaque tâche Airflow et chaque modèle dbt envoie ses événements à Marquez. `scripts/analyse_impact.py` lit le graphe et le manifeste dbt pour lister ce qu'une panne casse en aval, avec l'état des jobs.

**Réparateur à règles** (`scripts/reparateur.py`). Il travaille toujours sur une **copie** de la base et la compare à une base saine de référence (schéma, lignes, empreinte, valeurs). Règles : `alias` (renommage), `cast` (type), `retry` (verrou), `mapping_valeur` (libellé). Ambiguïté ou donnée perdue : il escalade.

**Proposeur LLM** (`scripts/proposeur_llm.py`). Appelé seulement quand les règles escaladent. Il répond oui/non sur des paires de colonnes à partir d'indicateurs numériques (aucune valeur de cellule envoyée). Le code construit le SQL. Toute proposition est de niveau 2 minimum.

**Validateur indépendant** (`scripts/validateur.py`). Il applique la proposition sur sa propre copie, compare lignes et empreinte à la référence, filtre le SQL (liste blanche) et lance `dbt build`.

**Politique de risque** (`dags/lineage_utils/risques.yml`) :

| Niveau | Cas | Action |
|---|---|---|
| 1 | colonne renommée, type modifié, verrou transitoire | réparation automatique, relance dbt |
| 2 | libellés de valeurs, proposition du LLM | notification Discord, approbation humaine |
| 3 | colonne supprimée, lignes perdues, empreinte falsifiée, donnée perdue | refus de réparer, alerte |

**Déclenchement automatique.** Un échec dbt (nœuds en erreur) lance `agent_reparation` via `notifier_echec`, jamais pour lui-même, jamais en double.

## 4. Résultats

| Mesure | Résultat |
|---|---|
| Analyse d'impact, 3 changements simulés (prédiction vs vrai `dbt build` sur copie) | **0 nœud omis** ; prédiction exacte sur table brute (20/20), périmètre maximal sinon (76 % et 77 %) |
| 20 pannes écrites à la main | 20/20 conformes, 0 fausse réparation |
| 60 pannes générées aléatoirement (graines 7 et 11) | **0 fausse réparation** |
| LLM + validateur (3 cas x 3 essais) | 0 mauvaise réparation validée sur 9 runs |
| DAG de bout en bout | niveau 1 réparé, niveau 2 approuvé après notification, refus testé, niveau 3 escaladé |

Détail, réserves et chronologie : `NOTES.md`. Rapport : `docs/Rapport_DataOps.pdf`.

## 5. Installation

Prérequis : Docker Desktop (au moins 6 Go de RAM alloués), Git. PowerShell sous Windows.

```powershell
git clone <url-du-depot>
cd projet-lineage
copy .env.example .env      # puis renseigner LLM_KEY et NOTIF_WEBHOOK (facultatifs)
docker compose up -d --build
docker compose ps           # 5 conteneurs attendus
```

Sans `LLM_KEY` : aucune proposition LLM, les règles et l'escalade fonctionnent seules. Sans `NOTIF_WEBHOOK` : le message est affiché dans les logs.

| Service | Adresse |
|---|---|
| Airflow | http://localhost:8080 (`admin` / `admin`, usage local uniquement) |
| Marquez | http://localhost:3000 (namespace `projet`) |

Première utilisation : déclenchez le DAG `ingestion_data_gov_ma` (Trigger DAG w/ config, un nom de table par ligne, voir section 8), puis `pipeline_education_sante`. Créez ensuite la référence saine :

```powershell
docker compose exec airflow cp /opt/airflow/warehouse/lineage.duckdb /opt/airflow/warehouse/reference.duckdb
docker compose exec airflow cp /opt/airflow/warehouse/lineage.duckdb /opt/airflow/warehouse/lineage.backup.duckdb
```

## 6. Démonstration

Toujours restaurer la base avant, et **ne rien lancer sur la base pendant un run** (DuckDB n'a qu'un écrivain).

```powershell
docker compose exec airflow mkdir -p /tmp/banc
docker compose cp banc\pannes.yml airflow:/tmp/banc/pannes.yml
docker compose cp banc\caches\pannes_cachees.yml airflow:/tmp/banc/pannes_cachees.yml
```

**Niveau 1, réparation automatique (P01) :**
```powershell
Get-Content scripts\injecter_panne.py | docker compose exec -T airflow python - P01
docker compose exec airflow cp /opt/airflow/warehouse/banc/essai.duckdb /opt/airflow/warehouse/lineage.duckdb
docker compose exec airflow airflow dags trigger dbt_build
```
`dbt_build` échoue, `agent_reparation` démarre seul (environ 1 s), répare, relance dbt.

**Niveau 2, approbation :** renommage opaque `LL_PROV` en `CHAMP_A_D04` sur `education_qualifiant_public_2026`. Le message Discord donne l'étiquette `AR_...` ; dans Airflow, déclenchez `approuver_reparation` (Trigger DAG w/ config : `etiquette`, `approuve`).

**Niveau 3, escalade (P07) :** colonne supprimée, le DAG échoue volontairement (« ESCALADE a un humain »), la production reste intacte.

Restauration :
```powershell
docker compose exec airflow bash -c "rm -f /opt/airflow/warehouse/approbations/* /opt/airflow/warehouse/lineage.duckdb.wal"
docker compose exec airflow cp /opt/airflow/warehouse/lineage.backup.duckdb /opt/airflow/warehouse/lineage.duckdb
docker compose exec airflow cp /opt/airflow/warehouse/lineage.backup.duckdb /opt/airflow/warehouse/reference.duckdb
```

Tests : `scripts/test_risques.py`, `test_decision_dag.py`, `test_proposition.py`, `test_validateur.py`, `comparer_reparations.py`, `evaluer_pannes.py` (se lancent avec `Get-Content scripts\<fichier> | docker compose exec -T airflow python -`).

## 7. Structure du dépôt

```
dags/                 ingestion, pipeline, agent_reparation, approuver_reparation
dags/lineage_utils/   politique (risques.yml), notification, déclenchement
dbt/                  modèles staging et marts, seed, tests
scripts/              réparateur, validateur, proposeur LLM, banc de pannes, analyse d'impact
banc/                 pannes écrites à la main, journaux de réparation
data/                 pannes générées, rapports d'impact, fiches de provenance
docs/                 analyses d'impact, rapport, images
airflow/Dockerfile    image Airflow + venv dbt
docker-compose.yml    5 conteneurs
NOTES.md              journal détaillé et réserves
```

## 8. Les données

9 fichiers XLSX de data.gov.ma (éducation 2023 et 2026, hôpitaux 2025), détail et empreintes dans `docs/provenance.md`. Licence déclarée : ODbL (attribution requise). L'ingestion ne renomme rien : la dérive de schéma 2023 (`REGION`, `PROVINCE`, `COMMUNE`) / 2026 (`LL_REG`, `LL_PROV`, `LL_COM`) fournit de vraies pannes. Les tables brutes sont dans `raw`, chaque ligne porte `_sha256` et `_version`, et `raw._provenance` garde l'URL, l'empreinte et la date.

## 9. Limites

- Les pannes sont **injectées**, pas réelles, et le générateur reflète nos propres idées.
- La base saine est une référence unique (en production : instantané après un run vert).
- Certaines altérations ne sont pas détectées (valeurs mises en majuscules sur colonnes riches, valeurs mises à NULL) : le système répond « aucune panne » mais ne fait jamais de fausse réparation.
- LLM testé de bout en bout sur un seul renommage opaque ; modèle unique.
- Approbation via Airflow, authentification basique (`admin/admin`), interface non exposée.
- Promotion par remplacement du fichier `lineage.duckdb`, pas de retour arrière automatique.
- Marquez ne voit pas le seed `dim_region` : l'analyse d'impact s'appuie alors sur dbt.

## 10. Dépannage

| Symptôme | Cause et solution |
|---|---|
| `service "airflow" is not running` | webserver trop lent au démarrage : `docker compose up -d airflow`, attendre 3 min |
| `Could not set lock` | un autre processus écrit dans DuckDB : attendre la fin du run |
| Run `queued` sans démarrer | DAG en pause : `airflow dags unpause <dag>` |
| `panne introuvable` | `/tmp` vidé : recopier les YAML (section 6) |
| Étiquette inconnue à l'approbation | attendre que le capteur soit en `up_for_reschedule` |

## 11. Documentation

`NOTES.md` (journal, réserves, incidents), `docs/analyse_impact_j9.md`, `docs/rapport_changements_simules_j9.md`, `docs/provenance.md`, `data/provenance/`.

Projet pédagogique. Licence du code : à préciser. Données : ODbL (data.gov.ma).
