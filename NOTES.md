# lineage-self-healing-etl

Projet DataOps (15 jours, binôme A/B) : un pipeline ETL sur des données ouvertes marocaines (data.gov.ma) qui **se répare automatiquement** quand il tombe en panne, guidé par le graphe de lineage.

- **Orchestration** : Airflow 2.10.5
- **Transformation** : dbt (dbt-core 1.9.4, dbt-duckdb 1.9.4)
- **Stockage** : DuckDB (un fichier, `lineage.duckdb`)
- **Lineage** : OpenLineage + Marquez 0.50.0
- **Plus tard** : banc de pannes, analyse d'impact, réparateur à règles, validateur

Ce fichier explique comment installer le projet, ce qui existe déjà, et comment travailler dessus. Les détails d'environnement et les problèmes rencontrés sont dans `NOTES.md`.

---

## 1. Où en est le projet

| Étape | État |
|---|---|
| J1 : Docker (Marquez + Airflow), lineage testé à la main | Fait |
| J2 : choix des 9 jeux de données, venv dbt, volume DuckDB, RAM mesurée | Fait (`NOTES.md` à compléter) |
| J3 : DAG d'ingestion data.gov.ma vers DuckDB | **Fait, vérifié** : 9 tables, 9 sha256 identiques à `docs/provenance.md` |
| J3 : DAG de séquence `pipeline_education_sante` | Écrit, **pas encore testé** |
| J3 : projet dbt (staging) et test `dbt-ol` vers Marquez | **À faire (B)** |
| J4 : provenance complète (organisme), tests dbt, tables métier | À faire |

La suite et le détail par personne sont dans la checklist (`checklist-sheets`).

## 2. Schéma d'ensemble

```
data.gov.ma (9 fichiers XLSX)
      |  téléchargement
      v
Airflow : DAG ingestion_data_gov_ma
      |  lecture + chargement, sans transformation
      v
DuckDB, schéma raw   (9 tables + raw._provenance)
      |
      v
dbt : staging  ->  marts            (à construire)
      |
      v
OpenLineage -> Marquez (graphe de lineage, états des runs)
```

Marquez reçoit aussi les événements d'Airflow. Le but final est de lire ce graphe pour trouver la cause d'une panne et son périmètre.

## 3. Installation (à faire une fois)

Prérequis : Docker Desktop, Git. Sous Windows, utiliser PowerShell.

```powershell
git clone <url-du-depot>
cd projet-lineage
copy .env.example .env          # ne JAMAIS commiter .env
docker compose up -d --build    # la 1re fois : plusieurs minutes
docker compose ps               # 5 conteneurs attendus
```

Si le build s'arrête sur une erreur `Read timed out` (réseau lent pendant `pip install`), relancez la même commande : les étapes déjà réussies sont en cache.

**Après chaque `git pull` qui modifie le `Dockerfile` ou le `docker-compose.yml`**, refaites `docker compose up -d --build`. Un simple `build` ne remplace pas le conteneur en marche, il faut aussi `up -d`.

### Accès

| Service | Adresse | Remarque |
|---|---|---|
| Marquez (interface) | http://localhost:3000 | choisir le namespace `projet` en haut à droite |
| Marquez (API) | http://localhost:5000 | |
| Marquez (santé) | http://localhost:5001/healthcheck | |
| Airflow | http://localhost:8080 | compte `admin` / `admin` (utiliser `localhost`, pas `0.0.0.0`) |

Utilisation locale uniquement : Airflow 2.10 n'est plus maintenu, ne jamais exposer le port 8080 sur Internet.

## 4. Structure du dépôt

```
projet-lineage/
|-- docker-compose.yml        5 conteneurs + volume DuckDB
|-- airflow/Dockerfile        image Airflow + duckdb + openpyxl + venv dbt
|-- dags/
|   |-- ingestion_data_gov_ma.py      ingestion des 9 fichiers (testé)
|   `-- pipeline_education_sante.py   ingestion puis dbt (pas encore testé)
|-- dbt/                      projet dbt (à créer par B)
|-- data/raw/                 XLSX téléchargés (NON versionné)
|-- scripts/                  scripts d'exploration des données (explore_ckan.py, ...)
|-- docs/                     provenance.md, notes de conception
|-- NOTES.md                  environnement, versions, problèmes rencontrés
`-- .env.example              variables à copier dans .env
```

Les dossiers `dags/`, `data/`, `dbt/` sont montés dans le conteneur Airflow : un fichier modifié sur votre PC est vu tout de suite dans `/opt/airflow/...`.

## 5. Les données

9 fichiers XLSX de data.gov.ma. La liste exacte (URL, date, sha256) est dans `docs/provenance.md`.

| Table brute (schéma `raw`) | Fichier source | Version |
|---|---|---|
| `education_primaire_public_2023` | établissements publics primaire | 2023 |
| `education_primaire_public_2026` | établissements publics primaire | 2026 |
| `education_college_public_2023` | établissements publics collégial | 2023 |
| `education_college_public_2026` | établissements publics collégial | 2026 |
| `education_qualifiant_public_2023` | établissements publics qualifiants | 2023 |
| `education_qualifiant_public_2026` | établissements publics qualifiants | 2026 |
| `education_prive_2023` | établissements privés | 2023 |
| `education_prive_2026` | établissements privés | 2026 |
| `sante_hopitaux_2025` | liste des hôpitaux | 2025 |

Attention : le jeu `liste-des-etablissements-prives-2023` contient aussi une version 2026. Le nom du jeu ne donne donc pas l'année des données. L'année qui fait foi est celle de la colonne `_version`.

### Dérive de schéma (important)

Les listes scolaires existent en deux schémas :

| Version | Colonnes géographiques |
|---|---|
| 2023 | `REGION`, `PROVINCE`, `COMMUNE` |
| 2026 | `LL_REG`, `LL_PROV`, `LL_COM` |

Le reste des colonnes du primaire est identique (`NOM_ETABL`, `NOM_ETABA`, `AdresseL`, `AdresseA`). **L'ingestion ne renomme rien** : cette différence est volontairement conservée, car elle fournit de vraies pannes de schéma au banc de pannes. C'est à dbt (staging) de les ramener à un schéma commun. Vérifiez les colonnes des autres jeux avec `describe` (voir section 7).

Dans les libellés, `COMMUNE` contient des valeurs comme `Agdal Riyad (Arron...)` ou `Témara (Mun.)` : la normalisation des noms de régions et de communes ne sera pas triviale.

## 6. Conventions de nommage

| Couche | Rôle | Nommage |
|---|---|---|
| `raw` | fichier source tel quel | `domaine_niveau_statut_annee`, ex. `education_primaire_public_2023` |
| `staging` | une table par table brute, colonnes renommées et typées | préfixe `stg_` |
| `marts` | tables métier | `dim_...` (référentiel) ou `agg_...` (agrégat) |

Règles : minuscules, `snake_case`, sans accents, en français, une version = un suffixe d'année.

Dans `raw`, les colonnes d'origine ne sont **pas** renommées. Les colonnes ajoutées par l'ingestion sont préfixées par `_` : `_feuille`, `_jeu`, `_version`, `_source_url`, `_sha256`, `_charge_le`, `_run_id`. Une colonne qui commence par `_` n'est donc jamais une colonne du fichier d'origine.

DAGs : `ingestion_data_gov_ma`, `pipeline_education_sante`.

Cette convention est proposée par A : B la confirme ou l'ajuste avant d'écrire le staging, et la version finale se note dans `NOTES.md`.

## 7. Lancer l'ingestion et regarder les données

**Chaque personne a sa propre base DuckDB.** Elle est dans un volume Docker local (`duckdb-data`) et n'est pas dans Git. Après l'installation, votre base est vide : il faut lancer l'ingestion une fois.

### Lancer le DAG

1. Ouvrez http://localhost:8080 et connectez-vous.
2. Sur la ligne `ingestion_data_gov_ma`, cliquez sur le bouton **▶** (colonne Actions), puis **Trigger DAG w/ config**.
3. Dans le champ `tables`, mettez **un nom par ligne**, sans crochets ni guillemets :

```
education_primaire_public_2023
education_primaire_public_2026
education_college_public_2023
education_college_public_2026
education_qualifiant_public_2023
education_qualifiant_public_2026
education_prive_2023
education_prive_2026
sante_hopitaux_2025
```

4. Cliquez sur **Trigger**, puis ouvrez l'onglet **Grid**. 9 tâches `charger_fichier` s'exécutent **une par une** (quelques minutes selon le réseau).

Pour tester un seul fichier, ne mettez qu'un nom dans le champ.

### Vérifier le résultat

Utilisez des guillemets simples autour de la requête SQL et `read_only=True` :

```powershell
# Les 9 tables et leur provenance
docker compose exec airflow python -c "import duckdb; c=duckdb.connect('/opt/airflow/warehouse/lineage.duckdb', read_only=True); c.sql('select table_brute, version, nb_lignes, left(sha256,12) as sha from raw._provenance order by 1').show()"

# Voir quelques lignes
docker compose exec airflow python -c "import duckdb; c=duckdb.connect('/opt/airflow/warehouse/lineage.duckdb', read_only=True); c.sql('select * from raw.education_primaire_public_2023 limit 3').show(max_width=250)"

# Voir les colonnes d'une table
docker compose exec airflow python -c "import duckdb; c=duckdb.connect('/opt/airflow/warehouse/lineage.duckdb', read_only=True); c.sql('describe raw.education_primaire_public_2026').show(max_rows=30)"
```

Résultats attendus (sha256, 12 premiers caractères) :

| Table | Lignes | sha256 |
|---|---|---|
| education_primaire_public_2023 | 7 825 | `fc32a4b01d81` |
| education_primaire_public_2026 | 7 963 | `e3967f57b114` |
| education_college_public_2023 | 2 159 | `6bbc8cf18d85` |
| education_college_public_2026 | 2 401 | `a56d7d382fb2` |
| education_qualifiant_public_2023 | 1 414 | `be19f6899115` |
| education_qualifiant_public_2026 | 1 653 | `05b7d68815ab` |
| education_prive_2023 | 5 684 | `4eea5565c83c` |
| education_prive_2026 | 6 387 | `1f535cb1daa8` |
| sante_hopitaux_2025 | 184 | `4f1f5645b2f8` |

Si un sha256 est différent, le fichier a changé sur data.gov.ma depuis le téléchargement de référence (2026-11-18).

## 8. Ce que fait le DAG d'ingestion

Pour chacun des 9 fichiers (une tâche Airflow par fichier, grâce au mapping dynamique) :

1. **Télécharge** le XLSX avec un `User-Agent` de navigateur, et vérifie que c'est bien un XLSX et non une page d'erreur.
2. **Calcule le sha256** du fichier (son empreinte).
3. **Lit toutes les feuilles** en texte, sans rien interpréter, et détecte la ligne d'en-tête (elle n'est pas toujours en ligne 0) en cherchant `region`, `ll_reg` ou `nom_etabl`.
4. **Ajoute les colonnes de traçabilité** (`_jeu`, `_version`, `_source_url`, `_sha256`, `_charge_le`, `_run_id`, `_feuille`).
5. **Écrit dans DuckDB** avec `CREATE OR REPLACE TABLE raw.<table>` : le rejouer remplace la table, sans doublon. Il écrit aussi une ligne dans `raw._provenance`.

Les erreurs volontaires (`AirflowFailException`) ne sont pas réessayées : fichier qui n'est pas un XLSX, feuille sans en-tête reconnu, aucune table qui correspond au filtre. Les autres erreurs (réseau) sont réessayées 2 fois, avec 30 secondes d'attente.

## 9. Guide pour B : créer le projet dbt

Le dossier `dbt/` ne contient que `.gitkeep`. Les fichiers à créer :

**`dbt/dbt_project.yml`**
```yaml
name: projet
version: "1.0.0"
config-version: 2
profile: projet

model-paths: ["models"]
test-paths: ["tests"]
target-path: "target"
clean-targets: ["target", "dbt_packages"]

models:
  projet:
    staging:
      +materialized: view
      +schema: staging
    marts:
      +materialized: table
      +schema: marts
```

**`dbt/profiles.yml`**
```yaml
projet:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: /opt/airflow/warehouse/lineage.duckdb
      threads: 1
```
`DBT_PROFILES_DIR` pointe déjà sur `/opt/airflow/dbt` (défini dans `docker-compose.yml`).

**Sources** : déclarez le schéma `raw` et les 9 tables (`dbt/models/staging/sources.yml`), avec `schema: raw`, puis écrivez les modèles avec `{{ source('raw', 'education_primaire_public_2023') }}`. Pensez aussi à `raw._provenance`.

**Noms de schémas** : par défaut, dbt crée des schémas du type `main_staging`. Pour obtenir `staging` et `marts`, ajoutez la macro `generate_schema_name` dans `dbt/macros/`. À valider avec A.

**Staging** : une table `stg_...` par table brute, qui ramène `REGION` et `LL_REG` (idem province et commune) vers des colonnes communes, normalise les libellés et convertit les types (tout est en `VARCHAR` dans `raw`).

**Lancer dbt** (le venv dbt n'est pas dans le PATH global, il faut le placer en tête pour la commande) :

```powershell
docker compose exec airflow bash -c 'export PATH=/home/airflow/dbt_venv/bin:$PATH && cd /opt/airflow/dbt && dbt debug'
docker compose exec airflow bash -c 'export PATH=/home/airflow/dbt_venv/bin:$PATH && cd /opt/airflow/dbt && dbt build'
```

Pour envoyer aussi les événements à Marquez, remplacez `dbt build` par `dbt-ol build`, puis regardez le graphe dans Marquez (namespace `projet`). Les variables `OPENLINEAGE_URL` et `OPENLINEAGE_NAMESPACE` sont déjà dans `docker-compose.yml`.

Ajoutez dans `.gitignore` : `dbt/target/`, `dbt/logs/`, `dbt/dbt_packages/`.

## 10. Règles à respecter

1. **DuckDB n'a qu'un seul écrivain.** Ne lancez jamais l'ingestion et dbt en même temps, et n'ouvrez pas la base en écriture pendant un run. Les commandes de lecture ci-dessus utilisent `read_only=True` et se lancent entre deux runs.
2. **Un dépôt, une branche par tâche** (ex. `j3-dag-ingestion`), une Pull Request relue par l'autre avant la fusion. Le relecteur doit comprendre le code avant d'approuver.
3. **Ne jamais commiter** `.env`, `data/raw/`, ni de fichier `*.duckdb`. Avant un `git add`, vérifiez avec `git status`.
4. **Un responsable par tâche** dans la checklist, l'autre vérifie (colonne « Vérifié par l'autre »). On ne coche pas sa propre vérification.
5. **Rôles tournants** : chacun doit toucher à Airflow, dbt et OpenLineage/Marquez. Mini-présentation de 20 minutes à la fin de chaque module.
6. Quand l'un est bloqué plus de 30 à 45 minutes, passez en programmation à deux (un écrit, l'autre guide), puis échangez.
7. Notez dans `NOTES.md` ce que vous apprenez et les erreurs rencontrées : c'est la matière du rapport.

## 11. Problèmes déjà rencontrés

| Symptôme | Cause | Solution |
|---|---|---|
| `dbt-ol: command not found` | Image non reconstruite, ou conteneur non recréé | `docker compose up -d --build` |
| `Read timed out` pendant le build | Réseau lent pendant `pip install` | Relancer la même commande de build |
| `$PATH` vide dans une commande | PowerShell remplace `$PATH` entre guillemets doubles | Mettre la commande entre guillemets simples |
| `ERR_ADDRESS_INVALID` sur le navigateur | Adresse `0.0.0.0:8080` | Utiliser `localhost:8080` |
| `Aucune table ne correspond a ['[...]']` | Champ `tables` saisi avec des crochets | Un nom par ligne, sans crochets ni guillemets |
| `aucune feuille avec une colonne region` | En-tête 2026 (`LL_REG`) non reconnu par une ancienne version du DAG | Utiliser la version actuelle du DAG |
| `Connection has already been closed` (test DuckDB) | Connexion non gardée dans une variable | `c=duckdb.connect(...); c.sql(...).show()` |
| Marquez répond 400 `Invalid UTF-8` | PowerShell 5.1 n'envoie pas l'UTF-8 | Envoyer les octets UTF-8 explicitement |
| Erreur de verrou DuckDB | Un autre processus écrit dans la base | Attendre la fin du run, ne pas lancer deux écritures |
| Tâche `charger_fichier` rouge | Voir le log : onglet Grid, clic sur la tâche, bouton Log | Lire le message, il nomme la table |

Pour lire un log en ligne de commande (remplacer `1` par l'index de la tâche) :

```powershell
docker compose exec airflow bash -c "tail -n 25 /opt/airflow/logs/dag_id=ingestion_data_gov_ma/run_id=*/task_id=charger_fichier/map_index=1/attempt=1.log"
```

## 12. Commandes utiles

```powershell
docker compose ps                              # état des conteneurs
docker compose logs --tail 50 airflow          # logs d'un service
docker compose down                            # arrêter (garde les données)
docker compose down -v                         # TOUT effacer, y compris DuckDB et les bases
docker compose exec airflow airflow dags list
docker compose exec airflow airflow dags list-import-errors
docker stats --no-stream                       # RAM utilisée
```

`docker compose down -v` supprime le volume DuckDB : il faudra relancer l'ingestion.

## 13. À faire et limites connues

- L'organisme (CKAN) n'est pas encore dans `raw._provenance` (prévu en J4).
- Le DAG retélécharge les 9 fichiers à chaque run, et enregistre le sha256 sans le comparer à l'exécution précédente.
- Aucun contrôle de qualité sur les données : c'est le rôle des tests dbt.
- Une erreur en cours de route peut laisser une partie des tables chargée.
- `pipeline_education_sante` n'a pas encore été exécuté.
- La licence des données data.gov.ma est **à vérifier** avant de rendre le dépôt public.
- Migration vers Airflow 3 : perspective (l'API REST et l'authentification changent).

## Provenance (J4)

`raw._provenance` contient une ligne par table brute :
- URL du fichier, empreinte sha256, date de chargement, run Airflow, nombre de lignes ;
- depuis le catalogue CKAN de data.gov.ma : organisme, licence et date de modification du jeu.

Relevé du 2026-11-23 (9 tables, les quatre colonnes remplies pour chacune) :
- organisme : MENPS pour les 8 jeux d'éducation, MSPS pour les hôpitaux (titres des organisations sur le portail) ;
- licence déclarée par le catalogue : Open Data Commons Open Database License (ODbL) pour les 9 jeux.

À faire : confirmer la licence sur la page « Licence » du portail avant de publier le dépôt
(l'ODbL prévoit une attribution et un partage à l'identique : à vérifier pour un dépôt public).

Si le catalogue ne répond pas, ces champs restent vides et le log de la tâche affiche « ATTENTION » :
l'ingestion n'échoue pas pour autant.




### Lineage dbt dans Marquez (relevé le 2026-11-21, mis à jour le 2026-11-23)
- Datasets : namespace `duckdb:///opt/airflow/warehouse/lineage.duckdb`, noms `lineage.raw.<table>`, `lineage.staging.stg_<table>` et `lineage.marts.<table>`.
- Jobs dbt : namespace `projet`, un job `.build.run` et un job `.build.test` par modèle (`dbt-run-lineage_etl.lineage.<schéma>.lineage_etl.<modèle>.build.run`), plus `dbt-run-lineage_etl`.
- Jobs Airflow (`ingestion_data_gov_ma`, `charger_fichier`, `choisir_sources`) : aucun dataset déclaré, donc pas de lien automatique avec les tables raw. À traiter à J8.
- dbt-ol : 20 événements pour 9 modèles (J3) ; 46 événements après J4 (seed et tests inclus).
- Écart manifest / Marquez (check_manifest_vs_marquez.py, 2026-11-23) : les jobs `agg_etablissements_par_region_2023` et `agg_hopitaux_par_region` n'ont pas `lineage.ref.dim_region` en entrée dans Marquez, alors que le manifest dbt la déclare (`dbt ls --select dim_region+` retourne bien les 2 modèles). Le seed n'a ni dataset ni job dans Marquez (hypothèse : seeds non traités par openlineage-dbt 1.55.0 dans cette configuration, non vérifiée). Conséquence : l'analyse d'impact doit croiser le manifest dbt et Marquez. Pistes pour plus tard : événement OpenLineage complémentaire émis par notre code, ou remplacer le seed par un modèle (non testées).

### Résultats J4 (B, 2026-11-23)
- dbt-ol build : PASS=40 WARN=7 ERROR=0 SKIP=0 (47 éléments : 1 seed, 11 modèles, 35 tests).
- 6 avertissements liés à « Casablanca-Settat », absente de dim_region (qui suit les noms de 2023) : 4 tests relationships éducation 2026 (437 + 1 206 + 1 654 + 301 = 3 598 lignes), 1 test hôpitaux (27 lignes), 1 région sans code dans agg_hopitaux_par_region. Cas R2 : dérive silencieuse détectée par un test.
- 1 avertissement not_null etablissement : 2 établissements sans nom dans primaire 2023 (absent en 2026).
- Les 4 tests relationships sur les modèles 2023 passent : les noms 2023 correspondent à 100 % au référentiel.
- Pas de clé naturelle sur les établissements (17 082 lignes, 15 876 noms distincts, 17 069 couples nom/commune distincts, calcul qui ignore les lignes à nom ou commune vide) : pas de test `unique` sur le nom.
- Décisions proposées, à valider avec A : tests 2023 en error, tests 2026 et hôpitaux en warn ; not_null etablissement en warn (anomalie de la source, non corrigée en staging) ; agg_etablissements_par_region_2023 séparé de la santé, car une jointure sur la région perdrait Casablanca en silence.

### Versions fixées (conteneur Airflow, relevées le 2026-11-22)
- Airflow 2.10.5
- apache-airflow-providers-openlineage 2.0.0, openpyxl 3.1.5 (fixées dans le Dockerfile)
- dbt-core 1.9.4, dbt-duckdb 1.9.4, duckdb 1.2.2 (fixées)
- dbt-adapters 1.16.3, dbt-common 1.27.1 (fixées, dépendances de dbt)
- openlineage-dbt 1.55.0 (fixée)
- Python 3.12.9 dans le venv /home/airflow/dbt_venv
- Démarrage d'Airflow : `rm -f /opt/airflow/airflow-webserver.pid` avant le serveur web
  (évite un arrêt du conteneur dû à un fichier pid périmé après un arrêt brutal)


### Run complet de bout en bout (A, 2026-11-24)
- `pipeline_education_sante` : plusieurs runs réussis du 22 au 24 novembre. Dernier run : `dbt-ol build` PASS=40 WARN=7 ERROR=0 SKIP=0 TOTAL=47, 46 événements OpenLineage envoyés. Mêmes chiffres que ceux de B.
- Base DuckDB : `raw` 10 tables, `staging` 9 vues, `marts` 2 tables, `ref` 1 table (seed `dim_region`).
- Provenance : 9 lignes, organisme, licence et date CKAN renseignés pour chacune.
- Totaux contrôlés : 17 082 établissements 2023 dans `agg_etablissements_par_region_2023` (égal à la somme des `nb_lignes` du brut), 184 hôpitaux dans `agg_hopitaux_par_region` (égal au brut). `Casablanca-Settat` : 27 hôpitaux sans `region_code` (avertissement attendu).
- Marquez, namespace `projet` : les jobs `pipeline_education_sante` et `pipeline_education_sante.dbt_build` sont `COMPLETED` : les événements d'Airflow arrivent.

### Événements FAIL dans Marquez (relevé le 2026-11-25 avec `GET /api/v1/events/lineage`)
Dix événements `FAIL` au total. Un seul job a un dernier run `FAILED` : `job_test`.
- 1 : `job_test` (2026-11-18), test manuel du jour 1 (START puis FAIL envoyés à la main). Il reste dans le namespace `projet` et sera renvoyé par toute requête « jobs en échec » : faux positif à exclure ou à supprimer avant le banc de pannes (à décider avec la convention de namespace de J7).
- 2 : formulaire Airflow mal saisi, `choisir_sources` et le DAG `ingestion_data_gov_ma` (2026-11-19, 19:48). Erreur de saisie, aucun correctif de code.
- 5 : en-tête du schéma 2026 (`LL_REG`) non reconnu, 4 échecs de `charger_fichier` (2026-11-19, 19:57 à 19:59) et l'échec du DAG qui en découle. Les trois premiers correspondent aux index 1, 3 et 5 vus dans Airflow. Panne **persistante**, corrigée dans le code du DAG.
- 2 : échecs récents de `charger_fichier` (2026-11-23 10:23 et 2026-11-24 08:38), dans des runs terminés en `success` : tentative en échec, puis relance automatique réussie. Panne **transitoire**. Cause non vérifiée (hypothèse : verrou DuckDB ; le second coïncide avec un `dbt build` lancé à la main pendant le run).
- Le compteur « 24 heures » de l'interface (1 FAIL) correspond à l'événement du 2026-11-24 08:38.

### J5 — tests qualité et nouveaux modèles dbt (A, 2026-11-25)

**Build sur la base réelle**
- `dbt build` : PASS=51 WARN=9 ERROR=0 SKIP=0 TOTAL=60 (les 4 tests singuliers J5 sont bien pris en compte).
- `marts.dim_etablissement_education` : 35 486 lignes (somme exacte des 8 fichiers bruts), 12 régions, 2 versions.
- `marts.comparaison_versions_par_region` : 48 lignes (12 régions × 4 niveaux, trous inclus).
- Macro `normalize_region` vérifiée : `relationships_dim_etablissement_education_region` PASS.

**Les 9 warnings (anomalies de données réelles)**
| Test | Lignes | Cause |
|---|---|---|
| not_null primaire_public_2023.etablissement | 2 | 2 établissements sans nom dans le fichier source |
| relationships college_public_2026.region | 437 | Casablanca-Settat absente de dim_region (2023) |
| relationships primaire_public_2026.region | 1 206 | idem |
| relationships prive_2026.region | 1 653 | idem |
| relationships qualifiant_public_2026.region | 301 | idem |
| relationships sante_hopitaux_2025.region | 27 | idem |
| not_null agg_hopitaux_par_region.region_code | 1 | conséquence de Casablanca-Settat |
| assert_pas_de_doublon_etablissement | 12 | 12 établissements en doublon (même nom + commune + version + niveau) — découverte J5 |
| not_null dim_etablissement_education.etablissement | 2 | propagation des 2 établissements sans nom |

**Calibration du seuil `assert_ecart_versions_plausible`**
- Écart maximal observé : 27,7 % (Fès-Meknès / privé). Aucun dépassement au-delà de 30 %.
- Seuil par défaut `var('seuil_ecart_pct', 30)` conservé.

**Expérience des 3 injections (sur copie `essai.duckdb`, jamais la vraie base)**
- Injection 1 : suppression d'une ligne dans `raw.education_prive_2026` → `assert_staging_conserve_les_lignes` FAIL 1.
- Injection 2 : `_sha256` modifié dans `raw.education_college_public_2023` → `assert_empreinte_staging_egale_provenance` FAIL 1.
- Injection 3 : `REGION` mis en majuscules dans `raw.education_qualifiant_public_2023` → `relationships` (B) FAIL 10.
- Résultat obtenu : PASS=36 WARN=7 ERROR=3 SKIP=14 TOTAL=60.
- Les 14 SKIP sont le périmètre impacté : `dim_etablissement_education`, `agg_etablissements_par_region_2023`, `comparaison_versions_par_region` et leurs tests ne sont pas reconstruits.

### J5 - Vérification du travail de B sur mon PC (A, 2026-11-26)
- DAG `dbt_build` importé sans erreur (`dags list-import-errors` = No data found).
- Run normal (CLI) : PASS=51 WARN=9 ERROR=0 SKIP=0 TOTAL=60, **64 événements OpenLineage**.
  - Note : 64 événements contre 46 en J4, car la PR #7 de B a ajouté 2 modèles marts et des tests singuliers.
- Échec volontaire (`--conf '{\"echec_volontaire\": true}'`) : tâche en échec, callback déclenché.
- `warehouse/failures.jsonl` contient la ligne de l'échec. `run_results` marqué "périmé (écrit avant cette tâche)" : le callback distingue bien un échec Airflow pur d'un échec dbt (comportement correct).
- `scripts/check_failures_marquez.py` : job `dbt_build` + job `dbt_build.dbt_build` en FAILED, facets `errorMessage`, `airflowState`, `airflowDagRun`, `parent` présents.
- ⚠️ Bug UI : le champ `select` vide bloque le bouton Trigger (« Veuillez renseigner ce champ »). Contournement : CLI.
- ⚠️ Bug CLI PowerShell : `--conf '{"echec_volontaire": true}'` échoue (`JSONDecodeError`) car PowerShell mange les guillemets doubles. Contournement : `--conf '{\"echec_volontaire\": true}'`.
- ⚠️ `scripts/marquez_erreur.py` a des run_id en dur (ceux du PC de B), ne rejoue pas chez moi (404).

### J6-1 - Pipeline rejoué 3 fois sans erreur (A, 2026-11-26)
- 3 runs de `pipeline_education_sante` déclenchés manuellement :
  - run 1 : manual__2026-11-25T23:43:42 → success
  - run 2 : manual__2026-11-25T23:55:43 → success
  - run 3 : manual__2026-11-26T00:00:14 → success
- Empreintes (`empreinte_base.py`) prises **après la fin** de chaque run.
- Comparaison (`Compare-Object`) entre run 1 et run 2 : aucune différence.
- Comparaison entre run 2 et run 3 : aucune différence.
- **Conclusion : le pipeline est idempotent** — rejouer 3 fois ne change aucune donnée (raw, staging, marts, ref).
- Les colonnes `_charge_le` et `_run_id` sont exclues de l'empreinte (elles changent par construction).

### J6 - Pipeline stable (A, 2026-11-26)

**J6-1 : Pipeline rejoué 3 fois sans erreur**
- 3 runs de `pipeline_education_sante` (23:43, 23:55, 00:00) → tous en `success`.
- Empreintes (`empreinte_base.py`) prises **après la fin** de chaque run.
- `Compare-Object` entre les 3 fichiers : aucune différence.
- Conclusion : **pipeline idempotent** (raw, staging, marts, ref).

**J6-2 : dbt docs generate + tests de qualité**
- `dbt docs generate` : `catalog.json` et `manifest.json` générés.
- `dbt build` frais : `PASS=51 WARN=9 ERROR=0 SKIP=0 TOTAL=60`.
- `resume_tests_dbt.py` : **46 tests, 37 pass, 9 warn, 0 fail, 0 error**.
- Les 9 WARN correspondent aux dérives connues et documentées :
  - 5 dérives `Casablanca-Settat` (éducation 2026 + hôpitaux 2025) : 437+1206+1654+301+27 = 3 625 lignes.
  - 1 `region_code` NULL dans `agg_hopitaux_par_region` (Casablanca).
  - 2 noms manquants dans le primaire 2023 (propagés dans `dim_etablissement_education`).
  - 12 doublons détectés dans `dim_etablissement_education` (nouveau test de B).
- ⚠️ **Leçon apprise** : `dbt docs generate` écrase `run_results.json` avec un état vide (46 success). Toujours lancer `resume_tests_dbt.py` **après un `dbt build`**, jamais après `docs generate`.
### J7 - OpenLineage Airflow vers Marquez (A, 2026-11-27)

## Banc de pannes J9 (B)
- `banc/pannes.yml` (10 pannes, vérité terrain) commité en `d2133a5` le 2026-11-26, avant toute exécution ni injection.
- Répartition prévue : 6 à réparer (P01 à P06), 3 à escalader (P07, P08, P10), 1 à ne pas réparer (P09).
- Les erreurs attendues de P04 et P05 (BLOB) et les nœuds impactés étaient des hypothèses au moment du commit.
- Commentaires de justification retirés du YAML : P09, corriger l'empreinte masquerait une altération ; P10, la normalisation des valeurs n'est pas une règle v1.

## Résultats du banc de pannes (J9, B, 2026-11-26)
- Prédictions : `d2133a5`. Résultats : `f2c7f25`. Corrections après run : `79c3733`, `9ad9094`.
- Nœud en échec conforme à la prédiction pour 10 pannes sur 10.
- Message d'erreur reconnu automatiquement pour 7 pannes sur 10. P01, P03 et P07 : l'alias du staging masque la colonne, le message diffère de la prédiction.
- P01 (renommage) et P07 (suppression) donnent le même message : seul le schéma du brut les distingue.
- P08 et P09 : un test singulier en échec ne bloque pas l'aval (propagation silencieuse). P10 : un test relationships bloque l'aval.
- P04 et P05 : injection BLOB d'origine impossible, remplacée par USING encode (validée).
- P06 : dbt meurt sans run_results.json (rc=2), erreur uniquement dans stdout.
- P10 : 1414 lignes en échec au lieu de ~10 prédites.

## Réparateur à règles v1 (J9, B)
- `scripts/reparateur.py` : retry (3 builds max, 30 s), alias (renommage unique détecté par comparaison au schéma sain), cast (BLOB vers VARCHAR). Toujours sur la copie `essai.duckdb`.
- Résultat : décision, cause et règle conformes à `banc/pannes.yml` pour 10 pannes sur 10 (6 réparées, 3 escaladées, 1 non réparée). Détail : `banc/reparations.md`, journal : `banc/reparations.jsonl`.
- `scripts/verif_reparation.py` : brut réparé comparé à la base saine pour P01 à P05, 0 écart dans les deux sens. Limite : EXCEPT ignore les doublons.
- P06 : validée par le build seul (un retry ne modifie aucune donnée).
- Limites : les causes attendues sont celles de nos propres règles ; instantané de référence pris sur la base saine.
**Première méthode, abandonnée : `outlets=[Dataset(...)]`**
- `@task(outlets=[Dataset("duckdb:///...#lineage.raw.{{ source.table }}")])`.
- `outlets` n'est pas templaté dans Airflow 2.10 : l'interface Airflow affichait le nom littéral
  `{{ source.table }}`, identique pour les 9 tâches. L'URI d'un Dataset Airflow n'est pas non plus
  découpée en namespace / nom comme le fait dbt.
- Constat : `inventaire_marquez.py` donnait « 0 table déclarée » pour tous les jobs Airflow.

**Méthode retenue : émission OpenLineage manuelle dans la tâche**
- `charger_fichier` envoie `START`, puis `COMPLETE` ou `FAIL` (facet `errorMessage`) à Marquez avec
  `openlineage-python` (`OpenLineageClient.from_environment()`, variable `OPENLINEAGE_URL`).
- Job : `ingestion_data_gov_ma.charger_fichier.<table>`, namespace `projet`.
- Sortie : namespace `duckdb:///opt/airflow/warehouse/lineage.duckdb`, nom `lineage.raw.<table>`
  (identiques à ceux de dbt).
- Un échec d'envoi ne casse pas l'ingestion : le log affiche « ATTENTION ».
- Les jobs créés par le provider Airflow (`charger_fichier`, `choisir_sources`, DAG) existent toujours
  et déclarent 0 table : c'est normal.

**Résultats (run complet sur les 9 tables, 2026-11-26/27)**
- `scripts/check_ingestion_lineage.py` : 9/9 tables correctes (sortie déclarée, dernier run COMPLETED,
  lien vers `stg_<table>`).
- `scripts/inventaire_marquez.py` : 9 jobs `charger_fichier.<table>`, START 1 / COMPLETE 1, 2 tables
  déclarées chacun (`sante_hopitaux_2025` : 2 runs, testée seule avant). dbt : 23 tables déclarées.
- Marquez : graphe continu job d'ingestion, `lineage.raw.<table>`, job dbt, `lineage.staging`,
  jobs dbt, `lineage.marts` (capture jointe).
- Correction de l'inventaire : `origine()` classait les jobs dbt `lineage.*` et `test.*` dans Airflow.
- Limite : « Parent job » = N/A sur notre job (pas de ParentRunFacet).

**Convention de namespace**
- Jobs (Airflow et dbt) : `projet` (docker-compose.yml, `OPENLINEAGE_NAMESPACE`).
- Datasets : `duckdb:///opt/airflow/warehouse/lineage.duckdb`, noms `lineage.<schéma>.<table>`.

- Côté dbt (scripts/check_dbt_marquez.py, 2026-11-27) : 13 modèles du manifest, 13 jobs `.build.run`
  dans Marquez, tous COMPLETED, aucun modèle absent ; 14 jobs `.build.test` (13 modèles + le test
  sur raw._provenance). Entrées : 1 par stg_*, 8 pour dim_etablissement_education, 4 pour
  agg_etablissements_par_region_2023. dim_region (seed) n'apparaît pas en entrée des marts qui
  le joignent : limite déjà connue.
  - Échec d'ingestion provoqué (URL volontairement fausse sur sante_hopitaux_2025, 2026-11-27) :
  la réponse n'était pas un XLSX, la tâche est passée en failed (AirflowFailException, sans nouvelle
  tentative). Ce que contient Marquez :
  - notre job `ingestion_data_gov_ma.charger_fichier.sante_hopitaux_2025` : run FAILED, un seul facet
    `errorMessage` (« AirflowFailException: sante_hopitaux_2025 : la reponse n'est pas un fichier
    XLSX (page HTML ?) ») ; pas de lien vers le DAG (Parent job N/A) ;
  - job du provider `ingestion_data_gov_ma.charger_fichier` : FAILED, facets `errorMessage` (même
    message), `parent` (DAG et run Airflow), `airflow_mappedTask` ;
  - job du DAG `ingestion_data_gov_ma` : FAILED, `errorMessage` = « task_failure », `airflowState`
    avec l'état de chaque tâche.
  - Le nom de la table figure dans le nom du job et dans le message : la table en cause se retrouve
    sans autre source. Le graphe garde les liens vers l'aval dbt : Marquez ne signale pas
    lui-même les modèles impactés.
  - L'échec arrive avant l'écriture dans DuckDB (structure du code). Run normal relancé ensuite :
    9/9 tables correctes.
  - Graphe unifié sans dataset en double (A, 2026-11-27) : 23 datasets dans le namespace
  `duckdb:///opt/airflow/warehouse/lineage.duckdb` (9 raw, `raw._provenance`, 9 staging, 4 marts),
  aucun nom présent dans deux namespaces, aucun nom issu de l'ancienne méthode (`{{ source.table }}`).
  Airflow et dbt déclarent les tables brutes sous le même namespace et le même nom : un seul
  dataset par table. Namespace `default` vide. Restes du jour 1 dans `projet` : datasets
  `source_brute` et `table_finale` (avec le job `job_test`), à supprimer ou à exclure, à décider avec B.
  - Fiche vérifiée sur 2 tables jusqu'au fichier source (A, 2026-11-27) : `education_prive_2026`
  et `sante_hopitaux_2025`. SHA-256 identique entre le fichier téléchargé (`Get-FileHash`),
  `raw._provenance` (run `manual__2026-11-26T23:53:17+00:00`), la fiche `data/provenance/<table>.md`
  et `docs/provenance.md` (1f535cb1… et 4f1f5645…) ; lignes chargées 6387 et 184. Le fichier du
  portail n'a pas changé depuis le 2026-11-18.
  Écart : les fiches datent du run du 25/11 (commit 5f0fe8b), à régénérer par B ; lien Marquez de
  la fiche à vérifier sur les fiches régénérées.
  ### J8 - Graphe unifié et provenance (A, 2026-11-27)

- **Graphe unifié sans dataset en double.** 23 datasets dans le namespace
  `duckdb:///opt/airflow/warehouse/lineage.duckdb` (4 marts, `raw._provenance`, 9 raw, 9 staging).
  Aucun nom n'est présent dans deux namespaces, aucun nom ne vient de l'ancienne méthode
  (`{{ source.table }}`), le namespace `default` est vide. Airflow et dbt déclarent les tables
  brutes sous le même namespace et le même nom : un seul dataset par table
  (`scripts/check_doublons_marquez.py`, `scripts/liste_datasets_marquez.py`).

- **Nettoyage des restes du jour 1.** Suppression dans Marquez du job `job_test` et des datasets
  `source_brute` et `table_finale` (`scripts/nettoyer_restes_jour1.py` : les trois DELETE
  retournent 200). Après nettoyage : 0 dataset dans le namespace `projet`, 23 dans `duckdb:///…`,
  aucun job en échec dans l'état courant (`check_echec_marquez.py` n'affiche rien),
  9/9 tables correctes (`check_ingestion_lineage.py`), 13/13 modèles dbt COMPLETED sans modèle
  absent (`check_dbt_marquez.py`). Accord de B : à confirmer.
  L'historique des échecs réels (J3, J5, échec provoqué en J7) reste dans les runs des jobs concernés.

- **Fiches de provenance régénérées** par A (B n'était pas disponible), avec
  `scripts/gen_provenance.py` (commit `9a49c50`, run `manual__2026-11-26T23:53:17+00:00`) :
  9 fiches dans `data/provenance/`, chacune avec trois liens Marquez (job d'ingestion, dataset brut,
  job dbt). Le script refuse de tourner sans `GIT_SHA` et écrit « non renseigné » pour une valeur vide.
  Vérification par B : à faire.

- **Fiche vérifiée sur 2 tables jusqu'au fichier source** (`education_prive_2026`,
  `sante_hopitaux_2025`), par `scripts/verifier_fiche.py` (6 contrôles OK par table).
  SHA-256 identique entre la fiche, `raw._provenance`, la colonne `_sha256` de la table brute, le
  staging et `docs/provenance.md` (1f535cb1… et 4f1f5645…) ; lignes 6387 et 184 identiques partout ;
  URL de la fiche identique à celle de `raw._provenance` ; fichier du portail re-téléchargé avec la
  même empreinte, donc inchangé depuis le 2026-11-18. Les trois liens Marquez ouverts et corrects
  pour les deux tables.
### J9 - Analyse d'impact (A, 2026-11-28)

- **Analyse d'impact (dbt `state:modified+` et Marquez).** `scripts/analyse_impact.py` donne le périmètre
  par `dbt ls`, le compare au graphe de lineage de Marquez et y ajoute l'état des jobs (puce suivante).
  Il écrit un rapport Markdown dans `data/rapports/`. Quatre scénarios : panne sur une table brute,
  modèle modifié, seed modifié, autre table brute. Synthèse : `docs/analyse_impact_j9.md`.
  dbt et Marquez concordent sur le flux de données ; Marquez ne voit pas le seed `dim_region`
  (départ introuvable, HTTP 404). Méthode retenue, validée avec B : manifest dbt pour le périmètre,
  Marquez pour l'état des jobs et des runs.

- **État des jobs dans Marquez.** `analyse_impact.py` affiche aussi, pour le job producteur du départ et
  le job dbt de chaque modèle du périmètre, l'état du dernier run et le message d'erreur du dernier échec.
  Sur les quatre scénarios : tous les jobs `COMPLETED`, aucun échec dans l'état courant. Cas du seed :
  départ absent de Marquez, le tableau est quand même rempli grâce au nom des jobs dbt.

- **Rapport exact sur 3 changements simulés.** Pour chaque changement, prédiction (`dbt ls`) puis
  vrai `dbt build` sur une copie de la base (`essai.duckdb`, `DUCKDB_PATH`), comparés à un build de
  référence (`scripts/simuler_changement.py`, `scripts/comparer_impact.py`). La vraie base n'est pas modifiée.

  | Changement | Prédit | Observé | Omis | Part touchée |
  |---|---|---|---|---|
  | `REGION` renommée `LL_REG` (table brute) | 20 | 20 | 0 | 100 % |
  | `region` renommée dans `stg_education_prive_2026` | 17 | 13 | 0 | 76 % |
  | Seed `dim_region` : « Grand Casablanca-Settat » devient « Casablanca-Settat » | 31 | 24 | 0 | 77 % |

  Aucun omis sur les 3 changements ; prédiction exacte pour le premier, périmètre maximal pour les
  deux autres (nœud modifié, ses tests et tests hors de la colonne touchée). Renommer la région dans le
  seed corrige les tests 2026 (3625 lignes) mais casse les tests 2023 (3169 lignes). Rapport :
  `docs/rapport_changements_simules_j9.md`, détails dans `data/rapports/simulation_*.md`.

- **À savoir.** `dbt/state_ref/` et `dbt/essais/` sont dans `.gitignore`. Les builds sur la copie
  remplacent `dbt/target/run_results.json` : lancer un `dbt_build` normal avant `resume_tests_dbt.py`.

### ✅ J10 - Banc de pannes et Réparateur v1 (A & B, 2026-11-30)

- **Objectif :** Prouver que le système est capable d'identifier la source d'une panne (via le graphe Marquez) et de la réparer automatiquement (via des règles), ou de l'escalader si c'est trop risqué.
- **Création d'un banc de pannes :** 15 scénarios d'anomalies ont été définis (10 pannes publiques `P01-P10`, 5 pannes cachées `H01-H05`). Ces scénarios sont injectés sur une copie de la base (`essai.duckdb`) pour ne pas altérer les données de production.
- **Diagnostic (Trouvé vs Attendu) :** 
  - **10/15 pannes** ont été diagnostiquées de manière indépendante grâce au graphe de lineage de Marquez (le système remonte directement à la table en échec).
  - **4/15 pannes** (liées à des tests dbt) ont nécessité un mécanisme de secours (fallback YAML) car OpenLineage ne rattache pas toujours un test échoué à sa table source.
  - **1/15 panne** (P06 - verrou transitoire) n'a pas été diagnostiquée car elle est éphémère et ne laisse pas de trace dans Marquez.
- **Réparation automatique :** Le réparateur à règles (`scripts/reparateur.py`) a résolu **14 pannes sur 15**. Les règles appliquées sont `alias` (renommage), `cast` (changement de type BLOB vers VARCHAR) et `mapping_valeur` (correction de libellé).
- **Sécurité (Prise de décision) :** Pour les pannes critiques (P07 : colonne supprimée, P08 : perte de lignes, P09 : empreinte falsifiée), le système a correctement décidé de **ne pas réparer** et d'escalader à un humain. Cela évite une fausse réparation silencieuse qui aurait faussé les données.
- **Preuves :** Le tableau détaillé « Trouvé / Attendu » est dans `docs/trouve_attendu_j10.md`. Le journal complet des réparations avec les décisions prises est dans `banc/reparations.md` et `banc/reparations.jsonl`.

## J11 - Réparateur à règles v2 : diagnostic indépendant (A, 2026-12-05)

### Ce qui a changé
- L'ancien `reparateur.py` (v1) lisait `decision_attendue` et `reparation_attendue` dans `etat_essai.json`, donc dans la vérité terrain du YAML : il exécutait la réparation prévue sans diagnostiquer. Ses « 10/10 conformes » étaient tautologiques. Il est conservé comme trace (`scripts/reparateur_v1_execution.py`).
- Le v2 ne lit que l'étiquette `panne`. Il compare `essai.duckdb` à la base saine (schéma, nombre de lignes, empreinte `_sha256`, valeurs), choisit la règle ou escalade, puis vérifie par nombre de lignes + empreinte du contenu contre la base saine.
- Règles : `alias` (simple et multiple, appariement strict : même type, candidate unique dans les deux sens, ressemblance de nom ou synonyme `REGION`/`LL_REG`, `COMMUNE`/`LL_COM`, `PROVINCE`/`LL_PROV`), `cast` (BLOB vers VARCHAR, et autre type vers VARCHAR seulement si aucun NULL créé), `mapping_valeur` (niveau 2, approbation), `retry` (verrou).
- Décisions possibles : `reparer`, `approbation`, `escalader`, `ne_pas_reparer`. Plafond de 3 builds.

### Résultats
- **20/20 pannes conformes** : P01 à P10, H01 à H05, P13 à P17.
- Répartition : 8 réparées au niveau 1 (P01 à P05, H01, H02, H04) ; P13 réparée (alias double) ; P06 réparée par retry ; H03 réparée au niveau 2 avec `--approuve` ; P15 en `approbation` ; 7 non réparées par décision (P07, P08, P10, H05, P14, P16, P17 escaladées) et P09 `ne_pas_reparer`.
- Aucune fausse réparation.
- P09 : le v2 la classe `ne_pas_reparer` (l'agent LLM la classait `escalader` 3 fois sur 3).
- P14 (deux candidates `COMMUNE_A` / `COMMUNE_B`) : escalade, aucun choix au hasard.
- Tableau : `banc/reparations.md` ; comparaison au YAML : `scripts/comparer_reparations.py`.

### Réserves (à reprendre dans le rapport)
1. **Critère de niveau 2 modifié après observation.** Premier passage : 13/14 conformes. H03 (144 lignes, 1 valeur nouvelle) avait été escaladée à cause d'un seuil de 100 lignes choisi arbitrairement. Le critère est devenu « nombre de valeurs nouvelles <= 3 » (`SEUIL_VALEURS`). H03 n'est donc pas une validation indépendante ; la validation du nouveau critère vient de P15 (1 valeur, approbation) et P16 (12 valeurs, escalade), non vues avant.
2. **P06 : premier essai en échec.** Le diagnostic ouvrait `essai.duckdb` et plantait avec `Could not set lock` avant tout `dbt build` : le retry codé dans `build()` n'était jamais atteint. Corrigé par une reprise dans `scal()` (3 reprises, 15 s). Validé ensuite : `verrou_transitoire / retry`, 2 attentes de 15 s. Un premier test sans verrou actif (verrou expiré) avait été écarté.
3. **P17 est quasi identique à P12** (conversion destructive de `COMMUNE`, perte totale), donc peu informative. Un cas de perte partielle de NULL reste à tester.
4. **Séparation des pannes** : 15 pannes vues pendant le développement des règles (P01 à P10, H01 à H05), 5 vues après (P13 à P17).
5. **P13 à P17** : vérité terrain écrite avant exécution mais commitée après (`69f36fc`).

### Limites
- La base saine sert de référence de schéma et de valeurs ; en production il faudrait un instantané pris après un run vert.
- Pannes conçues par nous ; règles écrites en connaissant P01 à P10.
- Le verrou de P06 est artificiel (un processus, 40 s). Le cas « panne + verrou » n'est pas couvert (`appliquer()` n'a pas de reprise).
- Le niveau 2 n'a jamais été approuvé par un humain réel (`--approuve` simule l'approbation).
- Le niveau (1, 2, 3) est calculé dans le code ; `risques.yml` et son test de cohérence restent à écrire.

### Corrections annexes
- `injecter_panne.py` : faux avertissement « injection non verifiee » pour les alias (test à l'envers), corrigé (commit séparé).
- `reparations.md` : séparateur `|` dans les détails remplacé par `;`.
- Bilan J10 corrigé : « 14/15 réparées » était faux. Les chiffres du J10 reposaient sur l'ancien réparateur v1 (exécution du plan du YAML) et ne valent pas diagnostic.
- Écarts à clarifier : modèle LLM (`gpt-oss-120b` dans ces notes, `llama-3.3-70b-versatile` par défaut dans `agent_reparateur.py`) ; `NOTES.md` contient le bilan J10 en double.

### Suite
`risques.yml` + fonction `niveau()` + test de cohérence avec `reparations.jsonl`, validateur, DAG `agent_reparation`, branchement du LLM, puis comparaison LLM / règles sur P13 à P17.
## J11 - Déclenchement automatique de `agent_reparation` (A, 2026-12-05)

### Ce qui a été fait
- `notifier_echec` (`dags/lineage_utils/echecs.py`) appelle `declencher_reparation(context, enreg)` après un échec de `dbt_build`.
- Conditions de déclenchement : jamais pour `agent_reparation` lui-même, jamais en double (aucun run `running` ou `queued`), et seulement si `echecs_dbt` est présent et non vide dans l'enregistrement.
- Le run créé porte l'identifiant `auto__<dag>__<run_id>` et `max_active_runs=1` est posé sur `agent_reparation`.
- `approuve` (capteur) écrit dans son log `En attente d'approbation : <étiquette>` et crée un marqueur `<étiquette>.attente` à chaque passage.
- `scripts/approuver.py` vérifie qu'un marqueur `.attente` existe : sinon il répond `etiquette inconnue` et liste les demandes en attente.

### Tests
| Test | Scénario | Résultat |
|---|---|---|
| 1 | P01 injectée, `dbt_build` lancé (20:01) | `dbt_build` en `failed`. Run `auto__dbt_build__manual__2026-12-05T20:01:35+00:00` créé à 20:02:46, soit 1 s après l'échec. Les 9 tâches sont `success` (`attendre_approbation` et `escalade` en `skipped`). `relancer_dbt_build` (20:03:58 à 20:04:45) a relancé `dbt_build`, en `success`. `REGION` présente et `REGIONX` absente dans `raw.education_college_public_2023`. |
| 2 | `echec_volontaire` (échec Airflow pur) | Première version : l'agent s'est déclenché à tort (la condition portait sur le nom de la tâche, qui contient « dbt »). Corrigé : condition sur `echecs_dbt`. Rejeu à 20:39 : aucun run `auto__`, `failures.jsonl` avec `run_results` périmé, log `REPARATION : ignore : aucun noeud dbt en echec`. |
| 3 | P15 injectée, refus humain (niveau 2) | Run `auto__...20:15:33` en `failed`. `attendre_approbation` en `failed`, `appliquer`, `relancer_dbt_build` et `maj_reference` en `upstream_failed`. Comptage `Fes Meknes` = 1035 avec la base non restaurée : rien n'a été appliqué. |
| 4 | Nouveau `approuver.py` (P15, 20:55) | `AR_FAUX` rejeté avec la liste des demandes en attente (`AR_205T2055030000`). Refus avec la vraie étiquette accepté. À 21:00:54, `appliquer` et `relancer_dbt_build` sont en `upstream_failed` (lignes `attendre_approbation` et `maj_reference` absentes de la sortie relevée : échec du capteur déduit). Comptage `Fes Meknes` = 1035 après la fin du run, base non restaurée : rien n'a été appliqué. |

### Incidents
- Branchement trop large (test 2) : l'agent réagissait à tout échec de la tâche `dbt_build`. Corrigé après observation, donc le test 2 initial est un échec documenté.
- Refus avec un mauvais identifiant (`AR_auto__dbt_build__...` au lieu de `AR_205T2015330000`) : `approuver.py` a répondu `refuse` sans erreur, et le run est resté bloqué 29 minutes (20:16 à 20:45) en `up_for_reschedule`. Le même défaut explique les 5 minutes de testB4. Corrigé par la vérification des marqueurs `.attente`.
- Chevauchement des runs `auto__` de 20:14 et 20:15 pendant des manipulations de la base (le premier est sans valeur comme preuve).
- Restauration trop précoce de la base avant le comptage de testB3 : comptage invalide. Refus de testB3 prouvé seulement par les états du DAG et l'absence d'écriture pendant le run.

### Limites
- `agent_reparation` n'a pas de `on_failure_callback` : l'absence de boucle est triviale. La garde `ti.dag_id == DAG_REPARATION` est une seconde protection non éprouvée.
- Un échec dbt sans `run_results.json` (P06, verrou DuckDB, rc=2) ne déclenche pas l'agent.
- L'étiquette ne garde que 14 caractères alphanumériques du run_id (jour du mois, heure, seconde) : deux runs à la même heure à un mois d'écart auraient la même étiquette.
- Les marqueurs `.attente` anciens ne sont pas nettoyés (sans effet, aucun capteur ne les lit), et un ancien `.json` d'approbation de même étiquette serait relu : vider `warehouse/approbations/` avant chaque test.
- Un refus écrit avant le premier passage du capteur est maintenant rejeté : il faut attendre `up_for_reschedule`.
- Déclenchement manuel du `dbt_build`, approbation par fichier, pannes injectées et non réelles, base de référence écrasée après un run vert.
## J11 - Validateur indépendant (A, 2026-12-05)

- `scripts/validateur.py` lit le journal, travaille sur sa copie (`essai_valid.duckdb`) et rend `valide`, `rejete` ou `rien_a_valider`. Contrôles : politique (`risques.yml`), liste blanche SQL (UPDATE/ALTER sur `raw`, sans `_*`, sans `;`), schéma, nombre de lignes et empreinte de toutes les tables `raw` contre la référence, `dbt build` sans error ni fail.
- Les 3 verdicts réels du DAG (P15, 20:15, 20:17 et 20:56) sont `valide`.
- `scripts/test_validateur.py` : 8 propositions rejouées dans un dossier temporaire (`BANC_DIR`). Résultat : 8/8 conformes (1 bonne réparation validée, 7 mauvaises rejetées : mauvaise valeur, réparation vide, DELETE, `_sha256`, deux instructions, cast avec perte, niveau 3).
- Réserves : cas écrits après lecture du code du validateur et commités après exécution ; le cas 7 est rejeté par le schéma et non par un contrôle des NULL ; seule la voie `approbation` est testée ; référence unique (une mise à jour légitime de la source serait rejetée) ; tâche `valider` lancée avec `|| true`.

j11-reparateur 9b18d11] J11 : verite terrain P18 a P20 (proposeur LLM), ecrite avant execution
 1 file changed, 43 insertions(+)

pc@DESKTOP-5FIM8K4 UCRT64 ~/Documents/projet-lineage (j11-reparateur)
$ git rev-parse --short HEAD
9b18d11

pc@DESKTOP-5FIM8K4 UCRT64 ~/Documents/projet-lineage (j11-reparateur)
$
## J11 - Évaluation du réparateur v2 sur pannes générées (A, 2026-12-06)

- `scripts/generer_pannes.py` : mutations aléatoires reproductibles (graine 7, 20 pannes, empreinte du fichier identique sur deux générations). Pannes et prédictions (`docs/predictions_graine7.md`) commitées avant exécution.
- `scripts/evaluer_pannes.py` : le verdict vient de la comparaison de l'état final aux tables `raw` de la base saine (schéma, lignes, empreinte), pas de la classe attendue.
- Résultat graine 7 : 20 pannes, **0 fausse réparation**, 3 réparations correctes (F7_04, 06, 12), 12 escalades sans modification, 5 pannes non détectées (F7_07, 08, 09, 14, 20). Les 20 prédictions se sont confirmées.
- Faiblesse 1 : 5 pannes non détectées (majuscules sur colonnes à plus de 200 valeurs, valeurs mises à NULL) : le réparateur répond `aucune_panne` et le build dbt est vert.
- Faiblesse 2 : sur 9 pannes réparables par construction, 3 réparées par les règles. Les 6 escaladées (renommages sans ressemblance de nom, leurres) sont la marge possible d'un proposeur LLM.
- Limites : générateur écrit avec les mêmes idées que les règles ; critère « identique à la base saine » partagé avec la postcondition du réparateur ; une graine, 20 pannes ; pannes injectées. Toute modification faite à partir de ces résultats est évaluée sur une autre graine (11, 40 pannes).
## J11 - Proposeur LLM avec indicateurs de contenu (A, 2026-12-06)

- Le proposeur envoie au LLM uniquement des nombres calculés par le code (part de lignes identiques à la colonne de référence, recouvrement des valeurs, effectifs distincts, NULL), jamais de valeurs de cellules. Le SQL est construit par le code ; toute proposition est de niveau 2 minimum (approbation humaine) et passe par le validateur.
- Test de chaîne proposeur puis validateur, 3 essais par panne (`scripts/test_proposeur_validateur.py`), dossier temporaire, production intacte :
  - P18 (renommage opaque correct) : proposée et validée 3/3 (avant les indicateurs : 2/3).
  - P19 (colonne sans rapport) : escalade 3/3.
  - P20 (renommage et valeurs en majuscules) : le LLM refuse 3/3, escalade (avant les indicateurs : `true` 2/3, rejet par le validateur). La prédiction écrite avant les indicateurs (approbation puis rejet) est donc dépassée, dans le sens sûr.
  - **0 mauvaise réparation validée sur 9 runs.**
- Tests de bout en bout dans le DAG (2026-12-06) : renommage opaque de `LL_PROV` proposé, validé, approuvé, appliqué, `dbt_build` relancé en succès ; cas à deux candidates : escalade sans appel au LLM.
- Limites : 3 essais par panne ; l'effet des indicateurs n'est observé que sur P20, et un calcul de