# Cause racine : panne H03

- Date : 2026-12-04 19:57 UTC
- Namespace de l'echec : `projet_banc_H03` ; structure lue dans `duckdb:///opt/airflow/warehouse/lineage.duckdb`
- **Verdict : cause unique : raw.education_primaire_public_2023**
- Note cause : cause lue par signal independant : manifest (agg_etablissements_par_region_2023)
- Diagnostic : **independant**

## Jobs en echec (Marquez)
- `dbt-run-lineage_etl.test.lineage_etl.assert_ecart_versions_plausible : consequence`
- `dbt-run-lineage_etl.essai.marts.lineage_etl.agg_etablissements_par_region_2023.build.test : RACINE`
- `dbt-run-lineage_etl.essai.marts.lineage_etl.dim_etablissement_education.build.test : RACINE`
- `dbt-run-lineage_etl.test.lineage_etl.assert_pas_de_doublon_etablissement : consequence`
- `dbt-run-lineage_etl.essai.marts.lineage_etl.comparaison_versions_par_region.build.test : consequence`

## Cause racine
- `education_primaire_public_2023`

- Job(s) d'ingestion en amont : ['ingestion_data_gov_ma.charger_fichier.education_college_public_2023', 'ingestion_data_gov_ma.charger_fichier.education_college_public_2026', 'ingestion_data_gov_ma.charger_fichier.education_primaire_public_2023', 'ingestion_data_gov_ma.charger_fichier.education_primaire_public_2026', 'ingestion_data_gov_ma.charger_fichier.education_prive_2023', 'ingestion_data_gov_ma.charger_fichier.education_prive_2026', 'ingestion_data_gov_ma.charger_fichier.education_qualifiant_public_2023', 'ingestion_data_gov_ma.charger_fichier.education_qualifiant_public_2026']
- Fichier source : https://data.gov.ma/data/fr/dataset/4de8f7dc-c536-44e8-93a8-3efd2aca2c52/resource/f1ac441c-01e5-4a63-ab3a-e45a930b9a07/download/etab_pub_primaire_juin-2023.xlsx
- sha256 : fc32a4b01d8185c4000870de6c89e31835192228d14e0ddb0e7899e986bdf261 ; charge le 2026-11-26 23:54:45 ; run `manual__2026-11-26T23:53:17+00:00`

## Perimetre
Vu par Marquez (4) :
- `agg_etablissements_par_region_2023`
- `comparaison_versions_par_region`
- `dim_etablissement_education`
- `stg_education_primaire_public_2023`

Vu par dbt (4) :
- `agg_etablissements_par_region_2023`
- `comparaison_versions_par_region`
- `dim_etablissement_education`
- `stg_education_primaire_public_2023`

## Trouve / attendu
{"noeud_ok": false, "cause_ok": false, "impact_manquant": []}
