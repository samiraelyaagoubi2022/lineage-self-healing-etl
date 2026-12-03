# Cause racine : panne P10

- Date : 2026-12-03 18:24 UTC
- Namespace de l'echec : `projet_banc_P10` ; structure lue dans `duckdb:///opt/airflow/warehouse/lineage.duckdb`
- **Verdict : cause unique : raw.education_qualifiant_public_2023**
- Note cause : cause lue dans le YAML (noeud racine = test, Marquez ne rattache pas les tests)

## Jobs en echec (Marquez)
- `dbt-run-lineage_etl.test.lineage_etl.assert_ecart_versions_plausible : consequence`
- `dbt-run-lineage_etl.test.lineage_etl.assert_pas_de_doublon_etablissement : consequence`
- `dbt-run-lineage_etl.essai.marts.lineage_etl.dim_etablissement_education.build.test : RACINE`
- `dbt-run-lineage_etl.essai.marts.lineage_etl.comparaison_versions_par_region.build.test : consequence`
- `dbt-run-lineage_etl.essai.marts.lineage_etl.agg_etablissements_par_region_2023.build.test : RACINE`

## Cause racine
- `education_qualifiant_public_2023`

- Job(s) d'ingestion en amont : ['ingestion_data_gov_ma.charger_fichier.education_college_public_2023', 'ingestion_data_gov_ma.charger_fichier.education_college_public_2026', 'ingestion_data_gov_ma.charger_fichier.education_primaire_public_2023', 'ingestion_data_gov_ma.charger_fichier.education_primaire_public_2026', 'ingestion_data_gov_ma.charger_fichier.education_prive_2023', 'ingestion_data_gov_ma.charger_fichier.education_prive_2026', 'ingestion_data_gov_ma.charger_fichier.education_qualifiant_public_2023', 'ingestion_data_gov_ma.charger_fichier.education_qualifiant_public_2026']
- Fichier source : https://data.gov.ma/data/fr/dataset/17805f1b-6d88-41d5-ace9-bf0e4007e51f/resource/1e029230-76cd-4d91-995d-d15b859baf48/download/etab_pub_qualifiant_juin-2023.xlsx
- sha256 : be19f689911515d6cad676b2bc81ee58c389b5f5d67037f81a2c12d8b0d9c6ae ; charge le 2026-11-26 23:57:02 ; run `manual__2026-11-26T23:53:17+00:00`

## Perimetre
Vu par Marquez (4) :
- `agg_etablissements_par_region_2023`
- `comparaison_versions_par_region`
- `dim_etablissement_education`
- `stg_education_qualifiant_public_2023`

Vu par dbt (4) :
- `agg_etablissements_par_region_2023`
- `comparaison_versions_par_region`
- `dim_etablissement_education`
- `stg_education_qualifiant_public_2023`

## Trouve / attendu
{"noeud_ok": true, "cause_ok": true, "impact_manquant": [], "_note": "noeud non observable dans Marquez (test generique) ; valide par la cause"}
