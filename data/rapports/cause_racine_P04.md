# Cause racine : panne P04

- Date : 2026-12-03 18:22 UTC
- Namespace de l'echec : `projet_banc_P04` ; structure lue dans `duckdb:///opt/airflow/warehouse/lineage.duckdb`
- **Verdict : cause unique : raw.education_college_public_2023**
- Note cause : deduit du graphe Marquez

## Jobs en echec (Marquez)
- `dbt-run-lineage_etl.essai.marts.lineage_etl.agg_etablissements_par_region_2023.build.test : consequence`
- `dbt-run-lineage_etl.essai.marts.lineage_etl.comparaison_versions_par_region.build.test : consequence`
- `dbt-run-lineage_etl.essai.marts.lineage_etl.dim_etablissement_education.build.test : consequence`
- `dbt-run-lineage_etl.essai.staging.lineage_etl.stg_education_college_public_2023.build.test : consequence | Runtime Error in model stg_education_college_public_2023 (models/staging/stg_education_college_public_2023.sql)
  Binder Error: No function matches the given name and argument types 'trim(BLOB)'. You might need to add explicit type casts.
  	Candidate functions:
  	trim(VARCHAR) -> VARCHAR
  	trim(V`
- `dbt-run-lineage_etl.essai.raw.source.lineage_etl.raw._provenance.build.test : consequence`
- `dbt-run-lineage_etl.test.lineage_etl.assert_empreinte_staging_egale_provenance : consequence`
- `dbt-run-lineage_etl.test.lineage_etl.assert_staging_conserve_les_lignes : consequence`
- `dbt-run-lineage_etl.test.lineage_etl.assert_pas_de_doublon_etablissement : consequence`
- `dbt-run-lineage_etl.test.lineage_etl.assert_ecart_versions_plausible : consequence`
- `dbt-run-lineage_etl.essai.staging.lineage_etl.stg_education_college_public_2023.build.run : RACINE | Runtime Error in model stg_education_college_public_2023 (models/staging/stg_education_college_public_2023.sql)
  Binder Error: No function matches the given name and argument types 'trim(BLOB)'. You might need to add explicit type casts.
  	Candidate functions:
  	trim(VARCHAR) -> VARCHAR
  	trim(V`

## Cause racine
- `education_college_public_2023`

- Job(s) d'ingestion en amont : ['ingestion_data_gov_ma.charger_fichier.education_college_public_2023']
- Fichier source : https://data.gov.ma/data/fr/dataset/93f014c7-2b83-4fe9-b06b-48364bc8e8e8/resource/445627e2-b1ba-48f5-95ec-7e3aa9a1570f/download/etab_pub_collegial_juin-2023.xlsx
- sha256 : 6bbc8cf18d855a34fd9610e772c3385007e85e06082c11aa193f146d86a2d7c1 ; charge le 2026-11-26 23:55:49 ; run `manual__2026-11-26T23:53:17+00:00`

## Perimetre
Vu par Marquez (4) :
- `agg_etablissements_par_region_2023`
- `comparaison_versions_par_region`
- `dim_etablissement_education`
- `stg_education_college_public_2023`

Vu par dbt (4) :
- `agg_etablissements_par_region_2023`
- `comparaison_versions_par_region`
- `dim_etablissement_education`
- `stg_education_college_public_2023`

## Trouve / attendu
{"noeud_ok": true, "cause_ok": true, "impact_manquant": []}
