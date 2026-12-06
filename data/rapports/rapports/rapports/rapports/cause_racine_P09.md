# Cause racine : panne P09

- Date : 2026-12-04 19:56 UTC
- Namespace de l'echec : `projet_banc_P09` ; structure lue dans `duckdb:///opt/airflow/warehouse/lineage.duckdb`
- **Verdict : cause unique : raw.education_college_public_2023**
- Note cause : FALLBACK YAML (non independant) : aucun signal run_results ni manifest n'a marche
- Diagnostic : **DEPENDANT DU YAML**

## Jobs en echec (Marquez)
- `dbt-run-lineage_etl.test.lineage_etl.assert_empreinte_staging_egale_provenance : RACINE | Got 1 result, configured to fail if != 0`
- `dbt-run-lineage_etl.essai.raw.source.lineage_etl.raw._provenance.build.test : consequence`

## Cause racine
- `education_college_public_2023`

- Job(s) d'ingestion en amont : ['ingestion_data_gov_ma.charger_fichier.education_college_public_2023', 'ingestion_data_gov_ma.charger_fichier.education_college_public_2026', 'ingestion_data_gov_ma.charger_fichier.education_primaire_public_2023', 'ingestion_data_gov_ma.charger_fichier.education_primaire_public_2026', 'ingestion_data_gov_ma.charger_fichier.education_prive_2023', 'ingestion_data_gov_ma.charger_fichier.education_prive_2026', 'ingestion_data_gov_ma.charger_fichier.education_qualifiant_public_2023', 'ingestion_data_gov_ma.charger_fichier.education_qualifiant_public_2026', 'ingestion_data_gov_ma.charger_fichier.sante_hopitaux_2025']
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
