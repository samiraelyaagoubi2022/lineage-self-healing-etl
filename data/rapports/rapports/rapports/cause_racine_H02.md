# Cause racine : panne H02

- Date : 2026-12-03 18:25 UTC
- Namespace de l'echec : `projet_banc_H02` ; structure lue dans `duckdb:///opt/airflow/warehouse/lineage.duckdb`
- **Verdict : cause unique : raw.education_primaire_public_2026**
- Note cause : deduit du graphe Marquez

## Jobs en echec (Marquez)
- `dbt-run-lineage_etl.test.lineage_etl.assert_empreinte_staging_egale_provenance : consequence`
- `dbt-run-lineage_etl.test.lineage_etl.assert_staging_conserve_les_lignes : consequence`
- `dbt-run-lineage_etl.essai.marts.lineage_etl.comparaison_versions_par_region.build.test : consequence`
- `dbt-run-lineage_etl.test.lineage_etl.assert_ecart_versions_plausible : consequence`
- `dbt-run-lineage_etl.test.lineage_etl.assert_pas_de_doublon_etablissement : consequence`
- `dbt-run-lineage_etl.essai.raw.source.lineage_etl.raw._provenance.build.test : consequence`
- `dbt-run-lineage_etl.essai.staging.lineage_etl.stg_education_primaire_public_2026.build.test : consequence | Runtime Error in model stg_education_primaire_public_2026 (models/staging/stg_education_primaire_public_2026.sql)
  Binder Error: Referenced column "NOM_ETABL" not found in FROM clause!
  Candidate bindings: "NOM_ETAB", "NOM_ETABA", "LL_REG", "LL_COM"
  
  LINE 6:     trim("NOM_ETABL") as etablissem`
- `dbt-run-lineage_etl.essai.marts.lineage_etl.dim_etablissement_education.build.test : consequence`
- `dbt-run-lineage_etl.essai.staging.lineage_etl.stg_education_primaire_public_2026.build.run : RACINE | Runtime Error in model stg_education_primaire_public_2026 (models/staging/stg_education_primaire_public_2026.sql)
  Binder Error: Referenced column "NOM_ETABL" not found in FROM clause!
  Candidate bindings: "NOM_ETAB", "NOM_ETABA", "LL_REG", "LL_COM"
  
  LINE 6:     trim("NOM_ETABL") as etablissem`

## Cause racine
- `education_primaire_public_2026`

- Job(s) d'ingestion en amont : ['ingestion_data_gov_ma.charger_fichier.education_primaire_public_2026']
- Fichier source : https://data.gov.ma/data/fr/dataset/4de8f7dc-c536-44e8-93a8-3efd2aca2c52/resource/f98bdb47-19a8-4f4d-8407-ae08b56305d5/download/etablissements_publics_primaire_juillet-2026.xlsx
- sha256 : e3967f57b114c01c07e5664b01a02fab6393796af4be28fb66d59945880ab148 ; charge le 2026-11-26 23:55:25 ; run `manual__2026-11-26T23:53:17+00:00`

## Perimetre
Vu par Marquez (3) :
- `comparaison_versions_par_region`
- `dim_etablissement_education`
- `stg_education_primaire_public_2026`

Vu par dbt (3) :
- `comparaison_versions_par_region`
- `dim_etablissement_education`
- `stg_education_primaire_public_2026`

## Trouve / attendu
{"noeud_ok": true, "cause_ok": true, "impact_manquant": []}
