# Cause racine : panne H01

- Date : 2026-12-03 18:24 UTC
- Namespace de l'echec : `projet_banc_H01` ; structure lue dans `duckdb:///opt/airflow/warehouse/lineage.duckdb`
- **Verdict : cause unique : raw.education_prive_2026**
- Note cause : deduit du graphe Marquez

## Jobs en echec (Marquez)
- `dbt-run-lineage_etl.test.lineage_etl.assert_empreinte_staging_egale_provenance : consequence`
- `dbt-run-lineage_etl.essai.marts.lineage_etl.dim_etablissement_education.build.test : consequence`
- `dbt-run-lineage_etl.test.lineage_etl.assert_ecart_versions_plausible : consequence`
- `dbt-run-lineage_etl.essai.marts.lineage_etl.comparaison_versions_par_region.build.test : consequence`
- `dbt-run-lineage_etl.essai.staging.lineage_etl.stg_education_prive_2026.build.test : consequence | Runtime Error in model stg_education_prive_2026 (models/staging/stg_education_prive_2026.sql)
  Binder Error: Referenced column "LL_COM" not found in FROM clause!
  Candidate bindings: "LL_COM_X", "LL_PROV_X", "LL_REG", "NOM_ETABL", "NOM_ETABA"
  
  LINE 7:     trim("LL_COM")   as commune,
         `
- `dbt-run-lineage_etl.test.lineage_etl.assert_staging_conserve_les_lignes : consequence`
- `dbt-run-lineage_etl.test.lineage_etl.assert_pas_de_doublon_etablissement : consequence`
- `dbt-run-lineage_etl.essai.raw.source.lineage_etl.raw._provenance.build.test : consequence`
- `dbt-run-lineage_etl.essai.staging.lineage_etl.stg_education_prive_2026.build.run : RACINE | Runtime Error in model stg_education_prive_2026 (models/staging/stg_education_prive_2026.sql)
  Binder Error: Referenced column "LL_COM" not found in FROM clause!
  Candidate bindings: "LL_COM_X", "LL_PROV_X", "LL_REG", "NOM_ETABL", "NOM_ETABA"
  
  LINE 7:     trim("LL_COM")   as commune,
         `

## Cause racine
- `education_prive_2026`

- Job(s) d'ingestion en amont : ['ingestion_data_gov_ma.charger_fichier.education_prive_2026']
- Fichier source : https://data.gov.ma/data/fr/dataset/63ae019b-1e5c-409a-b53f-0ccac9ddc223/resource/1efc3be5-046e-438a-a6d0-9d9bac2dd492/download/etablissement_prives_juillet-2026.xlsx
- sha256 : 1f535cb1daa810df40532819123b0ae93d994bcb104e7b8959b2113ba2f29b8d ; charge le 2026-11-27 00:00:04 ; run `manual__2026-11-26T23:53:17+00:00`

## Perimetre
Vu par Marquez (3) :
- `comparaison_versions_par_region`
- `dim_etablissement_education`
- `stg_education_prive_2026`

Vu par dbt (3) :
- `comparaison_versions_par_region`
- `dim_etablissement_education`
- `stg_education_prive_2026`

## Trouve / attendu
{"noeud_ok": true, "cause_ok": true, "impact_manquant": []}
