# Cause racine : panne H05

- Date : 2026-12-03 18:26 UTC
- Namespace de l'echec : `projet_banc_H05` ; structure lue dans `duckdb:///opt/airflow/warehouse/lineage.duckdb`
- **Verdict : cause unique : raw.education_qualifiant_public_2026**
- Note cause : deduit du graphe Marquez

## Jobs en echec (Marquez)
- `dbt-run-lineage_etl.test.lineage_etl.assert_staging_conserve_les_lignes : consequence`
- `dbt-run-lineage_etl.test.lineage_etl.assert_empreinte_staging_egale_provenance : consequence`
- `dbt-run-lineage_etl.essai.raw.source.lineage_etl.raw._provenance.build.test : consequence`
- `dbt-run-lineage_etl.essai.marts.lineage_etl.dim_etablissement_education.build.test : consequence`
- `dbt-run-lineage_etl.essai.marts.lineage_etl.comparaison_versions_par_region.build.test : consequence`
- `dbt-run-lineage_etl.test.lineage_etl.assert_ecart_versions_plausible : consequence`
- `dbt-run-lineage_etl.test.lineage_etl.assert_pas_de_doublon_etablissement : consequence`
- `dbt-run-lineage_etl.essai.staging.lineage_etl.stg_education_qualifiant_public_2026.build.test : consequence | Runtime Error in model stg_education_qualifiant_public_2026 (models/staging/stg_education_qualifiant_public_2026.sql)
  Binder Error: Referenced column "LL_REG" not found in FROM clause!
  Candidate bindings: "LL_PROV", "LL_COM", "NOM_ETABL", "NOM_ETABA"
  
  LINE 9:     trim("LL_REG")   as region,
`
- `dbt-run-lineage_etl.essai.staging.lineage_etl.stg_education_qualifiant_public_2026.build.run : RACINE | Runtime Error in model stg_education_qualifiant_public_2026 (models/staging/stg_education_qualifiant_public_2026.sql)
  Binder Error: Referenced column "LL_REG" not found in FROM clause!
  Candidate bindings: "LL_PROV", "LL_COM", "NOM_ETABL", "NOM_ETABA"
  
  LINE 9:     trim("LL_REG")   as region,
`

## Cause racine
- `education_qualifiant_public_2026`

- Job(s) d'ingestion en amont : ['ingestion_data_gov_ma.charger_fichier.education_qualifiant_public_2026']
- Fichier source : https://data.gov.ma/data/fr/dataset/17805f1b-6d88-41d5-ace9-bf0e4007e51f/resource/3ce45071-bbb1-49b4-b8b3-00065c3a0f2e/download/etablissement_publics_qualifiant_juillet-2026.xlsx
- sha256 : 05b7d68815ab808b59594545f8a643763e2d98bfcdc29bcb48187d63ba69a0a1 ; charge le 2026-11-26 23:57:26 ; run `manual__2026-11-26T23:53:17+00:00`

## Perimetre
Vu par Marquez (3) :
- `comparaison_versions_par_region`
- `dim_etablissement_education`
- `stg_education_qualifiant_public_2026`

Vu par dbt (3) :
- `comparaison_versions_par_region`
- `dim_etablissement_education`
- `stg_education_qualifiant_public_2026`

## Trouve / attendu
{"noeud_ok": true, "cause_ok": true, "impact_manquant": []}
