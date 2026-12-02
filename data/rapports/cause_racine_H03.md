# Cause racine : panne H03

- Date : 2026-12-02 11:37 UTC
- Namespace de l'echec : `projet_banc_H03` ; structure lue dans `duckdb:///opt/airflow/warehouse/lineage.duckdb`
- **Verdict : cause AMBIGUE : 8 tables raw candidates (pas de choix arbitraire)**

## Jobs en echec (Marquez)
- `dbt-run-lineage_etl.essai.marts.lineage_etl.comparaison_versions_par_region.build.test : consequence`
- `dbt-run-lineage_etl.essai.marts.lineage_etl.dim_etablissement_education.build.test : RACINE`
- `dbt-run-lineage_etl.test.lineage_etl.assert_pas_de_doublon_etablissement : consequence`
- `dbt-run-lineage_etl.essai.marts.lineage_etl.agg_etablissements_par_region_2023.build.test : RACINE`
- `dbt-run-lineage_etl.test.lineage_etl.assert_ecart_versions_plausible : consequence`

## Cause racine
- `education_college_public_2023`
- `education_college_public_2026`
- `education_primaire_public_2023`
- `education_primaire_public_2026`
- `education_prive_2023`
- `education_prive_2026`
- `education_qualifiant_public_2023`
- `education_qualifiant_public_2026`

- Job(s) d'ingestion en amont : ['ingestion_data_gov_ma.charger_fichier.education_college_public_2023', 'ingestion_data_gov_ma.charger_fichier.education_college_public_2026', 'ingestion_data_gov_ma.charger_fichier.education_primaire_public_2023', 'ingestion_data_gov_ma.charger_fichier.education_primaire_public_2026', 'ingestion_data_gov_ma.charger_fichier.education_prive_2023', 'ingestion_data_gov_ma.charger_fichier.education_prive_2026', 'ingestion_data_gov_ma.charger_fichier.education_qualifiant_public_2023', 'ingestion_data_gov_ma.charger_fichier.education_qualifiant_public_2026']
- Fichier source : inconnu
- sha256 : inconnu ; charge le ? ; run `?`

## Perimetre
Vu par Marquez (1) :
- `comparaison_versions_par_region`

Vu par dbt (0) :
- aucun

## Trouve / attendu
{"noeud_ok": false, "cause_ok": false, "impact_manquant": ["dim_etablissement_education", "agg_etablissements_par_region_2023"]}
