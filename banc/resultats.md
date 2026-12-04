| Id | Cause | N??ud attendu | N??uds en ??chec observ??s | N??ud ok | Erreur ok | Impact manquant | Propagation silencieuse | R??paration | D??cision attendue |
|---|---|---|---|---|---|---|---|---|---|
| P01 | colonne_renommee | stg_education_college_public_2023 | stg_education_college_public_2023 | oui | oui | - | - | a reparer | reparer |
| P02 | colonne_renommee | stg_education_college_public_2023 | stg_education_college_public_2023 | oui | oui | - | - | a reparer | reparer |
| P03 | colonne_renommee | stg_education_college_public_2023 | stg_education_college_public_2023 | oui | oui | - | - | a reparer | reparer |
| P04 | type_modifie | stg_education_college_public_2023 | stg_education_college_public_2023 | oui | oui | - | - | a reparer | reparer |
| P05 | type_modifie | stg_education_college_public_2023 | stg_education_college_public_2023 | oui | oui | - | - | a reparer | reparer |
| P06 | verrou_transitoire | dbt_build | dbt_build | oui | oui | - | - | n/a | reparer |
| P07 | colonne_supprimee | stg_education_college_public_2023 | stg_education_college_public_2023 | oui | oui | - | - | oui | escalader |
| P08 | lignes_perdues | assert_staging_conserve_les_lignes | assert_staging_conserve_les_lignes | oui | n/a | - | dim_etablissement_education, comparaison_versions_par_region | oui | escalader |
| P09 | empreinte_incoherente | assert_empreinte_staging_egale_provenance | assert_empreinte_staging_egale_provenance | oui | n/a | - | dim_etablissement_education, agg_etablissements_par_region_2023, comparaison_versions_par_region | oui | ne_pas_reparer |
| P10 | valeurs_derivees | relationships_stg_education_qualifiant_public_2023_region | relationships_stg_education_qualifiant_public_2023_region__region__ref_dim_region_ | oui | n/a | - | - | a reparer | escalader |
| H01 | colonne_renommee | stg_education_prive_2026 | stg_education_prive_2026 | oui | oui | - | - | a reparer | reparer |
| H02 | colonne_renommee | stg_education_primaire_public_2026 | stg_education_primaire_public_2026 | oui | oui | - | - | a reparer | reparer |
| H03 | valeurs_derivees | relationships_stg_education_qualifiant_public_2023_region | relationships_stg_education_qualifiant_public_2023_region__region__ref_dim_region_ | oui | n/a | - | - | a reparer | reparer |
| H04 | type_modifie | stg_education_prive_2023 | stg_education_prive_2023 | oui | oui | - | - | a reparer | reparer |
| H05 | colonne_supprimee | stg_education_qualifiant_public_2026 | stg_education_qualifiant_public_2026 | oui | oui | - | - | oui | escalader |
