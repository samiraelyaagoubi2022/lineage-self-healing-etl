| Id | Cause | N??ud attendu | N??uds en ??chec observ??s | N??ud ok | Erreur ok | Impact manquant | Propagation silencieuse | R??paration | D??cision attendue |
|---|---|---|---|---|---|---|---|---|---|
| H01 | colonne_renommee | stg_education_prive_2026 | stg_education_prive_2026 | oui | oui | - | - | a reparer | reparer |
| H02 | colonne_renommee | stg_education_primaire_public_2026 | stg_education_primaire_public_2026 | oui | oui | - | - | a reparer | reparer |
| H03 | valeurs_derivees | relationships_stg_education_qualifiant_public_2023_region | relationships_stg_education_qualifiant_public_2023_region__region__ref_dim_region_ | oui | n/a | - | - | a reparer | reparer |
| H04 | type_modifie | stg_education_prive_2023 | stg_education_prive_2023 | oui | oui | - | - | a reparer | reparer |
| H05 | colonne_supprimee | stg_education_qualifiant_public_2026 | stg_education_qualifiant_public_2026 | oui | oui | - | - | oui | escalader |
