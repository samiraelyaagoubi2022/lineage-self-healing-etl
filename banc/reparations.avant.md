| Panne | Cause | D??cision | R??gle | Appliqu??e | V??rifi??e | D??tails |
|---|---|---|---|---|---|---|
| P04 | type_modifie | reparer | cast | oui | oui | ALTER TABLE raw.education_college_public_2023 ALTER COLUMN COMMUNE SET DATA TYPE |
| H01 | colonne_renommee | reparer | alias | oui | oui | ALTER TABLE raw.education_prive_2026 RENAME COLUMN LL_COM_X TO LL_COM ; ALTER TA |
| P01 | colonne_renommee | reparer | alias | oui | oui | ALTER TABLE raw.education_college_public_2023 RENAME COLUMN REGIONX TO REGION |
| P02 | colonne_renommee | reparer | alias | oui | oui | ALTER TABLE raw.education_college_public_2023 RENAME COLUMN NOM_ETAB TO NOM_ETAB |
| P03 | colonne_renommee | reparer | alias | oui | oui | ALTER TABLE raw.education_college_public_2023 RENAME COLUMN COMMUNE_NOM TO COMMU |
| P04 | type_modifie | reparer | cast | oui | oui | ALTER TABLE raw.education_college_public_2023 ALTER COLUMN COMMUNE SET DATA TYPE |
| P05 | type_modifie | reparer | cast | oui | oui | ALTER TABLE raw.education_college_public_2023 ALTER COLUMN PROVINCE SET DATA TYP |
| P07 | colonne_supprimee | escalader | - | non | oui | decision escalader : aucune reparation appliquee |
| P08 | lignes_perdues | escalader | - | non | oui | decision escalader : aucune reparation appliquee |
| P09 | empreinte_incoherente | ne_pas_reparer | - | non | oui | decision ne_pas_reparer : aucune reparation appliquee |
| P10 | valeurs_derivees | escalader | - | non | oui | decision escalader : aucune reparation appliquee |
| H01 | colonne_renommee | reparer | alias | oui | oui | ALTER TABLE raw.education_prive_2026 RENAME COLUMN LL_COM_X TO LL_COM ; ALTER TA |
| H02 | colonne_renommee | reparer | alias | oui | oui | ALTER TABLE raw.education_primaire_public_2026 RENAME COLUMN NOM_ETAB TO NOM_ETA |
| H04 | type_modifie | reparer | cast | oui | oui | ALTER TABLE raw.education_prive_2023 ALTER COLUMN COMMUNE SET DATA TYPE VARCHAR |
| H05 | colonne_supprimee | escalader | - | non | oui | decision escalader : aucune reparation appliquee |
| H03 | valeurs_derivees | reparer | mapping_valeur | oui | oui | UPDATE raw.education_qualifiant_public_2023 SET REGION = 'Marrakech-Safi' WHERE  |
