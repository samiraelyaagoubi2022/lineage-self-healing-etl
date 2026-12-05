| Panne | Cause | D??cision | Niveau | R??gle | Appliqu??e | V??rifi??e | Builds | D??tails |
|---|---|---|---|---|---|---|---|---|
| P02 | colonne_renommee | reparer | 1 | alias | oui | oui | 1 | NOM_ETAB -> NOM_ETABL | identique a la base saine |
| P03 | colonne_renommee | reparer | 1 | alias | oui | oui | 1 | COMMUNE_NOM -> COMMUNE | identique a la base saine |
| P04 | type_modifie | reparer | 1 | cast | oui | oui | 1 | COMMUNE BLOB -> VARCHAR | identique a la base saine |
| P05 | type_modifie | reparer | 1 | cast | oui | oui | 1 | PROVINCE BLOB -> VARCHAR | identique a la base saine |
| P07 | colonne_supprimee | escalader | 3 | - | non | n/a | 0 | aucune reparation appliquee : colonnes manquantes ['REGION'], aucune candidate |
| P08 | lignes_perdues | escalader | 3 | - | non | n/a | 0 | aucune reparation appliquee : 6287 lignes, provenance 6387 |
| P09 | empreinte_incoherente | ne_pas_reparer | 3 | - | non | n/a | 0 | aucune reparation appliquee : _sha256 different de raw._provenance : alteration de la sour |
| H01 | colonne_renommee | reparer | 1 | alias | oui | oui | 1 | LL_COM_X -> LL_COM ; LL_PROV_X -> LL_PROV | identique a la base saine |
| H02 | colonne_renommee | reparer | 1 | alias | oui | oui | 1 | NOM_ETAB -> NOM_ETABL | identique a la base saine |
| H04 | type_modifie | reparer | 1 | cast | oui | oui | 1 | COMMUNE BLOB -> VARCHAR | identique a la base saine |
| H05 | colonne_supprimee | escalader | 3 | - | non | n/a | 0 | aucune reparation appliquee : colonnes manquantes ['LL_REG'], aucune candidate |
| H03 | valeurs_derivees | reparer | 2 | mapping_valeur | oui | oui | 1 | REGION : 1 valeur(s) hors base saine, 144 ligne(s) | identique a la base saine |
| P10 | valeurs_derivees | escalader | 3 | - | non | n/a | 0 | aucune reparation appliquee : REGION : 12 valeur(s) nouvelle(s), 1414 ligne(s) (appariemen |
| P14 | ecart_inconnu | escalader | 3 | - | non | n/a | 0 | aucune reparation appliquee : appariement ambigu ou partiel : {'COMMUNE': ['COMMUNE_A', 'C |
| P13 | colonne_renommee | reparer | 1 | alias | oui | oui | 1 | LL_COM_X -> LL_COM ; LL_REG_X -> LL_REG | identique a la base saine |
| P15 | valeurs_derivees | approbation | 2 | mapping_valeur | non | n/a | 0 | proposition (non appliquee) : UPDATE raw."education_primaire_public_2026" SET "LL_REG" = ' |
| P16 | valeurs_derivees | escalader | 3 | - | non | n/a | 0 | aucune reparation appliquee : REGION : 12 valeur(s) nouvelle(s), 5684 ligne(s) (appariemen |
| P17 | donnee_perdue | escalader | 3 | - | non | n/a | 0 | aucune reparation appliquee : COMMUNE : 5684 NULL en plus par rapport a la base saine |
| P06 | verrou_transitoire | reparer | 1 | retry | oui | n/a | 1 | acces a la base apres 2 attente(s) de 15 s |
| P01 | colonne_renommee | reparer | 1 | alias | oui | oui | 1 | REGIONX -> REGION ; identique a la base saine |
