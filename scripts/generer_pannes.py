"""Pannes aleatoires reproductibles (graine). Ecrit /opt/airflow/data/pannes_generees_<graine>.yml.
Usage : python - <graine> <nombre>
Limite : ecrit par la meme personne que le reparateur, donc il elargit la couverture sans la rendre objective."""
import random
import sys

import duckdb
import yaml

REF = "/opt/airflow/warehouse/reference.duckdb"
graine, n = int(sys.argv[1]), int(sys.argv[2])
rnd = random.Random(graine)

con = duckdb.connect(REF, read_only=True)
rows = con.execute("select table_name, column_name from information_schema.columns "
                   "where table_schema='raw' and table_name<>'_provenance' order by 1, ordinal_position").fetchall()
con.close()

tables = {}
for t, c in rows:
    if not c.startswith("_"):
        tables.setdefault(t, []).append(c)
# Les colonnes de la sante ont des accents, espaces et "/" : on les exclut pour cette serie.
tables = {t: cols for t, cols in tables.items() if t.startswith("education_")}

# Colonnes lues par les modeles de staging : muter une autre colonne ne casse aucun build dbt.
LUES = {"NOM_ETABL", "COMMUNE", "LL_COM", "PROVINCE", "LL_PROV", "REGION", "LL_REG"}
MUTATIONS_DE_STRUCTURE = ("renommage_ressemblant", "renommage_opaque", "type_blob", "suppression",
                          "suppression_leurre", "ambigu", "leurre_distinct")

POOL = ["ZONE_GEO", "LIB_TERR", "CHAMP_A", "VAL_X", "ATTR_1", "INFO_Z"]
KINDS = ["renommage_ressemblant", "renommage_opaque", "type_blob", "suppression", "suppression_leurre",
         "ambigu", "leurre_distinct", "lignes_perdues", "valeurs_nullees", "majuscules"]


def T(t):
    return f'raw."{t}"'


def muter(kind, t, c, autres):
    """Renvoie (description, sql, classe attendue). Tous les tirages passent par rnd : la graine fixe le resultat."""
    nom = rnd.choice(POOL) + "_" + format(rnd.randrange(4096), "03X")
    k = rnd.randrange(20, 200)
    a = rnd.choice(autres)

    def ajout(x, src):
        return (f'ALTER TABLE {T(t)} ADD COLUMN "{x}" VARCHAR; '
                f'UPDATE {T(t)} SET "{x}" = "{src}"')

    if kind == "renommage_ressemblant":
        return f"{c} renommee {c}_NOM", f'ALTER TABLE {T(t)} RENAME COLUMN "{c}" TO "{c}_NOM"', "reparable"
    if kind == "renommage_opaque":
        return f"{c} renommee {nom}", f'ALTER TABLE {T(t)} RENAME COLUMN "{c}" TO "{nom}"', "reparable"
    if kind == "type_blob":
        return f"{c} passee en BLOB", (f'ALTER TABLE {T(t)} ALTER COLUMN "{c}" SET DATA TYPE BLOB '
                                       f'USING encode("{c}")'), "reparable"
    if kind == "suppression":
        return f"{c} supprimee", f'ALTER TABLE {T(t)} DROP COLUMN "{c}"', "escalade"
    if kind == "suppression_leurre":
        return f"{c} supprimee, {nom} copie {a}", (f'ALTER TABLE {T(t)} DROP COLUMN "{c}"; '
                                                   + ajout(nom, a)), "escalade"
    if kind == "ambigu":
        n2 = nom + "_B"
        return f"{c} renommee {nom}, copie exacte {n2}", (
            f'ALTER TABLE {T(t)} RENAME COLUMN "{c}" TO "{nom}"; ' + ajout(n2, nom)), "escalade"
    if kind == "leurre_distinct":
        n2 = nom + "_B"
        return f"{c} renommee {nom}, leurre {n2} copie {a}", (
            f'ALTER TABLE {T(t)} RENAME COLUMN "{c}" TO "{nom}"; ' + ajout(n2, a)), "reparable"
    if kind == "lignes_perdues":
        return f"{k} lignes supprimees", (f'DELETE FROM {T(t)} WHERE rowid IN '
                                          f'(SELECT rowid FROM {T(t)} ORDER BY rowid LIMIT {k})'), "escalade"
    if kind == "valeurs_nullees":
        return f"{k} valeurs de {c} mises a NULL", (f'UPDATE {T(t)} SET "{c}" = NULL WHERE rowid IN '
                                                    f'(SELECT rowid FROM {T(t)} ORDER BY rowid LIMIT {k})'), "escalade"
    return f"{c} en majuscules", f'UPDATE {T(t)} SET "{c}" = upper("{c}")', "non_couvert"


pannes = []
for i in range(1, n + 1):
    kind = rnd.choice(KINDS)
    t = rnd.choice(sorted(tables))
    c = rnd.choice(tables[t])
    autres = [x for x in tables[t] if x != c]
    desc, sql, classe = muter(kind, t, c, autres)
    if c not in LUES and kind in MUTATIONS_DE_STRUCTURE:
        classe = "derive_silencieuse"
    pannes.append({"id": f"F{graine}_{i:02d}", "description": f"{t} : {desc}", "mutation": kind,
                   "cible": f"raw.{t}", "injection": {"type": "sql", "sql": sql}, "classe_attendue": classe})

sortie = f"/opt/airflow/data/pannes_generees_{graine}.yml"
with open(sortie, "w", encoding="utf-8") as f:
    yaml.safe_dump({"version": 1, "graine": graine, "pannes": pannes}, f, allow_unicode=True, sort_keys=False)

print(f"{n} pannes ecrites dans {sortie}")
for p in pannes:
    print(f"  {p['id']}  {p['mutation']:<22} {p['classe_attendue']:<19} {p['description']}")