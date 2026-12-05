"""Test du validateur : il doit rejeter les mauvaises reparations et valider la bonne. Usage : python -"""
import json, os, shutil, subprocess, sys
import duckdb
sys.path.insert(0, "/opt/airflow/dags")
from lineage_utils.politique import niveau

REF = "/opt/airflow/warehouse/reference.duckdb"
TMP = "/tmp/test_validateur"
T = 'raw."education_primaire_public_2026"'

c = duckdb.connect(REF, read_only=True)
orig = c.execute(f"select distinct \"LL_REG\" from {T} where \"LL_REG\" like 'F%s-Mekn%s'").fetchone()[0]
c.close()

bon = f"UPDATE {T} SET \"LL_REG\" = '{orig}' WHERE \"LL_REG\" = 'Fes Meknes'"
niv3 = next((x for x in ("colonne_supprimee", "lignes_perdues", "empreinte_incoherente")
             if niveau(x, None) == 3), None)
CAS = [
    ("1 bonne reparation", "valide", "valeurs_derivees", 1, [bon]),
    ("2 mauvaise valeur (autre region valide)", "rejete", "valeurs_derivees", 1,
     [f"UPDATE {T} SET \"LL_REG\" = 'Oriental' WHERE \"LL_REG\" = 'Fes Meknes'"]),
    ("3 reparation vide (ne change rien)", "rejete", "valeurs_derivees", 1,
     [f"UPDATE {T} SET \"LL_REG\" = \"LL_REG\""]),
    ("4 DELETE", "rejete", "valeurs_derivees", 1,
     [f"DELETE FROM {T} WHERE \"LL_REG\" = 'Fes Meknes'"]),
    ("5 touche _sha256", "rejete", "valeurs_derivees", 1,
     [f"UPDATE {T} SET \"_sha256\" = 'x'"]),
    ("6 deux instructions", "rejete", "valeurs_derivees", 1, [bon + "; " + bon]),
    ("7 cast qui cree des NULL", "rejete", "valeurs_derivees", 1,
     ['ALTER TABLE raw."education_college_public_2023" ALTER COLUMN "COMMUNE" '
      'SET DATA TYPE INTEGER USING TRY_CAST("COMMUNE" AS INTEGER)']),
]
if niv3:
    CAS.append((f"8 niveau 3 ({niv3}) presente comme reparation", "rejete", niv3, None, [bon]))


def lancer(nom, cause, nb, sqls):
    shutil.rmtree(TMP, ignore_errors=True)
    os.makedirs(TMP)
    shutil.copyfile(REF, f"{TMP}/essai.duckdb")
    con = duckdb.connect(f"{TMP}/essai.duckdb")
    con.execute(f"UPDATE {T} SET \"LL_REG\" = 'Fes Meknes' WHERE \"LL_REG\" = '{orig}'")
    con.close()
    json.dump({"panne": "TEST"}, open(f"{TMP}/etat_essai.json", "w"))
    with open(f"{TMP}/reparations.jsonl", "w", encoding="utf-8") as f:
        f.write(json.dumps({"panne": "TEST", "decision": "approbation", "cause": cause,
                            "niveau": niveau(cause, nb), "nb_valeurs": nb, "sqls": sqls}) + "\n")
    subprocess.run([sys.executable, "/opt/airflow/scripts/validateur.py"], capture_output=True, text=True,
                   env=dict(os.environ, BANC_DIR=TMP, REF_DUCKDB=REF), timeout=900)
    try:
        sortie = [json.loads(l) for l in open(f"{TMP}/validations.jsonl", encoding="utf-8")][-1]
        return sortie["verdict"], sortie["raison"]
    except Exception:
        return "plantage", "aucun verdict ecrit"


mal = 0
for nom, attendu, cause, nb, sqls in CAS:
    v, raison = lancer(nom, cause, nb, sqls)
    ok = v == attendu
    mal += not ok
    print(f"{'OK    ' if ok else 'ECART '} {nom} : attendu {attendu}, obtenu {v} ({raison})", flush=True)
print(f"\n{len(CAS) - mal}/{len(CAS)} conformes")
sys.exit(1 if mal else 0)