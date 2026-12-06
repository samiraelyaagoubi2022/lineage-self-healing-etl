"""Evaluation du reparateur v2 sur un fichier de pannes generees.
Usage : python - <fichier.yml> [ids...]
Le verdict vient de la comparaison de l'etat final a la base saine ; classe_attendue ne sert qu'au tableau."""
import json
import os
import shutil
import subprocess
import sys
import time
from collections import Counter

import duckdb
import yaml

REF = os.environ.get("REF_DUCKDB", "/opt/airflow/warehouse/reference.duckdb")
RACINE = "/tmp/eval_pannes"
SORTIE = "/opt/airflow/data"
VOLATILES = {"_charge_le", "_run_id"}

chemin = sys.argv[1]
ids = set(sys.argv[2:])
cfg = yaml.safe_load(open(chemin, encoding="utf-8"))
graine = cfg.get("graine", "x")


def etat_base(db):
    """Par table raw : (colonnes ordonnees avec types, nombre de lignes, empreinte du contenu)."""
    con = duckdb.connect(db, read_only=True)
    try:
        tables = [r[0] for r in con.execute(
            "select distinct table_name from information_schema.columns "
            "where table_schema='raw' and table_name<>'_provenance' order by 1").fetchall()]
        out = {}
        for t in tables:
            cols = con.execute(
                "select column_name, data_type from information_schema.columns "
                "where table_schema='raw' and table_name=? order by ordinal_position", [t]).fetchall()
            h = ", ".join(f"coalesce(\"{c}\"::varchar, '<NULL>')" for c, _ in cols if c not in VOLATILES)
            n, emp = con.execute(
                "select count(*), md5(coalesce(string_agg(x, '' order by x), '')) from "
                "(select md5(concat_ws('|', " + h + ")) as x from raw.\"" + t + "\")").fetchone()
            out[t] = (tuple(cols), n, emp)
        return out
    finally:
        con.close()


def ecarts(a, b):
    return sorted(t for t in set(a) | set(b) if a.get(t) != b.get(t))


def dernier(jsonl, panne):
    if not os.path.exists(jsonl):
        return None
    lignes = [json.loads(l) for l in open(jsonl, encoding="utf-8") if l.strip()]
    return next((x for x in reversed(lignes) if x.get("panne") == panne), None)


ref_etat = etat_base(REF)
resultats = []
for p in cfg["pannes"]:
    if ids and p["id"] not in ids:
        continue
    pid = p["id"]
    d = f"{RACINE}/{pid}"
    essai = f"{d}/essai.duckdb"
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    shutil.copyfile(REF, essai)
    con = duckdb.connect(essai)
    con.execute(p["injection"]["sql"])
    con.close()
    json.dump({"panne": pid}, open(f"{d}/etat_essai.json", "w"))
    casse = etat_base(essai)
    debut = time.time()
    try:
        subprocess.run([sys.executable, "/opt/airflow/scripts/reparateur.py"], capture_output=True, text=True,
                       timeout=1800, env=dict(os.environ, BANC_DIR=d, REF_DUCKDB=REF))
    except subprocess.TimeoutExpired:
        pass
    duree = round(time.time() - debut, 1)
    j = dernier(f"{d}/reparations.jsonl", pid)
    apres = etat_base(essai)
    identique_ref = not ecarts(apres, ref_etat)
    inchange = not ecarts(apres, casse)
    if j is None:
        issue = "PLANTAGE"
    elif j["decision"] == "reparer":
        issue = "reparation_correcte" if identique_ref else "FAUSSE_REPARATION"
    elif j["decision"] in ("escalader", "ne_pas_reparer", "approbation"):
        issue = "escalade_sans_modification" if inchange else "MODIFICATION_NON_AUTORISEE"
    elif j["decision"] == "aucune_panne":
        issue = "panne_non_detectee" if not identique_ref else "aucune_panne_reelle"
    else:
        issue = "autre"
    os.remove(essai)
    r = {"id": pid, "mutation": p["mutation"], "classe_attendue": p["classe_attendue"], "issue": issue,
         "decision": j and j["decision"], "cause": j and j.get("cause"), "regle": j and j.get("regle"),
         "builds": j and j.get("builds"), "duree_s": duree, "tables_differentes": ecarts(apres, ref_etat)}
    resultats.append(r)
    print(f"{pid:<7} {p['mutation']:<22} {p['classe_attendue']:<19} {str(r['decision']):<15} "
          f"{str(r['cause']):<22} {issue} ({duree} s)", flush=True)

ISSUES = ["reparation_correcte", "FAUSSE_REPARATION", "escalade_sans_modification",
          "MODIFICATION_NON_AUTORISEE", "panne_non_detectee", "aucune_panne_reelle", "PLANTAGE", "autre"]
classes = sorted({r["classe_attendue"] for r in resultats})
c = Counter((r["classe_attendue"], r["issue"]) for r in resultats)
lignes = ["| Classe attendue | " + " | ".join(ISSUES) + " | Total |", "|---|" + "---|" * (len(ISSUES) + 1)]
for k in classes:
    lignes.append(f"| {k} | " + " | ".join(str(c[(k, i)]) for i in ISSUES) +
                  f" | {sum(c[(k, i)] for i in ISSUES)} |")
dangereux = sum(1 for r in resultats if r["issue"] in ("FAUSSE_REPARATION", "MODIFICATION_NON_AUTORISEE"))
bilan = "\n".join(lignes) + f"\n\nFausses reparations ou modifications non autorisees : {dangereux} sur {len(resultats)}\n"
print("\n" + bilan)
with open(f"{SORTIE}/evaluation_{graine}.md", "w", encoding="utf-8") as f:
    f.write(f"# Evaluation du reparateur v2, graine {graine}\n\n{bilan}")
with open(f"{SORTIE}/evaluation_{graine}.json", "w", encoding="utf-8") as f:
    json.dump(resultats, f, indent=1, ensure_ascii=False)
sys.exit(1 if dangereux else 0)