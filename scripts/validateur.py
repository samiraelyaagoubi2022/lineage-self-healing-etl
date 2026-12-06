"""Validateur independant. Lit le journal, travaille sur SA copie, rend un verdict.
Usage : python -        (valide la derniere panne : etiquette dans etat_essai.json)
Verdicts : valide | rejete | rien_a_valider
"""
import json, os, re, shutil, subprocess, sys, time
import duckdb
sys.path.insert(0, "/opt/airflow/dags")
from lineage_utils.politique import niveau, interdit_de_reparer

BASE = os.environ.get("REF_DUCKDB", "/opt/airflow/warehouse/lineage.duckdb")
DIR = os.environ.get("BANC_DIR", "/opt/airflow/warehouse/banc")
ESSAI, VALID = f"{DIR}/essai.duckdb", f"{DIR}/essai_valid.duckdb"
JSONL, ETAT = f"{DIR}/reparations.jsonl", f"{DIR}/etat_essai.json"
SORTIE = f"{DIR}/validations.jsonl"
DBT, PROJET = "/home/airflow/dbt_venv/bin/dbt", "/opt/airflow/dbt"
VOLATILES = {"_charge_le", "_run_id"}
OK_SQL = re.compile(r'^(UPDATE|ALTER TABLE) raw\."[A-Za-z0-9_]+" ')
INTERDIT = re.compile(r'\b(DROP|DELETE|INSERT|TRUNCATE|ATTACH|COPY)\b|;|"_[A-Za-z]', re.I)
assert VALID != BASE


def sql_autorise(s):
    return bool(OK_SQL.match(s)) and not INTERDIT.search(s)


def schema(db):
    con = duckdb.connect(db, read_only=True)
    try:
        rows = con.execute("select table_name, column_name, data_type from information_schema.columns "
                           "where table_schema='raw' and table_name<>'_provenance' "
                           "order by table_name, ordinal_position").fetchall()
    finally:
        con.close()
    d = {}
    for t, c, ty in rows:
        d.setdefault(t, []).append((c, ty))
    return d


def empreintes(db, sch):
    con = duckdb.connect(db, read_only=True)
    out = {}
    try:
        for t, cols in sch.items():
            h = ", ".join(f"coalesce(\"{c}\"::varchar, '<NULL>')" for c, _ in cols if c not in VOLATILES)
            out[t] = con.execute("select count(*), md5(coalesce(string_agg(x, '' order by x), '')) from "
                                 "(select md5(concat_ws('|', " + h + ")) as x from raw.\"" + t + "\")").fetchone()
    finally:
        con.close()
    return out


def build():
    tp = "/tmp/valid_target"
    shutil.rmtree(tp, ignore_errors=True)
    p = subprocess.run([DBT, "build", "--project-dir", PROJET, "--profiles-dir", PROJET,
                        "--target-path", tp, "--log-path", tp], cwd=PROJET,
                       env=dict(os.environ, DUCKDB_PATH=VALID), capture_output=True, text=True, timeout=900)
    f = f"{tp}/run_results.json"
    res = json.load(open(f, encoding="utf-8")).get("results", []) if os.path.exists(f) else []
    echecs = [r["unique_id"].split(".")[2] for r in res if r["status"] in ("error", "fail")]
    return p.returncode, echecs, bool(res)


def main():
    panne = json.load(open(ETAT, encoding="utf-8")).get("panne", "?")
    entrees = [json.loads(l) for l in open(JSONL, encoding="utf-8") if l.strip()]
    e = next((x for x in reversed(entrees) if x.get("panne") == panne), None)
    if e is None:
        raise SystemExit(f"aucune entree de journal pour {panne}")
    controles = []

    def c(nom, ok, detail=""):
        controles.append({"controle": nom, "ok": bool(ok), "detail": detail})

    dec, cause = e["decision"], e.get("cause")
    if dec in ("escalader", "ne_pas_reparer", "aucune_panne"):
        verdict, raison = "rien_a_valider", f"decision {dec} : aucune reparation a valider"
        if dec != "aucune_panne" and cause:
            c("politique : decision compatible", not (dec == "escalader" and interdit_de_reparer(cause)),
              "cause interdite de reparation : attendu ne_pas_reparer" if interdit_de_reparer(cause) else "")
            if not controles[-1]["ok"]:
                verdict, raison = "rejete", controles[-1]["detail"]
    else:
        attendu = niveau(cause, e.get("nb_valeurs"))
        c("politique : niveau du journal = niveau de risques.yml", attendu == e.get("niveau"),
          f"politique {attendu}, journal {e.get('niveau')}")
        c("politique : pas de reparation au niveau 3", attendu != 3, f"niveau {attendu}")
        c("politique : cause non interdite", not interdit_de_reparer(cause))
        if os.path.exists(VALID):
            os.remove(VALID)
        shutil.copyfile(ESSAI, VALID)
        if dec == "approbation":
            sqls = e.get("sqls") or []
            c("proposition presente", bool(sqls), "" if sqls else "champ sqls absent : rejouer la panne")
            c("sql autorise (UPDATE/ALTER raw seulement)", all(sql_autorise(s) for s in sqls),
              "; ".join(s for s in sqls if not sql_autorise(s))[:200])
            if all(x["ok"] for x in controles):
                con = duckdb.connect(VALID)
                try:
                    for s in sqls:
                        con.execute(s)
                finally:
                    con.close()
        if all(x["ok"] for x in controles):
            ref, cur = schema(BASE), schema(VALID)
            c("schema identique a la base saine", ref == cur,
              "" if ref == cur else str([t for t in ref if ref[t] != cur.get(t)]))
            a, b = empreintes(BASE, ref), empreintes(VALID, ref)
            diff = [t for t in a if a[t] != b.get(t)]
            c("lignes + empreinte identiques (toutes les tables raw)", not diff, f"differentes : {diff}")
            rc, echecs, a_res = build()
            c("dbt build sans error ni fail", rc == 0 and not echecs and a_res, f"rc={rc} echecs={echecs[:3]}")
        ok = all(x["ok"] for x in controles)
        verdict = "valide" if ok else "rejete"
        raison = "tous les controles passent" if ok else next(x["controle"] for x in controles if not x["ok"])

    sortie = {"panne": panne, "decision_reparateur": dec, "niveau": e.get("niveau"), "verdict": verdict,
              "raison": raison, "controles": controles, "date": time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime())}
    with open(SORTIE, "a", encoding="utf-8") as f:
        f.write(json.dumps(sortie, ensure_ascii=False) + "\n")
    print(json.dumps(sortie, indent=1, ensure_ascii=False))
    sys.exit(0 if verdict != "rejete" else 1)


main()