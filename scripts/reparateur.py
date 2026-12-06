"""Reparateur a regles v2 : DIAGNOSTIC INDEPENDANT.

Ne lit jamais decision_attendue / reparation_attendue / cause_racine.
Entrees : la copie cassee (essai.duckdb) et la base saine (reference de schema et de valeurs).
Sortie  : cause, decision, regle OBSERVEES, a comparer ensuite au YAML (comparer_reparations.py).

Usage : python - [--approuve]     (--approuve : applique aussi les corrections de niveau 2)
Decisions : reparer | approbation | escalader | ne_pas_reparer | aucune_panne
"""
import json, os, shutil, subprocess, sys, time, unicodedata
from difflib import SequenceMatcher
import duckdb
sys.path.insert(0, "/opt/airflow/dags")
from lineage_utils.politique import niveau as niveau_politique
BASE = os.environ.get("REF_DUCKDB", "/opt/airflow/warehouse/lineage.duckdb")
DIR = os.environ.get("BANC_DIR", "/opt/airflow/warehouse/banc")
ESSAI = f"{DIR}/essai.duckdb"
ETAT = f"{DIR}/etat_essai.json"          # seul le champ "panne" est lu (etiquette)
JSONL = f"{DIR}/reparations.jsonl"
MD = f"{DIR}/reparations.md"
DBT = "/home/airflow/dbt_venv/bin/dbt"
PROJET = "/opt/airflow/dbt"
VOLATILES = {"_charge_le", "_run_id"}
SYNONYMES = [{"REGION", "LL_REG"}, {"COMMUNE", "LL_COM"}, {"PROVINCE", "LL_PROV"}]
SIM_MIN = 0.6            # ressemblance de noms minimale pour un alias
SEUIL_VALEURS = 3        # au-delÃ  : transformation massive, escalade
MAX_VALEURS = 200        # colonnes a faible cardinalite seulement
MAX_BUILDS = 3
BUILDS = 0
RETRIES = 0
assert ESSAI != BASE


# ---------- acces base ----------
def scal(db, sql, params=None):
    derniere = None
    for tentative in range(4):                      # 1 essai + 3 reprises
        try:
            con = duckdb.connect(db, read_only=True)
            try:
                return con.execute(sql, params or []).fetchall()
            finally:
                con.close()
        except duckdb.IOException as e:
            if "Could not set lock" not in str(e):
                raise
            derniere = e
            global RETRIES
            RETRIES += 1
            print(f"   verrou DuckDB, attente 15 s (reprise {tentative + 1}/3)", flush=True)
            time.sleep(15)
    raise derniere


def lire_schema(db):
    rows = scal(db, "select table_name, column_name, data_type from information_schema.columns "
                    "where table_schema='raw' and table_name<>'_provenance' "
                    "order by table_name, ordinal_position")
    d = {}
    for t, c, ty in rows:
        d.setdefault(t, {})[c] = ty
    return d


def norm(s):
    s = unicodedata.normalize("NFD", str(s).lower())
    return "".join(c for c in s if c.isalnum() and unicodedata.category(c) != "Mn")


def similaire(a, b):
    a, b = a.upper(), b.upper()
    if any(s == {a, b} for s in SYNONYMES):
        return True
    if a.startswith(b) or b.startswith(a):
        return True
    return SequenceMatcher(None, a, b).ratio() >= SIM_MIN


def T(table, cause, decision, regle=None, sqls=None, raison="", niveau=None, lignes=0, nb_valeurs=None):
    return {"table": table, "cause": cause, "decision": decision, "regle": regle,
            "sqls": sqls or [], "raison": raison, "lignes": lignes, "nb_valeurs": nb_valeurs,
            "niveau": niveau_politique(cause, nb_valeurs)}


# ---------- diagnostic ----------
def planifier_schema(t, ref, cur, man, typ):
    out = []
    nou = [c for c in cur if c not in ref]
    if man:
        cand = {m: [n for n in nou if cur[n] == ref[m] and similaire(m, n)] for m in man}
        pris = [n for l in cand.values() for n in l]
        if all(len(l) == 1 for l in cand.values()) and len(set(pris)) == len(pris):
            for m, l in cand.items():
                out.append(T(t, "colonne_renommee", "reparer", "alias",
                             [f'ALTER TABLE raw."{t}" RENAME COLUMN "{l[0]}" TO "{m}"'],
                             f"{l[0]} -> {m}"))
        elif all(len(l) == 0 for l in cand.values()):
            out.append(T(t, "colonne_supprimee", "escalader", None, None,
                         f"colonnes manquantes {man}, aucune candidate", 3))
        else:
            out.append(T(t, "ecart_inconnu", "escalader", None, None,
                         f"appariement ambigu ou partiel : {cand}", 3))
    for c, avant, apres in typ:
        if avant == "VARCHAR" and apres == "BLOB":
            out.append(T(t, "type_modifie", "reparer", "cast",
                         [f'ALTER TABLE raw."{t}" ALTER COLUMN "{c}" SET DATA TYPE VARCHAR USING decode("{c}")'],
                         f"{c} BLOB -> VARCHAR"))
        elif avant == "VARCHAR":
            nc = scal(ESSAI, f'select count(*) from raw."{t}" where "{c}" is null')[0][0]
            nb = scal(BASE, f'select count(*) from raw."{t}" where "{c}" is null')[0][0]
            if nc > nb:
                out.append(T(t, "donnee_perdue", "escalader", None, None,
                             f"{c} : {nc - nb} NULL en plus par rapport a la base saine", 3))
            else:
                out.append(T(t, "type_modifie", "reparer", "cast",
                             [f'ALTER TABLE raw."{t}" ALTER COLUMN "{c}" SET DATA TYPE VARCHAR USING CAST("{c}" AS VARCHAR)'],
                             f"{c} {apres} -> VARCHAR (aucun NULL cree)"))
        else:
            out.append(T(t, "ecart_inconnu", "escalader", None, None,
                         f"{c} : {avant} -> {apres} non gere", 3))
    return out


def diag_donnees(t, cols):
    out = []
    n = scal(ESSAI, f'select count(*) from raw."{t}"')[0][0]
    prov = scal(ESSAI, 'select nb_lignes, sha256 from raw."_provenance" where table_brute = ?', [t])
    if prov:
        nb, sha = prov[0]
        if n != nb:
            out.append(T(t, "lignes_perdues" if n < nb else "ecart_inconnu", "escalader", None, None,
                         f"{n} lignes, provenance {nb}", 3))
        if "_sha256" in cols:
            shas = {r[0] for r in scal(ESSAI, f'select distinct "_sha256" from raw."{t}"')}
            if shas != {sha}:
                out.append(T(t, "empreinte_incoherente", "ne_pas_reparer", None, None,
                             "_sha256 different de raw._provenance : alteration de la source", 3))
    for c, ty in cols.items():
        if c.startswith("_") or ty != "VARCHAR":
            continue
        ref = {r[0] for r in scal(BASE, f'select distinct "{c}" from raw."{t}" where "{c}" is not null')}
        if len(ref) > MAX_VALEURS:
            continue
        cur = {r[0] for r in scal(ESSAI, f'select distinct "{c}" from raw."{t}" where "{c}" is not null')}
        nouv = cur - ref
        if not nouv:
            continue
        idx = {}
        for v in ref:
            idx.setdefault(norm(v), []).append(v)
        sqls, total, ok = [], 0, True
        for v in sorted(nouv):
            m = idx.get(norm(v), [])
            k = scal(ESSAI, f'select count(*) from raw."{t}" where "{c}" = ?', [v])[0][0]
            total += k
            if len(m) != 1:
                ok = False
                break
            sqls.append('UPDATE raw."%s" SET "%s" = \'%s\' WHERE "%s" = \'%s\''
                        % (t, c, m[0].replace("'", "''"), c, v.replace("'", "''")))
        if ok and len(nouv) <= SEUIL_VALEURS:
            out.append(T(t, "valeurs_derivees", "approbation", "mapping_valeur", sqls,
                         f"{c} : {len(nouv)} valeur(s) hors base saine, {total} ligne(s)",lignes=total, nb_valeurs=len(nouv)))

        else:
            out.append(T(t, "valeurs_derivees", "escalader", None, None,
                         f"{c} : {len(nouv)} valeur(s) nouvelle(s), {total} ligne(s) "
                         f"(appariement unique : {ok}, seuil {SEUIL_VALEURS} valeur(s))",lignes=total, nb_valeurs=len(nouv)))
    return out


def diagnostiquer():
    ref, cur = lire_schema(BASE), lire_schema(ESSAI)
    res = []
    for t, cols in ref.items():
        if t not in cur:
            res.append(T(t, "table_absente", "escalader", None, None, "table absente", 3))
            continue
        man = [c for c in cols if c not in cur[t]]
        typ = [(c, cols[c], cur[t][c]) for c in cols if c in cur[t] and cols[c] != cur[t][c]]
        res += planifier_schema(t, cols, cur[t], man, typ) if (man or typ) else diag_donnees(t, cols)
    return res


# ---------- application, build, verification ----------
def appliquer(sqls):
    con = duckdb.connect(ESSAI)
    try:
        for s in sqls:
            con.execute(s)
    finally:
        con.close()


def build():
    global BUILDS, RETRIES
    while BUILDS < MAX_BUILDS:
        BUILDS += 1
        tp = f"/tmp/rep_target_{BUILDS}"
        shutil.rmtree(tp, ignore_errors=True)
        p = subprocess.run([DBT, "build", "--project-dir", PROJET, "--profiles-dir", PROJET,
                            "--target-path", tp, "--log-path", tp], cwd=PROJET,
                           env=dict(os.environ, DUCKDB_PATH=ESSAI),
                           capture_output=True, text=True, timeout=900)
        f = f"{tp}/run_results.json"
        res = json.load(open(f, encoding="utf-8")).get("results", []) if os.path.exists(f) else []
        if p.returncode != 0 and not res and "Could not set lock" in p.stdout + p.stderr:
            RETRIES += 1
            time.sleep(30)
            continue
        return p.returncode, [r["unique_id"].split(".")[2] for r in res if r["status"] in ("error", "fail")]
    return -1, ["plafond de builds atteint"]


def empreinte_identique(tables):
    """Postcondition : nombre de lignes + empreinte du contenu (doublons comptes) = base saine."""
    con = duckdb.connect(ESSAI, read_only=True)
    con.execute(f"ATTACH '{BASE}' AS sain (READ_ONLY)")
    ecarts = []
    ref = lire_schema(BASE)
    for t in tables:
        cols = [c for c in ref[t] if c not in VOLATILES]
        h = ", ".join(f"coalesce(\"{c}\"::varchar, '<NULL>')" for c in cols)
        sql = ("select count(*), md5(coalesce(string_agg(x, '' order by x), '')) "
               "from (select md5(concat_ws('|', " + h + ")) as x from {src}.\"" + t + "\")")
        a = con.execute(sql.format(src="raw")).fetchone()        # copie rÃ©parÃ©e
        b = con.execute(sql.format(src="sain.raw")).fetchone()   # base saine
        if a != b:
            ecarts.append(t)
    con.close()
    return ecarts


# ---------- journal ----------
def ecrire_journal(e):
    os.makedirs(DIR, exist_ok=True)
    anciens = []
    if os.path.exists(JSONL):
        for l in open(JSONL, encoding="utf-8"):
            if l.strip():
                try:
                    anciens.append(json.loads(l))
                except json.JSONDecodeError:
                    pass
    anciens = [x for x in anciens if x.get("panne") != e["panne"]] + [e]   # pas de doublon
    with open(JSONL, "w", encoding="utf-8") as f:
        for x in anciens:
            f.write(json.dumps(x, ensure_ascii=False) + "\n")
    L = ["| Panne | Cause | Decision | Niveau | Regle | Appliquee | Verifiee | Builds | Details |",
         "|---|---|---|---|---|---|---|---|---|"]
    for x in anciens:
        v = x.get("verifie")
        L.append("| {panne} | {cause} | {decision} | {niveau} | {r} | {a} | {v} | {builds} | {d} |".format(
            r=x.get("regle") or "-", a="oui" if x.get("applique") else "non",
            v="n/a" if v is None else ("oui" if v else "NON"), d=(x.get("details") or "")[:90], **{
                k: x.get(k) for k in ("panne", "cause", "decision", "niveau", "builds")}))
    open(MD, "w", encoding="utf-8").write("\n".join(L) + "\n")


def main():
    approuve = "--approuve" in sys.argv
    panne = json.load(open(ETAT, encoding="utf-8")).get("panne", "?")   # etiquette seulement
    print(f"== Reparateur v2, panne {panne} (diagnostic sur schema et donnees, pas sur le YAML)")
    appliquees, touchees = [], set()
    rec = {"panne": panne, "cause": None, "decision": None, "regle": None, "applique": False,
           "verifie": None, "details": "", "niveau": 1, "nb_valeurs": None}

    for tour in range(3):
        trouv = diagnostiquer()
        if not trouv:
            break
        for f in trouv:
            print(f"   trouve : {f['table']} | {f['cause']} | {f['decision']} | {f['regle']} | {f['raison']}")
        bloq = [f for f in trouv if f["decision"] in ("escalader", "ne_pas_reparer")]
        if bloq:
            b = next((f for f in bloq if f["decision"] == "ne_pas_reparer"), bloq[0])
            rec.update(cause=b["cause"], decision=b["decision"], niveau=b["niveau"],
                       nb_valeurs=b["nb_valeurs"],
                       details=f"aucune reparation appliquee : {b['raison']}")
            break
        if any(f["decision"] == "approbation" for f in trouv) and not approuve:
            n2 = next(f for f in trouv if f["decision"] == "approbation")
            rec.update(cause=n2["cause"], decision="approbation", regle="mapping_valeur",
                       niveau=n2["niveau"], nb_valeurs=n2["nb_valeurs"], sqls=n2["sqls"],
                       details="proposition (non appliquee) : " + " ; ".join(n2["sqls"]))
            break
        for f in trouv:
            appliquer(f["sqls"])
            appliquees.append(f)
            touchees.add(f["table"])
            print(f"   applique : {f['regle']} sur {f['table']} ({f['raison']})")
    else:
        rec.update(cause="ecart_inconnu", decision="escalader", niveau=niveau_politique("ecart_inconnu"),
                   details="plafond de 3 tours de diagnostic atteint")

    if rec["decision"] is None:
        rc, echecs = build()
        if rc == 0:
            if appliquees:
                ecarts = empreinte_identique(sorted(touchees))
                rec.update(decision="reparer", applique=True, verifie=not ecarts,
                           cause=appliquees[0]["cause"],
                           regle="+".join(sorted({f["regle"] for f in appliquees})),
                           niveau=max(f["niveau"] for f in appliquees),
                           nb_valeurs=appliquees[0]["nb_valeurs"],
                           details=" ; ".join(f["raison"] for f in appliquees)
                           + (f" ; ECART vs base saine : {ecarts}" if ecarts else " ; identique a la base saine"))
            elif RETRIES:
                rec.update(cause="verrou_transitoire", decision="reparer", regle="retry", applique=True,
                           details=f"acces a la base apres {RETRIES} attente(s) de 15 s")
            else:
                rec.update(cause=None, decision="aucune_panne", details="schema, donnees et build sains")
        else:
            rec.update(cause="ecart_inconnu", decision="escalader", niveau=niveau_politique("ecart_inconnu"),
                       details=f"build en echec sans ecart detecte : {echecs[:3]}")
    rec.update(builds=BUILDS, date=time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime()))
    ecrire_journal(rec)
    print(json.dumps(rec, indent=1, ensure_ascii=False))


if __name__ == "__main__":
    main()
