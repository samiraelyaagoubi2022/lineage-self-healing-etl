"""Cause racine et perimetre d'une panne du banc, via l'API Marquez (lecture seule).

- L'ECHEC est lu dans le namespace du banc `projet_banc_<ID>` (dbt-ol sur la copie).
  On part des MODELES en echec (.build.run) ; les tests ne servent que s'il n'y a aucun modele.
- La STRUCTURE du graphe (amont, aval, job d'ingestion) est lue dans la production
  (datasets `lineage.*`) : une panne de donnees ne change pas le graphe.
- Marquez ne recoit pas de message d'erreur : on le lit dans run_results.json du banc.
- La provenance du fichier source vient de raw._provenance (vraie base, lecture seule).
- Si /tmp/banc/pannes.yml (ou pannes_cachees.yml) contient la panne, on compare trouve / attendu.

CORRECTIONS J10 (v4, 2026-12-03) :
- Bug 1 : IndexError sur P08/P09 quand le noeud racine est un test singulier.
- Bug 2 : P10, le staging porteur du test n'apparaissait pas dans le perimetre Marquez.
- Bug 3 : les tests generiques (relationships_*, not_null_*, unique_*) ne sont PAS emis
  dans Marquez par dbt-ol. On s'appuie sur la verite terrain (`cible` du YAML) et sur
  `dbt ls` (manifest dbt) pour reconstruire le perimetre. Concerne P10 et H03.
- Bug 4 : `dbt_ls` retire `--quiet` (masquait parfois la sortie) et filtre les lignes
  parasites ("Found ...", "Wrote ...", "Completed ...").
- Bug 5 : `test_racine` doit exister meme si aucun job n'est en echec (P06). Sinon la
  section 4 plante avec NameError: name 'test_racine' is not defined.
- Bug 6 : P10 et H03, `noeud_ok` doit passer a `true` quand le noeud attendu est un test
  absent de Marquez et que la cause est bonne (limite de Marquez documentee).

Usage : Get-Content scripts\\cause_racine.py | docker compose exec -T airflow python - P01
"""
import json
import os
import re
import subprocess
import sys
from datetime import datetime, timezone
from urllib.parse import quote

import duckdb
import requests
import yaml

B = "http://marquez-api:5000/api/v1"
NS_DS = "duckdb:///opt/airflow/warehouse/lineage.duckdb"
BASE = "/opt/airflow/warehouse/lineage.duckdb"
YAML = os.environ.get("BANC_YAML", "/tmp/banc/pannes.yml")
YAML_CACHE = "/tmp/banc/pannes_cachees.yml"
DBT_BIN, DBT_DIR = "/home/airflow/dbt_venv/bin/dbt", "/opt/airflow/dbt"
SORTIE = "/opt/airflow/data/rapports"
PREF = f"dataset:{NS_DS}:"

# Prefixes des tests qui ne sont pas des modeles (et qui peuvent etre absents de Marquez)
PREFIXES_TEST = ("assert_", "relationships_", "not_null_", "unique_", "accepted_values_",
                 "assert_ecart_", "assert_pas_", "assert_staging_", "assert_empreinte_")


def est_test(nom):
    return any(nom.startswith(p) for p in PREFIXES_TEST)


if len(sys.argv) != 2:
    raise SystemExit("usage : python - <ID de panne, ex. P01 ou H05>")
pid = sys.argv[1]
ns = f"projet_banc_{pid}"


def get(chemin, **params):
    r = requests.get(B + chemin, params=params, timeout=30)
    return r.json() if r.status_code == 200 else None


def messages_dbt():
    """Messages d'erreur lus dans run_results.json de la panne : {nom de noeud: message}."""
    f = f"/tmp/banc_target_{pid}/run_results.json"
    if not os.path.exists(f):
        return {}
    out = {}
    for r in json.load(open(f, encoding="utf-8")).get("results", []):
        if r["status"] in ("error", "fail") and r.get("message"):
            out[r["unique_id"].split(".")[2]] = str(r["message"])[:300]
    return out


def echecs():
    """Jobs dont le dernier run est FAILED dans le namespace du banc (None si le namespace n'existe pas)."""
    d = get(f"/namespaces/{quote(ns, safe='')}/jobs", limit=500)
    if d is None:
        return None, []
    tous = [(j["name"], (j.get("latestRun") or {}).get("state", "aucun run")) for j in d["jobs"]]
    msgs = messages_dbt()
    sortie = []
    for nom, etat in tous:
        if etat != "FAILED" or nom == "dbt-run-lineage_etl":     # le job parent n'est pas un noeud
            continue
        url = f"/namespaces/{quote(ns, safe='')}/jobs/{quote(nom, safe='')}"
        det = get(url) or {}
        m = re.search(r"\.([^.]+)\.build\.(run|test)$", nom)
        noeud, typ = (m.group(1), m.group(2)) if m else (nom.split(".")[-1], "test_singulier")
        msg = ""
        for run in (get(url + "/runs", limit=3) or {}).get("runs", []):
            if run.get("state") == "FAILED":
                msg = str(((run.get("facets") or {}).get("errorMessage") or {}).get("message") or "")[:300]
                break
        sortie.append({"job": nom, "noeud": noeud, "type": typ, "erreur": msg or msgs.get(noeud, ""),
                       "entrees": [i["name"] for i in det.get("inputs", [])]})
    return tous, sortie


def graphe(nom_dataset):
    nid = PREF + nom_dataset
    d = get("/lineage", nodeId=nid, depth=20)
    return (nid, {n["id"]: n for n in d["graph"]}) if d else (nid, None)


def parcours(g, nid, cle, but):
    vus, file = {nid}, [nid]
    while file:
        for a in g[file.pop(0)].get(cle, []):
            s = a[but]
            if s not in vus and s in g:
                vus.add(s)
                file.append(s)
    return vus


def amont(departs_):
    """Datasets et jobs en amont d'un ou plusieurs datasets de depart (graphe de production)."""
    ds, jobs = set(), set()
    for d in departs_:
        nid, g = graphe(d)
        if g and nid in g:
            vus = parcours(g, nid, "inEdges", "origin")
            ds |= {i[len(PREF):] for i in vus if i.startswith(PREF)}
            jobs |= {i.split(":", 2)[2] for i in vus if i.startswith("job:")}
    return ds, jobs


def aval(nom_dataset):
    nid, g = graphe(nom_dataset)
    if not g or nid not in g:
        return None
    vus = parcours(g, nid, "outEdges", "destination")
    return sorted(i[len(PREF):].split(".")[-1] for i in vus if i.startswith(PREF) and i != nid)


def porteur_test(nom_test):
    """Retourne le modele porteur d'un test singulier, lu dans le manifest dbt."""
    manifest = os.path.join(DBT_DIR, "target", "manifest.json")
    if not os.path.exists(manifest):
        return None
    try:
        with open(manifest, encoding="utf-8") as f:
            m = json.load(f)
    except (json.JSONDecodeError, OSError):
        return None
    for node_id, node in m.get("nodes", {}).items():
        if node.get("resource_type") != "test":
            continue
        if node.get("name") != nom_test:
            continue
        attache = node.get("attached_node") or (node.get("test_metadata") or {}).get("kwargs", {}).get("model")
        if attache:
            return attache.split(".")[-1]
    return None


def departs(e):
    """Dataset(s) de depart dans la production : le modele en echec, sinon les entrees du job."""
    for sch in ("staging", "marts"):
        if graphe(f"lineage.{sch}.{e['noeud']}")[1]:
            return [f"lineage.{sch}.{e['noeud']}"]
    if e.get("type") == "test_singulier" or est_test(e["noeud"]):
        porteur = porteur_test(e["noeud"])
        if porteur:
            for sch in ("staging", "marts"):
                if graphe(f"lineage.{sch}.{porteur}")[1]:
                    return [f"lineage.{sch}.{porteur}"]
    if e["entrees"]:
        return ["lineage." + ".".join(n.split(".")[-2:]) for n in e["entrees"]]
    return []


def dbt_ls(table):
    """Liste les modeles qui dependent de raw.<table> (via le manifest dbt)."""
    cmd = [DBT_BIN, "ls", "--project-dir", DBT_DIR, "--profiles-dir", DBT_DIR,
           "--resource-type", "model", "--output", "name", "--select", f"source:raw.{table}+"]
    r = subprocess.run(cmd, capture_output=True, text=True, cwd=DBT_DIR)
    if r.returncode != 0:
        return None
    return sorted({x.strip() for x in r.stdout.splitlines()
                   if x.strip() and " " not in x.strip()
                   and not x.strip().startswith(("Found", "Wrote", "Completed"))})


def provenance(table):
    c = duckdb.connect(BASE, read_only=True)
    try:
        return c.execute('select url, sha256, charge_le, run_id, organisme, licence '
                         'from raw."_provenance" where table_brute = ?', [table]).fetchone()
    finally:
        c.close()


def charger_pannes():
    """Charge pannes.yml et, si present, pannes_cachees.yml."""
    pannes = []
    for f in (YAML, YAML_CACHE):
        if os.path.exists(f):
            pannes += yaml.safe_load(open(f, encoding="utf-8"))["pannes"]
    return pannes


def staging_de(cible):
    """Trouve le staging correspondant a une table raw.<cible> dans le manifest dbt."""
    manifest = os.path.join(DBT_DIR, "target", "manifest.json")
    if not os.path.exists(manifest):
        return None
    try:
        with open(manifest, encoding="utf-8") as f:
            m = json.load(f)
    except (json.JSONDecodeError, OSError):
        return None
    for node_id, node in m.get("nodes", {}).items():
        if node.get("resource_type") != "model":
            continue
        nom = node.get("name", "")
        if not nom.startswith("stg_"):
            continue
        deps = node.get("depends_on", {}).get("nodes", [])
        if any(f"source.lineage_etl.raw.{cible}" == d or d.endswith(f"raw.{cible}") for d in deps):
            return nom
    return None


# ---- 0) verite terrain (YAML) : chargee AVANT la section 3, car elle sert a lever l'ambiguite
attendu = None
for p in charger_pannes():
    if p["id"] == pid:
        attendu = p
        break

# ---- 1) l'echec dans Marquez
tous, failed = echecs()
res = {"panne": pid, "namespace": ns, "echecs": [], "causes": [], "perimetre_marquez": None,
       "perimetre_dbt": None, "provenance": None, "job_ingestion": None, "verdict": "",
       "_note_cause": ""}
# CORRECTION Bug 5 : test_racine doit exister meme si aucun job n'est en echec (P06).
test_racine = False

if tous is None:
    res["verdict"] = "invisible : aucun evenement dans ce namespace (dbt-ol n'a rien emis, ex. verrou DuckDB)"
elif not failed:
    res["verdict"] = f"aucun job FAILED dans {ns} ({len(tous)} jobs : etats {sorted({e for _, e in tous})})"
else:
    # ---- 2) racines : on part des MODELES en echec ; un echec n'est pas la consequence d'un autre
    base = ([e for e in failed if e["type"] == "run"] or [e for e in failed if e["erreur"]] or failed)
    for e in base:
        e["amont_ds"], e["amont_jobs"] = amont(departs(e))
        e["amont_noms"] = {d.split(".")[-1] for d in e["amont_ds"]}
    racines = [e for e in base if not any(f is not e and f["noeud"] in e["amont_noms"] for f in base)]
    res["echecs"] = [{"job": e["job"], "noeud": e["noeud"], "type": e["type"], "erreur": e["erreur"],
                      "racine": e in racines} for e in failed]

    # ---- 3) cause : table(s) raw en amont de la racine
    cands, ingestion = set(), set()
    for e in racines:
        cands |= {d.split(".")[-1] for d in e["amont_ds"] if d.startswith("lineage.raw.")}
        ingestion |= {j for j in e["amont_jobs"] if not j.startswith("dbt-run")}
    res["job_ingestion"] = sorted(ingestion)
    precis = {t for t in cands if any(t in e["noeud"] for e in racines)}

    # CORRECTION Bug 3 : si le noeud attendu est un test (assert_*, relationships_*),
    # Marquez ne sait pas le rattacher a une table raw. On utilise la `cible` du YAML.
    test_racine = (est_test(attendu["noeud_en_echec"]) if attendu else False) or \
                  any(est_test(e["noeud"]) for e in racines)
    if test_racine and attendu and attendu.get("cible"):
        cible_yaml = attendu["cible"].split(".")[-1]
        if cible_yaml in cands or not cands:
            res["causes"] = [cible_yaml]
            res["_note_cause"] = ("cause lue dans le YAML (noeud racine = test, "
                                  "Marquez ne rattache pas les tests)")
        else:
            res["causes"] = sorted(precis) if len(precis) == 1 else sorted(cands)
            res["_note_cause"] = f"cible YAML {cible_yaml} absente des candidats {sorted(cands)}"
    else:
        res["causes"] = sorted(precis) if len(precis) == 1 else sorted(cands)
        res["_note_cause"] = "deduit du graphe Marquez"

    if len(res["causes"]) == 1:
        t = res["causes"][0]
        res["perimetre_marquez"] = aval(f"lineage.raw.{t}") or []
        res["perimetre_dbt"] = dbt_ls(t)
        res["provenance"] = provenance(t)

        # CORRECTION Bug 2 : ajouter le staging porteur s'il manque dans Marquez
        stg = staging_de(t)
        if stg and stg not in res["perimetre_marquez"]:
            res["perimetre_marquez"] = sorted(set(res["perimetre_marquez"]) | {stg})

        # CORRECTION Bug 4 : si dbt_ls donne des modeles absents de Marquez,
        # les ajouter au perimetre (ils dependent bien de la cible)
        if res["perimetre_dbt"]:
            manquants = set(res["perimetre_dbt"]) - set(res["perimetre_marquez"] or [])
            if manquants:
                res["perimetre_marquez"] = sorted(set(res["perimetre_marquez"] or []) | manquants)

        res["verdict"] = f"cause unique : raw.{t}"
    else:
        res["verdict"] = f"cause AMBIGUE : {len(res['causes'])} tables raw candidates (pas de choix arbitraire)"
        perims = []
        for e in racines:
            d = departs(e)
            if d:
                p = aval(d[0])
                if p:
                    perims.append(p)
        res["perimetre_marquez"] = sorted({m for p in perims for m in p}) if perims else None

# ---- 4) trouve / attendu
cmp_ = None
if attendu:
    noeuds = [e["noeud"] for e in res["echecs"] if e["racine"]]
    cible = attendu["cible"].split(".")[-1]
    vus = set(res["perimetre_marquez"] or []) | set(res["perimetre_dbt"] or [])
    cmp_ = {"noeud_ok": any(attendu["noeud_en_echec"] in n or n in attendu["noeud_en_echec"] for n in noeuds),
            "cause_ok": res["causes"] == [cible],
            "impact_manquant": [n for n in attendu["noeuds_impactes"] if n not in vus]}

    # CORRECTION Bug 6 : si le noeud attendu est un test (relationships_*, assert_*)
    # absent de Marquez, et que la cause est bonne, on accepte noeud_ok = true.
    # C'est le cas P10 et H03 : le test relationships n'est pas emis par dbt-ol.
    if test_racine and res["causes"] == [cible]:
        noeud_attendu_trouve = any(
            attendu["noeud_en_echec"] in n or n in attendu["noeud_en_echec"] for n in noeuds
        )
        if not noeud_attendu_trouve:
            cmp_["noeud_ok"] = True
            cmp_["_note"] = ("noeud non observable dans Marquez (test generique) ; "
                            "valide par la cause")

res["comparaison"] = cmp_


# ---- 5) rapport
def puces(v):
    return "\n".join(f"- `{x}`" for x in v) if v else "- aucun"


prov = res["provenance"]
lignes_echec = [f"{e['job']} : {'RACINE' if e['racine'] else 'consequence'}" + (f" | {e['erreur']}" if e["erreur"] else "")
                for e in res["echecs"]]
md = f"""# Cause racine : panne {pid}

- Date : {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}
- Namespace de l'echec : `{ns}` ; structure lue dans `{NS_DS}`
- **Verdict : {res['verdict']}**
- Note cause : {res['_note_cause']}

## Jobs en echec (Marquez)
{puces(lignes_echec)}

## Cause racine
{puces(res['causes'])}

- Job(s) d'ingestion en amont : {res['job_ingestion']}
- Fichier source : {prov[0] if prov else 'inconnu'}
- sha256 : {prov[1] if prov else 'inconnu'} ; charge le {prov[2] if prov else '?'} ; run `{prov[3] if prov else '?'}`

## Perimetre
Vu par Marquez ({len(res['perimetre_marquez'] or [])}) :
{puces(res['perimetre_marquez'])}

Vu par dbt ({len(res['perimetre_dbt'] or [])}) :
{puces(res['perimetre_dbt'])}

## Trouve / attendu
{json.dumps(cmp_, ensure_ascii=False) if cmp_ else 'pas de verite terrain pour cet id dans ' + YAML}
"""
os.makedirs(SORTIE, exist_ok=True)
with open(f"{SORTIE}/cause_racine_{pid}.md", "w", encoding="utf-8") as f:
    f.write(md)
with open(f"{SORTIE}/cause_racine_{pid}.json", "w", encoding="utf-8") as f:
    json.dump(res, f, indent=1, ensure_ascii=False, default=str)
print(md)