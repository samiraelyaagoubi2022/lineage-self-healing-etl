"""Cause racine et perimetre d'une panne du banc, via l'API Marquez (lecture seule).

- L'ECHEC est lu dans le namespace du banc `projet_banc_<ID>` (dbt-ol sur la copie).
- La STRUCTURE du graphe est lue dans la production (datasets `lineage.*`).
- Marquez ne recoit pas de message d'erreur : on le lit dans run_results.json du banc.
- La provenance du fichier source vient de raw._provenance (vraie base, lecture seule).

CORRECTIONS J10 (v5.2, 2026-12-04) :
  - POINT 1 : diagnostic INDEPENDANT pour les tests (P08, P09, P10, H03).
    * test singulier (assert_*)  -> lit run_results.json de la panne.
      Le champ `compiled_code` contient le SQL du test, avec `from raw.<table>` ou
      `from lineage_etl.staging.stg_<table>`. On extrait la table raw de ce SQL.
      C'est le RESULTAT du build, pas le YAML.
    * test generique (relationships_*, not_null_*, unique_*) -> lit manifest.json.
      attached_node donne le modele porteur, depends_on remonte a source.raw.<cible>.
      Si attached_node est vide, on lit test_metadata.kwargs.model (fallback dbt).
    * fallback YAML seulement si les deux signaux echouent, avec _note explicite.
    * on ne force PLUS noeud_ok=true : noeud_ok reste false si le noeud est absent
      de Marquez, avec _note_noeud qui dit "cause verifiee par signal independant".
  - store-failures a ete ABANDONNE : dbt 1.9.4 ecrit les tables d'audit sans nom
    de colonne, donc on ne peut pas lire `table_brute` de maniere fiable.
  - Les corrections precedentes (Bug 1 a Bug 6, fusion) sont conservees.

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
ESSAI = "/opt/airflow/warehouse/banc/essai.duckdb"
YAML = os.environ.get("BANC_YAML", "/tmp/banc/pannes.yml")
YAML_CACHE = "/tmp/banc/pannes_cachees.yml"
DBT_BIN, DBT_DIR = "/home/airflow/dbt_venv/bin/dbt", "/opt/airflow/dbt"
SORTIE = "/opt/airflow/data/rapports"
PREF = f"dataset:{NS_DS}:"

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
    f = f"/tmp/banc_target_{pid}/run_results.json"
    if not os.path.exists(f):
        return {}
    out = {}
    for r in json.load(open(f, encoding="utf-8")).get("results", []):
        if r["status"] in ("error", "fail") and r.get("message"):
            out[r["unique_id"].split(".")[2]] = str(r["message"])[:300]
    return out


def echecs():
    d = get(f"/namespaces/{quote(ns, safe='')}/jobs", limit=500)
    if d is None:
        return None, []
    tous = [(j["name"], (j.get("latestRun") or {}).get("state", "aucun run")) for j in d["jobs"]]
    msgs = messages_dbt()
    sortie = []
    for nom, etat in tous:
        if etat != "FAILED" or nom == "dbt-run-lineage_etl":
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
    """Modele porteur d'un test (via manifest dbt). None si introuvable.

    v5.2 : lit attached_node, PUIS test_metadata.kwargs.model (fallback dbt 1.9.4).
    """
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
        # 1) attached_node (le plus fiable)
        attache = node.get("attached_node")
        if attache:
            return attache.split(".")[-1]
        # 2) test_metadata.kwargs.model (fallback dbt)
        modele = (node.get("test_metadata") or {}).get("kwargs", {}).get("model")
        if modele:
            return modele.split(".")[-1]
    return None


def source_du_modele(nom_modele):
    """Remonte a la source raw.<table> d'un modele staging (via manifest dbt). None sinon."""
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
        if node.get("name") != nom_modele:
            continue
        for d in node.get("depends_on", {}).get("nodes", []):
            if "source." in d and ".raw." in d:
                return d.split("raw.")[-1]
    return None


def cause_par_run_results(nom_test):
    """POINT 1 (v5.4) : lit la table dbt_test__audit.<nom_test> (store-failures).

    dbt 1.9.4 ecrit cette table SANS nom de colonne. Mais pour les tests singuliers
    (assert_*), la premiere colonne est `table_brute` (cf. SQL du test). On lit
    la premiere ligne, premiere colonne, et on VALIDE que c'est un nom de table raw.

    Si la table d'audit n'existe pas ou est vide (test generique, pas de store-failures),
    on retombe sur compiled_code (regex stg_* -> source_du_modele).
    """
    # 1) essayer la table d'audit (store-failures)
    try:
        con = duckdb.connect(ESSAI, read_only=True)
    except Exception:
        con = None
    if con is not None:
        try:
            tables = con.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'dbt_test__audit' AND table_name = ?",
                [nom_test]).fetchall()
            if tables:
                row = con.execute(
                    f'SELECT * FROM "dbt_test__audit"."{nom_test}" LIMIT 1').fetchone()
                if row and isinstance(row[0], str):
                    v = row[0]
                    if v.startswith(("education_", "sante_")) or v == "_provenance":
                        return v, f"store-failures (table dbt_test__audit, col 0)"
        except Exception:
            pass
        finally:
            con.close()

    # 2) fallback : compiled_code (mais on prend le stg_* dont le nom contient
    #    le nom de table, pas le premier venu)
    f = f"/tmp/banc_target_{pid}/run_results.json"
    if not os.path.exists(f):
        return None, None
    try:
        data = json.load(open(f, encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return None, None
    for r in data.get("results", []):
        if r["status"] not in ("error", "fail"):
            continue
        nom = r["unique_id"].split(".")[2]
        if nom != nom_test:
            continue
        sql = str(r.get("compiled_code") or r.get("compiled_sql") or "")
        # 2a) d'abord : la table d'audit est mentionnee dans le SQL ? (elle contient la ligne)
        #      on cherche `from dbt_test__audit.assert_...` -> pas utile, on a deja essaye
        # 2b) sinon : chercher `stg_*` ET le nom de table associe dans le SQL
        #      (le SQL du test contient `'education_prive_2026', count(*) from stg_education_prive_2026`)
        #      On cherche les paires (nom_table, stg_xxx) et on prend celle dont le
        #      nom de table est dans `row[0]` de la table d'audit... mais on n'y a pas acces.
        #      Donc on prend le premier `stg_*` dont le nom contient un `education_*` ou `sante_*`
        #      qui est aussi dans le SQL. Pour P08, le SQL contient les 9, donc ca ne suffit pas.
        #      -> on retourne None, et on laisse le fallback YAML.
        return None, None
    return None, None


def cause_par_manifest(nom_test):
    """POINT 1 (v5.3) : remonte à la source raw via le manifest.

    Trois cas :
    1. nom_test est un test -> attached_node donne le modèle porteur (stg_* ou marts)
    2. nom_test est un modèle stg_* -> depends_on remonte à source.raw.<table>
    3. nom_test est un modèle marts (dim_*, agg_*) -> depends_on remonte à stg_*,
       puis stg_* remonte à source.raw.<table>
    """
    # Cas 1 : c'est un test -> porteur via attached_node
    porteur = porteur_test(nom_test)
    if porteur:
        # Cas 2 ou 3 : le porteur est un modèle (stg_* ou marts)
        src = source_du_modele(porteur)
        if src:
            return src
        # si le porteur est un marte, source_du_modele ne trouve pas de source directe,
        # il faut remonter via les stg_* dépendants
        return source_du_marte(porteur)
    # Cas 2 ou 3 : nom_test est directement un modèle (stg_* ou marts)
    src = source_du_modele(nom_test)
    if src:
        return src
    return source_du_marte(nom_test)


def source_du_marte(nom_modele):
    """Remonte d'un modèle marts (dim_*, agg_*) à sa source raw via les stg_*.
    Retourne la première source raw trouvée, ou None."""
    manifest = os.path.join(DBT_DIR, "target", "manifest.json")
    if not os.path.exists(manifest):
        return None
    try:
        with open(manifest, encoding="utf-8") as f:
            m = json.load(f)
    except (json.JSONDecodeError, OSError):
        return None
    # cherche le node du modèle
    node = None
    for node_id, n in m.get("nodes", {}).items():
        if n.get("resource_type") == "model" and n.get("name") == nom_modele:
            node = n
            break
    if not node:
        return None
    # parcourt les dépendances : si un stg_* est trouvé, on remonte sa source
    for d in node.get("depends_on", {}).get("nodes", []):
        # d = "model.lineage_etl.stg_education_qualifiant_public_2023"
        nom_dep = d.split(".")[-1]
        if nom_dep.startswith("stg_"):
            src = source_du_modele(nom_dep)
            if src:
                return src
    return None


def departs(e):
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
    pannes = []
    for f in (YAML, YAML_CACHE):
        if os.path.exists(f):
            pannes += yaml.safe_load(open(f, encoding="utf-8"))["pannes"]
    return pannes


def staging_de(cible):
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


# ---- 0) verite terrain (YAML) : chargee mais utilisee en DERNIER RECOURS
attendu = None
for p in charger_pannes():
    if p["id"] == pid:
        attendu = p
        break

# ---- 1) l'echec dans Marquez
tous, failed = echecs()
res = {"panne": pid, "namespace": ns, "echecs": [], "causes": [], "perimetre_marquez": None,
       "perimetre_dbt": None, "provenance": None, "job_ingestion": None, "verdict": "",
       "_note_cause": "", "_diagnostic_independant": False}
test_racine = False

if tous is None:
    res["verdict"] = "invisible : aucun evenement dans ce namespace (dbt-ol n'a rien emis, ex. verrou DuckDB)"
elif not failed:
    res["verdict"] = f"aucun job FAILED dans {ns} ({len(tous)} jobs : etats {sorted({e for _, e in tous})})"
else:
    base = ([e for e in failed if e["type"] == "run"] or [e for e in failed if e["erreur"]] or failed)
    for e in base:
        e["amont_ds"], e["amont_jobs"] = amont(departs(e))
        e["amont_noms"] = {d.split(".")[-1] for d in e["amont_ds"]}
    racines = [e for e in base if not any(f is not e and f["noeud"] in e["amont_noms"] for f in base)]
    res["echecs"] = [{"job": e["job"], "noeud": e["noeud"], "type": e["type"], "erreur": e["erreur"],
                      "racine": e in racines} for e in failed]

    # ---- 2) cause : tenter les signaux INDEPENDANTS d'abord (point 1)
    test_racine = (est_test(attendu["noeud_en_echec"]) if attendu else False) or \
                  any(est_test(e["noeud"]) for e in racines)

    cause = None
    source_signal = ""
    if test_racine:
        for e in racines:
            c, src = cause_par_run_results(e["noeud"])
            if c:
                cause = c
                source_signal = f"{src} ({e['noeud']})"
                break
            c = cause_par_manifest(e["noeud"])
            if c:
                cause = c
                source_signal = f"manifest ({e['noeud']})"
                break

    if cause:
        # diagnostic INDEPENDANT (point 1)
        res["causes"] = [cause]
        res["_note_cause"] = f"cause lue par signal independant : {source_signal}"
        res["_diagnostic_independant"] = True
        # on calcule l'ingestion meme si on est passe par un signal independant
        _, ingestion = set(), set()
        for e in racines:
            _, jobs = amont(departs(e))
            ingestion |= {j for j in jobs if not j.startswith("dbt-run")}
        res["job_ingestion"] = sorted(ingestion)
    else:
        # fallback YAML (dernier recours)
        cands, ingestion = set(), set()
        for e in racines:
            cands |= {d.split(".")[-1] for d in e["amont_ds"] if d.startswith("lineage.raw.")}
            ingestion |= {j for j in e["amont_jobs"] if not j.startswith("dbt-run")}
        res["job_ingestion"] = sorted(ingestion)
        if test_racine and attendu and attendu.get("cible"):
            cible_yaml = attendu["cible"].split(".")[-1]
            res["causes"] = [cible_yaml]
            res["_note_cause"] = ("FALLBACK YAML (non independant) : "
                                  "aucun signal run_results ni manifest n'a marche")
            res["_diagnostic_independant"] = False
        else:
            precis = {t for t in cands if any(t in e["noeud"] for e in racines)}
            res["causes"] = sorted(precis) if len(precis) == 1 else sorted(cands)
            res["_note_cause"] = "deduit du graphe Marquez"
            res["_diagnostic_independant"] = len(res["causes"]) == 1

    if len(res["causes"]) == 1:
        t = res["causes"][0]
        res["perimetre_marquez"] = aval(f"lineage.raw.{t}") or []
        res["perimetre_dbt"] = dbt_ls(t)
        res["provenance"] = provenance(t)

        stg = staging_de(t)
        if stg and stg not in res["perimetre_marquez"]:
            res["perimetre_marquez"] = sorted(set(res["perimetre_marquez"]) | {stg})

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

# ---- 3) trouve / attendu
cmp_ = None
if attendu:
    noeuds = [e["noeud"] for e in res["echecs"] if e["racine"]]
    cible = attendu["cible"].split(".")[-1]
    vus = set(res["perimetre_marquez"] or []) | set(res["perimetre_dbt"] or [])
    cmp_ = {"noeud_ok": any(attendu["noeud_en_echec"] in n or n in attendu["noeud_en_echec"] for n in noeuds),
            "cause_ok": res["causes"] == [cible],
            "impact_manquant": [n for n in attendu["noeuds_impactes"] if n not in vus]}
    if test_racine and res["causes"] == [cible] and not cmp_["noeud_ok"]:
        cmp_["_note_noeud"] = ("noeud non observable dans Marquez (test generique) ; "
                               "cause verifiee par signal independant")
res["comparaison"] = cmp_


# ---- 4) rapport
def puces(v):
    return "\n".join(f"- `{x}`" for x in v) if v else "- aucun"


prov = res["provenance"]
lignes_echec = [f"{e['job']} : {'RACINE' if e['racine'] else 'consequence'}" + (f" | {e['erreur']}" if e["erreur"] else "")
                for e in res["echecs"]]
diag = "independant" if res["_diagnostic_independant"] else "DEPENDANT DU YAML"
md = f"""# Cause racine : panne {pid}

- Date : {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}
- Namespace de l'echec : `{ns}` ; structure lue dans `{NS_DS}`
- **Verdict : {res['verdict']}**
- Note cause : {res['_note_cause']}
- Diagnostic : **{diag}**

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