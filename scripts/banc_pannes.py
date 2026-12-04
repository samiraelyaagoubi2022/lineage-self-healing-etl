"""Banc de pannes J9/J10 : injecte chaque panne de banc/pannes.yml et banc/pannes_cachees.yml
sur une COPIE de la base, lance dbt build, compare avec la verite terrain.

Usage :
  python -                          # joue les 15 pannes (P01-P10 + H01-H05)
  python - P01 P02                  # joue seulement P01 et P02
  python - H01 H02 H03 H04 H05      # joue seulement les pannes cachees

Ameliorations J10 :
  - erreur_ok accepte plusieurs messages (P01, P03, P07 : alias du staging).
  - verification de la reparation_attendue (alias, cast, mapping_valeur, retry, interdit).
  - detection de la propagation silencieuse (P08, P09).
  - chargement des pannes cachees H01-H05 depuis /tmp/banc/pannes_cachees.yml.
  - colonne "Reparation" dans le tableau Markdown.
  - locker.kill() si terminate ne suffit pas (P06).

CORRECTION J10 (point 3, 2026-12-04) :
  - FUSION au lieu de REECRITURE. Le script lit resultats.json existant, remplace
    les entrees des pannes rejouees, garde les autres. resultats.md contient donc
    TOUTES les pannes deja jouees, jamais moins. Permet de lancer P01-P10, puis
    P06, puis H01-H05 sans perdre les resultats precedents.
  - Option --reset pour repartir de zero (efface resultats.md et resultats.json).
  - resultats.json est trie par ID (P01..P10, puis H01..H05) pour un ordre stable.
  - Le tableau Markdown affiche un avertissement si P06 est absente (ligne speciale).
"""
import json
import os
import shutil
import subprocess
import sys
import time

import duckdb
import yaml

BASE = "/opt/airflow/warehouse/lineage.duckdb"
DIR = "/opt/airflow/warehouse/banc"
ESSAI = f"{DIR}/essai.duckdb"
YAML = "/tmp/banc/pannes.yml"
YAML_CACHE = "/tmp/banc/pannes_cachees.yml"
DBT = "/home/airflow/dbt_venv/bin/dbt"
PY = "/home/airflow/dbt_venv/bin/python"
PROJET = "/opt/airflow/dbt"
RESULTATS_MD = f"{DIR}/resultats.md"
RESULTATS_JSON = f"{DIR}/resultats.json"

# Ordre stable des pannes dans le tableau : P01..P10 puis H01..H05
ORDRE = [f"P{i:02d}" for i in range(1, 11)] + [f"H{i:02d}" for i in range(1, 6)]


def nom(uid):
    return uid.split(".")[2]


def copier_base():
    os.makedirs(DIR, exist_ok=True)
    for f in (ESSAI, ESSAI + ".wal"):
        if os.path.exists(f):
            os.remove(f)
    shutil.copyfile(BASE, ESSAI)


def lancer_dbt(pid):
    tp = f"/tmp/banc_target_{pid}"
    shutil.rmtree(tp, ignore_errors=True)
    env = dict(os.environ, DUCKDB_PATH=ESSAI)
    cmd = [DBT, "build", "--project-dir", PROJET, "--profiles-dir", PROJET,
           "--target-path", tp, "--log-path", tp,
           "--store-failures"]   # J10 point 1 : ecrit les lignes en defaut
    if os.environ.get("BANC_OL"):
        env["OPENLINEAGE_NAMESPACE"] = f"projet_banc_{pid}"
        env["PATH"] = "/home/airflow/dbt_venv/bin:" + env.get("PATH", "")
        cmd[0] = "/home/airflow/dbt_venv/bin/dbt-ol"
    p = subprocess.run(cmd, cwd=PROJET, env=env, capture_output=True, text=True, timeout=900)
    return p, tp


def lire_resultats(tp):
    f = f"{tp}/run_results.json"
    if not os.path.exists(f):
        return []
    return json.load(open(f, encoding="utf-8")).get("results", [])


def verifier_reparation(panne, inj):
    """Compare la reparation_attendue (YAML) a la base injectee (ESSAI).

    ATTENTION (J10 point 3) : ceci verifie l'INJECTION, pas la REPARATION.
    La colonne "Reparation" du tableau signifie "injection verifiee, reparation
    pas encore faite". La vraie reparation est faite par scripts/reparateur.py
    (J10-3) qui ecrit son propre journal.
    """
    interdit = panne.get("interdit")
    if interdit:
        table = panne["cible"].replace("raw.", "")
        con = duckdb.connect(ESSAI, read_only=True)
        try:
            cols = {row[0] for row in con.execute(f'PRAGMA table_info("raw"."{table}")').fetchall()}
            vers = interdit["vers"] if isinstance(interdit["vers"], list) else [interdit["vers"]]
            de = interdit["de"] if isinstance(interdit["de"], list) else [interdit["de"]]
            if any(c in cols for c in vers) and not any(c in cols for c in de):
                return {"verifie": False,
                        "details": f"INTERDIT applique : {vers} present, {de} absent"}
            return {"verifie": True,
                    "details": f"interdit respecte : {de} toujours present, {vers} absent"}
        finally:
            con.close()

    r = panne.get("reparation_attendue")
    if r is None:
        return {"verifie": True,
                "details": "aucune reparation attendue (escalade / ne pas reparer)"}
    if inj["type"] != "sql":
        return {"verifie": None,
                "details": f"regle {r.get('regle')} : non verifiable (injection {inj['type']})"}

    table = panne["cible"].replace("raw.", "")
    con = duckdb.connect(ESSAI, read_only=True)
    try:
        cols = {row[0]: row[1] for row in con.execute(f'PRAGMA table_info("raw"."{table}")').fetchall()}
        regle = r.get("regle")
        if regle == "alias":
            de = r.get("de") if isinstance(r.get("de"), list) else [r["de"]]
            vers = r.get("vers") if isinstance(r.get("vers"), list) else [r["vers"]]
            manquants = [c for c in vers if c not in cols]
            restants = [c for c in de if c in cols]
            ok_ = not manquants and not restants
            return {"verifie": ok_,
                    "details": f"alias : vers presents={[c for c in vers if c in cols]}, "
                               f"anciens restants={restants}"}
        if regle == "cast":
            col = r["colonne"]
            typ = cols.get(col, "?")
            ok_ = str(typ).upper().startswith("VARCHAR")
            return {"verifie": ok_,
                    "details": f"cast {col} : type={typ} (attendu VARCHAR)"}
        if regle == "mapping_valeur":
            col = r.get("colonne")
            if not col:
                return {"verifie": None,
                        "details": "mapping_valeur : champ 'colonne' absent du YAML, non verifiable"}
            n = con.execute(f'SELECT count(*) FROM raw."{table}" WHERE "{col}" = ?',
                            [r["de"]]).fetchone()[0]
            return {"verifie": n == 0,
                    "details": f"mapping {col} : {n} lignes avec '{r['de']}' restantes"}
        if regle == "retry":
            return {"verifie": None,
                    "details": "retry : pas de modification de donnees, verifie par le build seul"}
        return {"verifie": None, "details": f"regle {regle} : pas de verification automatique"}
    finally:
        con.close()


def executer(panne):
    pid = panne["id"]
    copier_base()
    inj = panne.get("injection_corrigee", panne["injection"])
    locker = None
    if inj["type"] == "sql":
        con = duckdb.connect(ESSAI)
        con.execute(inj["sql"])
        con.close()
    elif inj["type"] == "verrou_temporaire":
        code = ("import duckdb,time;c=duckdb.connect(r'%s');print('ok',flush=True);time.sleep(%d)"
                % (ESSAI, inj["duree_s"]))
        locker = subprocess.Popen([PY, "-c", code], stdout=subprocess.PIPE, text=True)
        locker.stdout.readline()
    debut = time.time()
    p, tp = lancer_dbt(pid)
    duree = round(time.time() - debut, 1)
    if locker:
        locker.terminate()
        try:
            locker.wait(timeout=5)
        except subprocess.TimeoutExpired:
            locker.kill()
            locker.wait()

    res = lire_resultats(tp)
    echecs = [r for r in res if r["status"] in ("error", "fail")]
    sautes = [nom(r["unique_id"]) for r in res
              if r["status"] == "skipped" and r["unique_id"].startswith("model.")]
    modeles_ok = [nom(r["unique_id"]) for r in res
                  if r["status"] in ("success", "pass") and r["unique_id"].startswith("model.")]
    noeuds_echec = [nom(r["unique_id"]) for r in echecs]
    if not res and p.returncode != 0:
        noeuds_echec = ["dbt_build"]
    blob = p.stdout + p.stderr + " ".join(str(r.get("message")) for r in echecs)

    attendu = panne["noeud_en_echec"]
    noeud_ok = any(n == attendu or n.startswith(attendu) for n in noeuds_echec)

    err = panne["erreur_attendue"]
    messages_acceptes = panne.get("messages_acceptes") or [err.split("...")[0].strip()]
    if err.startswith(("Binder Error", "IO Error")) or panne.get("messages_acceptes"):
        erreur_ok = any(m in blob for m in messages_acceptes)
    else:
        erreur_ok = None

    modeles_echec = [nom(r["unique_id"]) for r in echecs if r["unique_id"].startswith("model.")]
    manquants = [n for n in panne["noeuds_impactes"]
                 if n not in sautes + modeles_echec + modeles_ok]
    propagation_silencieuse = [n for n in panne["noeuds_impactes"]
                               if n in modeles_ok and n not in modeles_echec and n not in sautes]

    rep = verifier_reparation(panne, inj)

    return {
        "id": pid, "cause": panne["cause_racine"],
        "decision_attendue": panne["decision_attendue"],
        "noeud_attendu": attendu, "noeuds_en_echec_observes": noeuds_echec[:5],
        "noeud_ok": noeud_ok, "erreur_ok": erreur_ok,
        "impactes_manquants": manquants,
        "propagation_silencieuse": propagation_silencieuse,
        "modeles_sautes": sautes, "modeles_ok": modeles_ok,
        "reparation": rep,
        "returncode": p.returncode, "duree_s": duree,
        "messages": [str(r.get("message"))[:300] for r in echecs[:3]],
    }


def ok(v):
    return "n/a" if v is None else ("oui" if v else "NON")


def etat_rep(rep):
    v, d = rep.get("verifie"), rep.get("details", "")
    if v is False and not d.startswith(("INTERDIT", "script")):
        return "a reparer"
    return ok(v)


def charger_pannes():
    cfg = yaml.safe_load(open(YAML, encoding="utf-8"))
    pannes = list(cfg["pannes"])
    if os.path.exists(YAML_CACHE):
        cfg2 = yaml.safe_load(open(YAML_CACHE, encoding="utf-8"))
        pannes += list(cfg2["pannes"])
    return pannes


def charger_resultats_existants():
    """Charge resultats.json existant (dict indexe par id), pour FUSION."""
    if not os.path.exists(RESULTATS_JSON):
        return {}
    try:
        with open(RESULTATS_JSON, encoding="utf-8") as f:
            data = json.load(f)
        return {s["id"]: s for s in data}
    except (json.JSONDecodeError, KeyError, TypeError):
        return {}


def ecrire_resultats_fusionnes(nouveaux):
    """Fusionne nouveaux + existants, trie par ORDRE, ecrit resultats.md et .json.

    CORRECTION J10 point 3 : on ne perd plus les pannes deja jouees.
    """
    existants = charger_resultats_existants()
    for s in nouveaux:
        existants[s["id"]] = s
    # tri stable par ORDRE (P01..P10, H01..H05), puis par id pour les inconnus
    def cle_tri(sid):
        if sid in ORDRE:
            return (0, ORDRE.index(sid))
        return (1, sid)
    tries = sorted(existants.values(), key=lambda s: cle_tri(s["id"]))

    lignes = ["| Id | Cause | Nœud attendu | Nœuds en échec observés | Nœud ok | Erreur ok | Impact manquant | Propagation silencieuse | Réparation | Décision attendue |",
              "|---|---|---|---|---|---|---|---|---|---|"]
    ids_presents = {s["id"] for s in tries}
    for s in tries:
        rep = s.get("reparation") or {}
        lignes.append("| {id} | {cause} | {noeud_attendu} | {obs} | {n} | {e} | {m} | {ps} | {r} | {d} |".format(
            id=s["id"], cause=s["cause"], noeud_attendu=s["noeud_attendu"],
            obs=", ".join(s["noeuds_en_echec_observes"]) or "aucun",
            n=ok(s["noeud_ok"]), e=ok(s["erreur_ok"]),
            m=", ".join(s["impactes_manquants"]) or "-",
            ps=", ".join(s.get("propagation_silencieuse") or []) or "-",
            r=etat_rep(rep),
            d=s["decision_attendue"]))
    # lignes manquantes (pannes pas encore jouees)
    for sid in ORDRE:
        if sid not in ids_presents:
            lignes.append(f"| {sid} | (pas encore jouee) | - | - | - | - | - | - | - | - |")
    os.makedirs(DIR, exist_ok=True)
    with open(RESULTATS_MD, "w", encoding="utf-8") as f:
        f.write("\n".join(lignes) + "\n")
    with open(RESULTATS_JSON, "w", encoding="utf-8") as f:
        json.dump(tries, f, indent=1, ensure_ascii=False)
    return lignes, tries


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    reset = "--reset" in sys.argv
    if reset:
        for f in (RESULTATS_MD, RESULTATS_JSON):
            if os.path.exists(f):
                os.remove(f)
        print("--reset : resultats.md et resultats.json effaces")

    ids = args
    pannes = [p for p in charger_pannes() if not ids or p["id"] in ids]
    sorties = []
    for p in pannes:
        print(f"== {p['id']} : {p['description']}", flush=True)
        try:
            sorties.append(executer(p))
        except Exception as e:
            sorties.append({"id": p["id"], "cause": p["cause_racine"],
                            "decision_attendue": p["decision_attendue"],
                            "noeud_attendu": p["noeud_en_echec"],
                            "noeuds_en_echec_observes": [],
                            "noeud_ok": False, "erreur_ok": False,
                            "impactes_manquants": [],
                            "propagation_silencieuse": [],
                            "modeles_sautes": [], "modeles_ok": [],
                            "reparation": {"verifie": False, "details": f"script : {e}"},
                            "returncode": -1, "duree_s": 0,
                            "messages": [f"script : {e}"]})
    lignes, tries = ecrire_resultats_fusionnes(sorties)
    print("\n".join(lignes))
    print(f"\n{len(tries)} pannes dans {RESULTATS_MD} et {RESULTATS_JSON}")
    manquantes = [sid for sid in ORDRE if sid not in {s['id'] for s in tries}]
    if manquantes:
        print(f"Pannes pas encore jouees : {', '.join(manquantes)}")


if __name__ == "__main__":
    main()