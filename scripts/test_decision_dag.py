"""Tests de decider() et appliquer() sans base ni Airflow. Usage : python -"""
import json, os, sys, tempfile
sys.path.insert(0, "/opt/airflow/dags")
import agent_reparation as ar
from airflow.exceptions import AirflowFailException

RUN = "auto__dbt_build__manual__2026-12-05T20:15:33+00:00"
L = ar.etiquette(RUN)
mal = 0


def ecrire(chemin, lignes):
    with open(chemin, "w", encoding="utf-8") as f:
        for x in lignes:
            f.write(json.dumps(x) + "\n")


def decider(nom, attendu, journal, validations):
    global mal
    d = tempfile.mkdtemp()
    ar.JOURNAL, ar.VALIDATIONS = f"{d}/j.jsonl", f"{d}/v.jsonl"
    if journal is not None:
        ecrire(ar.JOURNAL, journal)
    if validations is not None:
        ecrire(ar.VALIDATIONS, validations)
    obtenu = ar.decider(RUN)
    ok = obtenu == attendu
    mal += not ok
    print(f"{'OK    ' if ok else 'ECART '} decider : {nom} : attendu {attendu}, obtenu {obtenu}")


def j(decision, niveau):
    return [{"panne": L, "decision": decision, "niveau": niveau, "cause": "x"}]


def v(verdict, etiquette=L):
    return [{"panne": etiquette, "verdict": verdict}]


decider("valide, reparer niveau 1", "appliquer", j("reparer", 1), v("valide"))
decider("valide, approbation", "attendre_approbation", j("approbation", 2), v("valide"))
decider("verdict rejete", "escalade", j("reparer", 1), v("rejete"))
decider("aucun fichier de validation", "escalade", j("reparer", 1), None)
decider("fichier de validation vide", "escalade", j("reparer", 1), [])
decider("verdict valide d'un autre run", "escalade", j("reparer", 1), v("valide", "AR_AUTRE"))
decider("rien_a_valider", "escalade", j("escalader", None), v("rien_a_valider"))
decider("valide mais reparer niveau 2", "escalade", j("reparer", 2), v("valide"))
decider("valide mais reparer niveau 3", "escalade", j("reparer", 3), v("valide"))
decider("journal absent", "escalade", None, v("valide"))


def appliquer(nom, preparer_fichiers, doit_echouer, live_final):
    global mal
    d = tempfile.mkdtemp()
    ar.LIVE, ar.VALID, ar.LIVE_AVANT = f"{d}/live", f"{d}/valid", f"{d}/avant.json"
    preparer_fichiers(d)
    try:
        ar.appliquer(RUN)
        echoue = False
    except AirflowFailException:
        echoue = True
    contenu = open(ar.LIVE, "rb").read()
    ok = echoue == doit_echouer and contenu == live_final
    mal += not ok
    print(f"{'OK    ' if ok else 'ECART '} appliquer : {nom} : echec={echoue}, production={contenu!r}")


def base(d, panne=L, change=False, valid=True, avant=True):
    open(f"{d}/live", "wb").write(b"live")
    if avant:
        json.dump({"panne": panne, "sha256": ar.empreinte(f"{d}/live")}, open(f"{d}/avant.json", "w"))
    if change:
        open(f"{d}/live", "wb").write(b"live modifiee")
    if valid:
        open(f"{d}/valid", "wb").write(b"valid")


appliquer("production inchangee", lambda d: base(d), False, b"valid")
appliquer("production modifiee depuis le diagnostic", lambda d: base(d, change=True), True, b"live modifiee")
appliquer("copie validee absente", lambda d: base(d, valid=False), True, b"live")
appliquer("empreinte d'un autre run", lambda d: base(d, panne="AR_AUTRE"), True, b"live")
appliquer("empreinte absente", lambda d: base(d, avant=False), True, b"live")

print(f"\n{'tout est conforme' if not mal else str(mal) + ' ecart(s)'}")
sys.exit(1 if mal else 0)