"""DAG d'urgence : diagnostic -> validation -> porte de risque -> application -> relance.
Declenchement manuel pour l'instant (le branchement depuis notifier_echec vient apres).
Les niveaux viennent de risques.yml via le reparateur et le validateur, jamais d'un LLM.
"""
import json
import os
import re
import shutil
from datetime import datetime, timedelta

import pendulum
from airflow.decorators import dag
from airflow.exceptions import AirflowFailException
from airflow.operators.bash import BashOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.sensors.python import PythonSensor
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

W = "/opt/airflow/warehouse"
LIVE, REF = f"{W}/lineage.duckdb", f"{W}/reference.duckdb"
ESSAI, VALID = f"{W}/banc/essai.duckdb", f"{W}/banc/essai_valid.duckdb"
ETAT = f"{W}/banc/etat_essai.json"
JOURNAL, VALIDATIONS = f"{W}/banc/reparations.jsonl", f"{W}/banc/validations.jsonl"
APPROBATIONS = f"{W}/approbations"
ENV = {"REF_DUCKDB": REF}


def etiquette(run_id):
    return "AR_" + re.sub(r"[^A-Za-z0-9]", "", run_id)[-14:]


def derniere(chemin, label):
    if not os.path.exists(chemin):
        return None
    lignes = [json.loads(l) for l in open(chemin, encoding="utf-8") if l.strip()]
    return next((x for x in reversed(lignes) if x.get("panne") == label), None)


def preparer(run_id, **_):
    if not os.path.exists(REF):
        raise AirflowFailException(f"{REF} absent : pas de reference saine")
    os.makedirs(os.path.dirname(ESSAI), exist_ok=True)
    for f in (ESSAI, ESSAI + ".wal"):
        if os.path.exists(f):
            os.remove(f)
    shutil.copyfile(LIVE, ESSAI)
    json.dump({"panne": etiquette(run_id)}, open(ETAT, "w", encoding="utf-8"))
    print("etiquette :", etiquette(run_id))


def decider(run_id, **_):
    label = etiquette(run_id)
    e, v = derniere(JOURNAL, label), derniere(VALIDATIONS, label)
    print("journal :", e and (e["decision"], e.get("niveau")), "| validation :", v and v["verdict"])
    if e is None or v is None or v["verdict"] != "valide":
        return "escalade"
    if e["decision"] == "reparer" and e.get("niveau") == 1:
        return "appliquer"
    if e["decision"] == "approbation":
        return "attendre_approbation"
    return "escalade"


def approuve(run_id, **_):
    import os
    os.makedirs(APPROBATIONS, exist_ok=True)
    print("En attente d'approbation :", etiquette(run_id))
    open(f"{APPROBATIONS}/{etiquette(run_id)}.attente", "w").close()
    f = f"{APPROBATIONS}/{etiquette(run_id)}.json"
    if not os.path.exists(f):
        return False
    if not json.load(open(f))["approuve"]:
        raise AirflowFailException("niveau 2 refuse par l'humain")
    return True


def appliquer(**_):
    """Promeut la copie VALIDEE (schema, empreinte et dbt build verifies) vers la base de production."""
    if not os.path.exists(VALID):
        raise AirflowFailException("copie validee absente")
    tmp = LIVE + ".nouveau"
    shutil.copyfile(VALID, tmp)
    os.replace(tmp, LIVE)
    print("lineage.duckdb remplacee par la copie validee")


def maj_reference(**_):
    shutil.copyfile(LIVE, REF + ".tmp")
    os.replace(REF + ".tmp", REF)
    print("reference.duckdb mise a jour apres run vert")


def escalade(run_id, **_):
    label = etiquette(run_id)
    e, v = derniere(JOURNAL, label), derniere(VALIDATIONS, label)
    enreg = {"horodatage": datetime.utcnow().isoformat(), "dag": "agent_reparation", "etiquette": label,
             "decision": e and e["decision"], "cause": e and e.get("cause"),
             "verdict_validateur": v and v["verdict"], "raison": v and v.get("raison")}
    with open(f"{W}/failures.jsonl", "a", encoding="utf-8") as f:
        f.write(json.dumps(enreg, ensure_ascii=False) + "\n")
    raise AirflowFailException(f"ESCALADE a un humain : {enreg}")


@dag(dag_id="agent_reparation", schedule=None, start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
     catchup=False, max_active_runs=1, is_paused_upon_creation=False, tags=["reparation"],
     doc_md="Diagnostic sur copie, validation independante, porte de risque (risques.yml), "
            "application sur lineage.duckdb, relance dbt_build.")
def agent_reparation():
    prep = PythonOperator(task_id="preparer", python_callable=preparer, pool="duckdb")
    diag = BashOperator(task_id="diagnostiquer", env=ENV, append_env=True, pool="duckdb",
                        bash_command="python /opt/airflow/scripts/reparateur.py")
    valid = BashOperator(task_id="valider", env=ENV, append_env=True, pool="duckdb",
                         bash_command="python /opt/airflow/scripts/validateur.py || true")
    choix = BranchPythonOperator(task_id="decider", python_callable=decider)
    attente = PythonSensor(task_id="attendre_approbation", python_callable=approuve, mode="reschedule",
                           poke_interval=30, timeout=int(timedelta(hours=24).total_seconds()))
    appl = PythonOperator(task_id="appliquer", python_callable=appliquer, pool="duckdb",
                          trigger_rule="none_failed_min_one_success")
    rel = TriggerDagRunOperator(task_id="relancer_dbt_build", trigger_dag_id="dbt_build",
                                wait_for_completion=True, poke_interval=15,
                                allowed_states=["success"], failed_states=["failed"], reset_dag_run=True)
    ref = PythonOperator(task_id="maj_reference", python_callable=maj_reference, pool="duckdb")
    esc = PythonOperator(task_id="escalade", python_callable=escalade)

    prep >> diag >> valid >> choix
    choix >> [appl, attente, esc]
    attente >> appl
    appl >> rel >> ref


agent_reparation()