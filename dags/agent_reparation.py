"""DAG d'urgence : diagnostic -> proposition LLM -> validation -> porte de risque -> application -> relance.
Declenche automatiquement par notifier_echec (dags/lineage_utils/echecs.py) apres un echec dbt
(noeuds dbt en echec), ou manuellement. Le LLM ne fait que proposer (niveau 2 minimum) ;
la decision vient du validateur et de risques.yml, jamais du LLM.
"""
import hashlib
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
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sensors.python import PythonSensor
from lineage_utils.notif import notifier
W = "/opt/airflow/warehouse"
LIVE, REF = f"{W}/lineage.duckdb", f"{W}/reference.duckdb"
ESSAI, VALID = f"{W}/banc/essai.duckdb", f"{W}/banc/essai_valid.duckdb"
ETAT = f"{W}/banc/etat_essai.json"
LIVE_AVANT = f"{W}/banc/live_avant.json"
JOURNAL, VALIDATIONS = f"{W}/banc/reparations.jsonl", f"{W}/banc/validations.jsonl"
TRACE_LLM = f"{W}/banc/proposeur_llm.jsonl"
APPROBATIONS = f"{W}/approbations"
ENV = {"REF_DUCKDB": REF}
CAUSES_LLM = {"colonne_supprimee", "ecart_inconnu"}


def etiquette(run_id):
    return "AR_" + re.sub(r"[^A-Za-z0-9]", "", run_id)[-14:]


def empreinte(chemin):
    h = hashlib.sha256()
    with open(chemin, "rb") as f:
        for bloc in iter(lambda: f.read(1 << 20), b""):
            h.update(bloc)
    return h.hexdigest()


def derniere(chemin, label):
    if not os.path.exists(chemin):
        return None
    lignes = [json.loads(l) for l in open(chemin, encoding="utf-8") if l.strip()]
    return next((x for x in reversed(lignes) if x.get("panne") == label), None)


def preparer(run_id, **_):
    if not os.path.exists(REF):
        raise AirflowFailException(f"{REF} absent : pas de reference saine")
    os.makedirs(os.path.dirname(ESSAI), exist_ok=True)
    os.makedirs(APPROBATIONS, exist_ok=True)
    for f in (ESSAI, ESSAI + ".wal"):
        if os.path.exists(f):
            os.remove(f)
    shutil.copyfile(LIVE, ESSAI)
    label = etiquette(run_id)
    # une ancienne decision de meme etiquette ne doit jamais etre relue
    for ext in (".json", ".attente"):
        ancien = f"{APPROBATIONS}/{label}{ext}"
        if os.path.exists(ancien):
            os.remove(ancien)
    json.dump({"panne": label, "sha256": empreinte(ESSAI)}, open(LIVE_AVANT, "w", encoding="utf-8"))
    json.dump({"panne": label}, open(ETAT, "w", encoding="utf-8"))
    print("etiquette :", label)


def fusionner_llm(run_id, **_):
    """Le LLM ne peut que transformer une escalade (renommage) en proposition de niveau 2. Jamais appliquer."""
    label = etiquette(run_id)
    p = derniere(TRACE_LLM, label)
    if not os.path.exists(JOURNAL):
        return
    lignes = [json.loads(l) for l in open(JOURNAL, encoding="utf-8") if l.strip()]
    e = next((x for x in reversed(lignes) if x.get("panne") == label), None)
    if not e or e["decision"] != "escalader" or e.get("cause") not in CAUSES_LLM:
        print("LLM ignore : decision", e and (e["decision"], e.get("cause")))
        return
    if not p or p.get("decision") != "approbation" or not p.get("sqls"):
        print("LLM : aucune proposition exploitable", p and p.get("raison"))
        return
    e.update(decision="approbation", cause="proposition_llm", regle="alias_llm", applique=False,
             verifie=None, niveau=2, nb_valeurs=None, sqls=p["sqls"], source="llm", modele=p.get("modele"),
             details="proposition LLM (non appliquee) : " + " ; ".join(p["sqls"]))
    with open(JOURNAL, "w", encoding="utf-8") as f:
        for x in lignes:
            f.write(json.dumps(e if x.get("panne") == label else x, ensure_ascii=False) + "\n")
    print("proposition LLM fusionnee dans le journal :", p["sqls"])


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
    label = etiquette(run_id)
    os.makedirs(APPROBATIONS, exist_ok=True)
    marqueur = f"{APPROBATIONS}/{label}.attente"
    if not os.path.exists(marqueur):
        try:
            e, v = derniere(JOURNAL, label), derniere(VALIDATIONS, label)
            notifier(f"Reparation en attente d'approbation : {label}\n"
                     f"Cause : {(e or {}).get('cause')} (niveau {(e or {}).get('niveau')})\n"
                     f"Proposition : {((e or {}).get('details') or '')[:600]}\n"
                     f"Validateur : {v and v['verdict']}\n"
                     f"Approuver : http://localhost:8080/dags/approuver_reparation/grid "
                     f"(Trigger DAG w/ config : etiquette={label}, approuve=true ou false)")
        except Exception as ex:
            print("NOTIF ignoree :", ex)
    print(f"En attente d'approbation : {label}")
    open(marqueur, "w").write(datetime.utcnow().isoformat())
    f = f"{APPROBATIONS}/{label}.json"
    if not os.path.exists(f):
        return False
    if not json.load(open(f))["approuve"]:
        raise AirflowFailException("niveau 2 refuse par l'humain")
    return True


def appliquer(run_id, **_):
    """Promeut la copie VALIDEE, seulement si la production n'a pas change depuis le diagnostic."""
    if not os.path.exists(VALID):
        raise AirflowFailException("copie validee absente")
    if not os.path.exists(LIVE_AVANT):
        raise AirflowFailException("empreinte de depart absente : rien applique")
    avant = json.load(open(LIVE_AVANT, encoding="utf-8"))
    if avant.get("panne") != etiquette(run_id):
        raise AirflowFailException("empreinte de depart d'un autre run : rien applique")
    if avant.get("sha256") != empreinte(LIVE):
        raise AirflowFailException("lineage.duckdb a change depuis le diagnostic : rien applique")
    shutil.copyfile(LIVE, LIVE + ".avant_reparation")
    tmp = LIVE + ".nouveau"
    shutil.copyfile(VALID, tmp)
    if os.path.exists(LIVE + ".wal"):
        os.remove(LIVE + ".wal")
    os.replace(tmp, LIVE)
    print("lineage.duckdb remplacee par la copie validee ; ancienne version : lineage.duckdb.avant_reparation")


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
    notifier(f"ESCALADE a un humain : {enreg}")
    raise AirflowFailException(f"ESCALADE a un humain : {enreg}")

@dag(dag_id="agent_reparation", schedule=None, start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
     catchup=False, max_active_runs=1, is_paused_upon_creation=False, tags=["reparation"],
     doc_md="Diagnostic sur copie, proposition LLM (niveau 2), validation independante, porte de risque "
            "(risques.yml), application sur lineage.duckdb, relance dbt_build.")
def agent_reparation():
    prep = PythonOperator(task_id="preparer", python_callable=preparer, pool="duckdb")
    diag = BashOperator(task_id="diagnostiquer", env=ENV, append_env=True, pool="duckdb",
                        bash_command="python /opt/airflow/scripts/reparateur.py")
    llm = BashOperator(task_id="proposer_llm", env=ENV, append_env=True, pool="duckdb",
                       bash_command="python /opt/airflow/scripts/proposeur_llm.py || true")
    fus = PythonOperator(task_id="fusionner_llm", python_callable=fusionner_llm)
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

    prep >> diag >> llm >> fus >> valid >> choix
    choix >> [appl, attente, esc]
    attente >> appl
    appl >> rel >> ref


agent_reparation()