"""Approbation humaine d'une reparation de niveau 2, depuis Airflow (Trigger DAG w/ config)."""
import glob
import json
import os

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param

D = "/opt/airflow/warehouse/approbations"


@dag(dag_id="approuver_reparation", schedule=None, start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
     catchup=False, is_paused_upon_creation=False, tags=["reparation"],
     params={"etiquette": Param("", type="string", pattern=r"^AR_[A-Za-z0-9]{1,14}$",
                                description="Ex. AR_206T1608040000"),
             "approuve": Param(True, type="boolean", description="Decocher pour REFUSER")})
def approuver_reparation():
    @task
    def decider(**ctx):
        p = ctx["params"]
        attente = sorted(os.path.basename(x)[:-len(".attente")] for x in glob.glob(f"{D}/*.attente"))
        if p["etiquette"] not in attente:
            raise AirflowFailException(f"etiquette inconnue : {p['etiquette']}. En attente : {attente or 'aucune'}")
        with open(f"{D}/{p['etiquette']}.json", "w") as f:
            json.dump({"approuve": bool(p["approuve"])}, f)
        print("approuve" if p["approuve"] else "refuse", p["etiquette"])

    decider()


approuver_reparation()