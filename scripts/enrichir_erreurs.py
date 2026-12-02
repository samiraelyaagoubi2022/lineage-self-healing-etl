"""Complete Marquez avec les messages d'erreur dbt d'une panne du banc.

dbt-ol n'envoie pas de facet errorMessage. Ce script lit run_results.json de la panne
(/tmp/banc_target_<ID>) et emet, pour chaque noeud en erreur, un evenement OpenLineage
START puis FAIL (avec errorMessage) dans le namespace `projet_banc_<ID>`.
Il ne touche ni DuckDB ni la production.

Usage : Get-Content scripts\\enrichir_erreurs.py | docker compose exec -T airflow python - H05
"""
import json
import sys
import uuid
from datetime import datetime, timezone
from urllib.parse import quote

import requests

B = "http://marquez-api:5000/api/v1"
PRODUCER = "https://github.com/samiraelyaagoubi2022/lineage-self-healing-etl"

if len(sys.argv) != 2:
    raise SystemExit("usage : python - <ID de panne, ex. H05>")
pid = sys.argv[1]
ns = f"projet_banc_{pid}"

res = json.load(open(f"/tmp/banc_target_{pid}/run_results.json", encoding="utf-8"))["results"]
r = requests.get(f"{B}/namespaces/{quote(ns, safe='')}/jobs", params={"limit": 500}, timeout=30)
r.raise_for_status()
noms = [j["name"] for j in r.json()["jobs"]]


def trouver_job(unique_id):
    """Job Marquez d'un noeud dbt : modele -> .<nom>.build.run ; test -> .<nom>.build.test ou test.<nom>."""
    nom = unique_id.split(".")[2]
    if unique_id.startswith("model."):
        return next((n for n in noms if n.endswith(f".{nom}.build.run")), None)
    return next((n for n in noms if n.endswith(f".{nom}.build.test") or n.endswith(f".{nom}")), None)


def evenement(etat, job, run_id, message=None):
    run = {"runId": run_id, "facets": {}}
    if message:
        run["facets"]["errorMessage"] = {
            "_producer": PRODUCER,
            "_schemaURL": "https://openlineage.io/spec/facets/1-0-1/ErrorMessageRunFacet.json#/$defs/ErrorMessageRunFacet",
            "message": message[:1500],
            "programmingLanguage": "SQL",
        }
    return {"eventType": etat, "eventTime": datetime.now(timezone.utc).isoformat(),
            "run": run, "job": {"namespace": ns, "name": job},
            "producer": PRODUCER,
            "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"}


envoyes, ignores = 0, []
for x in res:
    if x["status"] not in ("error", "fail") or not x.get("message"):
        continue
    job = trouver_job(x["unique_id"])
    if not job:
        ignores.append(x["unique_id"])
        continue
    run_id = str(uuid.uuid4())
    for etat, msg in (("START", None), ("FAIL", str(x["message"]))):
        rep = requests.post(f"{B}/lineage", json=evenement(etat, job, run_id, msg), timeout=30)
        if rep.status_code >= 300:
            raise SystemExit(f"Marquez a refuse ({rep.status_code}) pour {job} : {rep.text[:300]}")
    envoyes += 1
    print("message envoye :", job)

print(f"{envoyes} noeud(s) enrichi(s) dans {ns}")
if ignores:
    print("sans job Marquez correspondant :", ignores)