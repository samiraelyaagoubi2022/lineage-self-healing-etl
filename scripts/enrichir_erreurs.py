"""Complete Marquez avec les messages d'erreur dbt d'une panne du banc.

dbt-ol n'envoie pas de facet errorMessage, et ne marque pas en echec le job d'un test
generique (ex. relationships) : le job du modele teste reste COMPLETED.
Ce script lit run_results.json et manifest.json de la panne (/tmp/banc_target_<ID>) et emet,
dans le namespace `projet_banc_<ID>`, un evenement START puis FAIL (avec errorMessage) :
  - modele en erreur  -> sur le job <modele>.build.run
  - test en echec     -> sur le job <modele teste>.build.test (via attached_node du manifest),
                         ou sur le job du test lui-meme s'il s'agit d'un test singulier.
Il ne touche ni DuckDB ni la production.

Usage : Get-Content scripts\\enrichir_erreurs.py | docker compose exec -T airflow python - H03
"""
import json
import os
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
cible = f"/tmp/banc_target_{pid}"

res = json.load(open(f"{cible}/run_results.json", encoding="utf-8"))["results"]
manifest = {}
if os.path.exists(f"{cible}/manifest.json"):
    manifest = json.load(open(f"{cible}/manifest.json", encoding="utf-8")).get("nodes", {})

r = requests.get(f"{B}/namespaces/{quote(ns, safe='')}/jobs", params={"limit": 500}, timeout=30)
r.raise_for_status()
noms = [j["name"] for j in r.json()["jobs"]]


def modele_teste(unique_id):
    """Nom du modele auquel un test generique est rattache (None pour un test singulier)."""
    n = manifest.get(unique_id) or {}
    att = n.get("attached_node")
    if not att:
        deps = [d for d in (n.get("depends_on") or {}).get("nodes", []) if d.startswith("model.")]
        att = deps[-1] if len(deps) == 1 else None
    return att.split(".")[2] if att else None


def trouver_job(unique_id):
    nom = unique_id.split(".")[2]
    if unique_id.startswith("model."):
        return next((n for n in noms if n.endswith(f".{nom}.build.run")), None)
    cible_modele = modele_teste(unique_id)
    if cible_modele:
        j = next((n for n in noms if n.endswith(f".{cible_modele}.build.test")), None)
        if j:
            return j
    return next((n for n in noms if n.endswith(f".{nom}")), None)   # test singulier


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
        continue          # les tests en severite warn (status "warn") ne sont pas des echecs
    job = trouver_job(x["unique_id"])
    if not job:
        ignores.append(x["unique_id"])
        continue
    texte = str(x["message"])
    if x["unique_id"].startswith("test."):
        texte = f"Test {x['unique_id'].split('.')[2]} en echec : {texte}"
    run_id = str(uuid.uuid4())
    for etat, msg in (("START", None), ("FAIL", texte)):
        rep = requests.post(f"{B}/lineage", json=evenement(etat, job, run_id, msg), timeout=30)
        if rep.status_code >= 300:
            raise SystemExit(f"Marquez a refuse ({rep.status_code}) pour {job} : {rep.text[:300]}")
    envoyes += 1
    print("message envoye :", job)

print(f"{envoyes} noeud(s) enrichi(s) dans {ns}")
if ignores:
    print("sans job Marquez correspondant :", ignores)